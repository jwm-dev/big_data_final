import os
import requests
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pathlib import Path

CATEGORY = "Industrial_and_Scientific"
DOWNLOAD_DIR = Path("C:/Users/jwm-d/Desktop/milestone4/milestone4/code/data/raw")
GOLD_DIR = Path("C:/Users/jwm-d/Desktop/milestone4/milestone4/code/data/gold_ml_features_industrial_and_scientific")

REVIEW_URL = f"https://huggingface.co/datasets/McAuley-Lab/Amazon-Reviews-2023/resolve/main/raw/review_categories/{CATEGORY}.jsonl"
META_URL = f"https://huggingface.co/datasets/McAuley-Lab/Amazon-Reviews-2023/resolve/main/raw/meta_categories/meta_{CATEGORY}.jsonl"

REVIEW_DEST = DOWNLOAD_DIR / f"{CATEGORY}.jsonl"
META_DEST = DOWNLOAD_DIR / f"meta_{CATEGORY}.jsonl"

os.makedirs(DOWNLOAD_DIR, exist_ok=True)
os.makedirs(GOLD_DIR, exist_ok=True)

def download_file(url, dest):
    if dest.exists() and dest.stat().st_size > 0:
        print(f"Already downloaded: {dest.name}")
        return
    print(f"Downloading {dest.name} from {url}...")
    with requests.get(url, stream=True) as r:
        r.raise_for_status()
        with open(dest, "wb") as f:
            for chunk in r.iter_content(chunk_size=8*1024*1024):
                if chunk:
                    f.write(chunk)
    print(f"Finished downloading {dest.name}")

download_file(REVIEW_URL, REVIEW_DEST)
download_file(META_URL, META_DEST)

print("Initializing PySpark local session...")
spark = SparkSession.builder \
    .appName("Milestone4LocalPrep") \
    .master("local[*]") \
    .config("spark.driver.memory", "16g") \
    .config("spark.sql.caseSensitive", "true") \
    .getOrCreate()

print("Reading raw JSON...")
reviews_bronze = spark.read.json(str(REVIEW_DEST))
meta_bronze_df = spark.read.text(str(META_DEST))
meta_bronze = meta_bronze_df.select(
    F.get_json_object(F.col("value"), "$.parent_asin").alias("parent_asin"),
    F.get_json_object(F.col("value"), "$.price").alias("price"),
    F.get_json_object(F.col("value"), "$.store").alias("store")
)

print("Applying Silver transformations...")
# Silver transformations exactly as in Medallion pipeline
reviews_typed = (
	reviews_bronze
	.withColumn("rating", F.col("rating").cast("double"))
	.withColumn("helpful_vote", F.coalesce(F.col("helpful_vote").cast("int"), F.lit(0)))
	.withColumn("timestamp_ms", F.col("timestamp").cast("long"))
	.withColumn("event_ts", F.to_timestamp((F.col("timestamp").cast("double") / F.lit(1000.0))))
	.withColumn("verified_purchase", F.coalesce(F.col("verified_purchase").cast("boolean"), F.lit(False)))
	.withColumn("review_title", F.trim(F.coalesce(F.col("title"), F.lit(""))))
	.withColumn("review_text", F.trim(F.coalesce(F.col("text"), F.lit(""))))
)

reviews_with_keys = (
	reviews_typed
	.withColumn(
		"review_id",
		F.sha2(
			F.concat_ws(
				"||",
				F.coalesce(F.col("user_id").cast("string"), F.lit("")),
				F.coalesce(F.col("asin").cast("string"), F.lit("")),
				F.coalesce(F.col("timestamp_ms").cast("string"), F.lit("")),
				F.coalesce(F.col("review_title"), F.lit("")),
				F.coalesce(F.col("review_text"), F.lit("")),
			),
			256,
		),
	)
	.withColumn("review_length_chars", F.length(F.col("review_text")))
)

required_valid_reviews = reviews_with_keys.filter(
	(F.col("asin").isNotNull())
	& (F.col("user_id").isNotNull())
	& (F.col("event_ts").isNotNull())
	& (F.col("rating").isNotNull())
	& (F.col("rating") >= 1.0)
	& (F.col("rating") <= 5.0)
	& (F.col("helpful_vote") >= 0)
)

dedup_window = Window.partitionBy("review_id").orderBy(F.col("timestamp_ms").desc())
reviews_silver = (
	required_valid_reviews
	.withColumn("_rn", F.row_number().over(dedup_window))
	.filter(F.col("_rn") == 1)
	.drop("_rn")
)

# Use a static cap for local processing to avoid complex percentile approximation on big local data
reviews_silver = reviews_silver.withColumn("helpful_vote_capped", F.least(F.col("helpful_vote"), F.lit(25)))

# Meta silver
meta_silver = (
	meta_bronze
	.withColumn("price_usd", F.expr("try_cast(nullif(regexp_extract(coalesce(price, ''), '([0-9]+\\\\.?[0-9]*)', 1), '') as double)"))
	.filter(F.col("parent_asin").isNotNull())
    .select("parent_asin", "store", "price_usd")
    .dropDuplicates(["parent_asin"])
)

print("Joining Silver Enriched...")
silver_enriched = (
	reviews_silver.alias("r")
	.join(meta_silver.alias("m"), on="parent_asin", how="left")
    .withColumn("year_month", F.date_format(F.col("event_ts"), "yyyy-MM"))
)

print("Generating Gold ML Features...")
w = Window.partitionBy("year_month")
gold_ml = (
	silver_enriched
	.withColumn("rating_sq", F.pow(F.col("rating"), F.lit(2.0)))
    # static helpful threshold for speed in local build vs calculating p75 over window
	.withColumn("helpful_review", F.when(F.col("helpful_vote_capped") >= 3, F.lit(1)).otherwise(F.lit(0)))
	.select(
		"review_id",
		"asin",
		"parent_asin",
		"user_id",
		"year_month",
		"event_ts",
		"rating",
		"rating_sq",
		"review_length_chars",
		"verified_purchase",
		"helpful_vote_capped",
		"helpful_review",
		"store",
		"price_usd",
	)
)

print("Exporting Gold ML Parquet...")
export_dir = str(GOLD_DIR)
import shutil
if os.path.exists(export_dir):
    shutil.rmtree(export_dir)
os.makedirs(export_dir, exist_ok=True)

export_path = str(GOLD_DIR / "part-0000.parquet")
print("Converting to Pandas to bypass Windows winutils dependency...")
pdf = gold_ml.toPandas()
pdf.to_parquet(export_path, index=False)

print(f"Export successful to {export_path}")
spark.stop()