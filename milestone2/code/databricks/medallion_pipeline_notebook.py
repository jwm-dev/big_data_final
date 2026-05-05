# Databricks notebook source
# Local type-checker stubs for IDEs. Databricks injects `spark` and `dbutils` at runtime.
from typing import Any

try:
	spark  # type: ignore[name-defined]
except NameError:
	spark: Any = None

try:
	dbutils  # type: ignore[name-defined]
except NameError:
	dbutils: Any = None

# COMMAND ----------
dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "bigdata")
dbutils.widgets.text("volume", "amazon_reviews")
dbutils.widgets.text("category", "Electronics")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
volume = dbutils.widgets.get("volume")
category = dbutils.widgets.get("category")

volume_root = f"/Volumes/{catalog}/{schema}/{volume}"
review_path = f"{volume_root}/raw/review_categories/{category}.jsonl"
meta_path = f"{volume_root}/raw/meta_categories/meta_{category}.jsonl"
export_path = f"{volume_root}/exports/gold_ml_features_{category.lower()}"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
spark.sql(f"USE CATALOG {catalog}")
spark.sql(f"USE {schema}")

print(f"Using catalog.schema: {catalog}.{schema}")
print(f"Review input path: {review_path}")
print(f"Meta input path:   {meta_path}")

# COMMAND ----------
from pyspark.sql import functions as F  # type: ignore[import-not-found]
from pyspark.sql.window import Window  # type: ignore[import-not-found]

job_ts = F.current_timestamp()

# COMMAND ----------
# Bronze: landing with minimal transformations + ingestion metadata.
reviews_bronze_df = (
	spark.read.json(review_path)
	.withColumn("_ingest_ts", job_ts)
	.withColumn("_source_path", F.lit(review_path))
	.withColumn("_source_name", F.lit(f"review_categories/{category}.jsonl"))
)

meta_bronze_df = (
	spark.read.text(meta_path)
	.withColumnRenamed("value", "raw_json")
	.withColumn("_ingest_ts", job_ts)
	.withColumn("_source_path", F.lit(meta_path))
	.withColumn("_source_name", F.lit(f"meta_categories/meta_{category}.jsonl"))
)

reviews_bronze_df.write.mode("overwrite").format("delta").saveAsTable("bronze_reviews")
meta_bronze_df.write.mode("overwrite").format("delta").saveAsTable("bronze_meta")

print("Bronze tables written: bronze_reviews, bronze_meta")

# COMMAND ----------
# Silver: schema enforcement, type corrections, missingness handling, dedup, and outlier handling.
reviews_bronze = spark.table("bronze_reviews")
meta_bronze = spark.table("bronze_meta")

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

dedup_window = Window.partitionBy("review_id").orderBy(F.col("_ingest_ts").desc())
reviews_dedup = (
	required_valid_reviews
	.withColumn("_rn", F.row_number().over(dedup_window))
	.filter(F.col("_rn") == 1)
	.drop("_rn")
)

# Cap extreme helpful_vote outliers at p99 to stabilize downstream features.
p99_helpful = reviews_dedup.approxQuantile("helpful_vote", [0.99], 0.01)[0]
reviews_silver = reviews_dedup.withColumn(
	"helpful_vote_capped", F.least(F.col("helpful_vote"), F.lit(int(p99_helpful)))
)

meta_silver = (
	meta_bronze
	.withColumn("parent_asin", F.get_json_object(F.col("raw_json"), "$.parent_asin"))
	.withColumn("price_raw", F.get_json_object(F.col("raw_json"), "$.price"))
	.withColumn(
		"price_usd",
		F.expr(
			"try_cast(nullif(regexp_extract(coalesce(price_raw, ''), '([0-9]+\\\\.?[0-9]*)', 1), '') as double)"
		),
	)
	.withColumn(
		"average_rating",
		F.expr("try_cast(nullif(trim(get_json_object(raw_json, '$.average_rating')), '') as double)"),
	)
	.withColumn(
		"rating_number",
		F.expr("try_cast(nullif(trim(get_json_object(raw_json, '$.rating_number')), '') as long)"),
	)
	.withColumn("store", F.get_json_object(F.col("raw_json"), "$.store"))
	.filter(F.col("parent_asin").isNotNull())
)

meta_dedup_window = Window.partitionBy("parent_asin").orderBy(F.col("_ingest_ts").desc())
meta_silver = (
	meta_silver
	.withColumn("_rn", F.row_number().over(meta_dedup_window))
	.filter(F.col("_rn") == 1)
	.drop("_rn")
)

reviews_silver.write.mode("overwrite").format("delta").saveAsTable("silver_reviews")
meta_silver.write.mode("overwrite").format("delta").saveAsTable("silver_meta")

silver_enriched = (
	reviews_silver.alias("r")
	.join(meta_silver.alias("m"), on="parent_asin", how="left")
	.select(
		F.col("r.review_id").alias("review_id"),
		F.col("r.asin").alias("asin"),
		F.col("r.parent_asin").alias("parent_asin"),
		F.col("r.user_id").alias("user_id"),
		F.col("r.rating").alias("rating"),
		F.col("r.helpful_vote").alias("helpful_vote"),
		F.col("r.helpful_vote_capped").alias("helpful_vote_capped"),
		F.col("r.timestamp_ms").alias("timestamp_ms"),
		F.col("r.event_ts").alias("event_ts"),
		F.col("r.verified_purchase").alias("verified_purchase"),
		F.col("r.review_title").alias("review_title"),
		F.col("r.review_text").alias("review_text"),
		F.col("r.review_length_chars").alias("review_length_chars"),
		F.col("r._ingest_ts").alias("review_ingest_ts"),
		F.col("r._source_path").alias("review_source_path"),
		F.col("r._source_name").alias("review_source_name"),
		F.col("m.store").alias("store"),
		F.col("m.price_usd").alias("price_usd"),
		F.col("m.average_rating").alias("meta_average_rating"),
		F.col("m.rating_number").alias("meta_rating_number"),
		F.col("m._ingest_ts").alias("meta_ingest_ts"),
		F.col("m._source_path").alias("meta_source_path"),
		F.col("m._source_name").alias("meta_source_name"),
	)
	.withColumn("year_month", F.date_format(F.col("event_ts"), "yyyy-MM"))
)
silver_enriched.write.mode("overwrite").format("delta").saveAsTable("silver_reviews_enriched")

print("Silver tables written: silver_reviews, silver_meta, silver_reviews_enriched")
print(f"helpful_vote p99 cap: {int(p99_helpful)}")

# COMMAND ----------
# Data quality contract checks for Silver layer.
silver_contract = spark.sql(
	"""
	SELECT
	  SUM(CASE WHEN asin IS NULL THEN 1 ELSE 0 END) AS null_asin,
	  SUM(CASE WHEN user_id IS NULL THEN 1 ELSE 0 END) AS null_user_id,
	  SUM(CASE WHEN event_ts IS NULL THEN 1 ELSE 0 END) AS null_event_ts,
	  SUM(CASE WHEN rating IS NULL THEN 1 ELSE 0 END) AS null_rating,
	  SUM(CASE WHEN rating < 1 OR rating > 5 THEN 1 ELSE 0 END) AS rating_out_of_range,
	  SUM(CASE WHEN helpful_vote < 0 THEN 1 ELSE 0 END) AS negative_helpful_votes
	FROM silver_reviews
	"""
)

dupes = spark.sql(
	"""
	SELECT COUNT(*) AS duplicate_review_ids
	FROM (
	  SELECT review_id, COUNT(*) AS c
	  FROM silver_reviews
	  GROUP BY review_id
	  HAVING c > 1
	) d
	"""
)

contract_row = silver_contract.collect()[0].asDict()
dup_count = dupes.collect()[0]["duplicate_review_ids"]

assert contract_row["null_asin"] == 0
assert contract_row["null_user_id"] == 0
assert contract_row["null_event_ts"] == 0
assert contract_row["null_rating"] == 0
assert contract_row["rating_out_of_range"] == 0
assert contract_row["negative_helpful_votes"] == 0
assert dup_count == 0

silver_contract.show(truncate=False)
dupes.show(truncate=False)

# COMMAND ----------
# Gold BI: grain = (asin, year_month)
gold_bi = spark.sql(
	"""
	SELECT
	  asin,
	  parent_asin,
	  year_month,
	  MAX(store) AS store,
	  MAX(price_usd) AS current_price_usd,
	  COUNT(*) AS review_count,
	  AVG(rating) AS avg_rating,
	  percentile_approx(rating, 0.5) AS median_rating,
	  AVG(CASE WHEN verified_purchase THEN 1.0 ELSE 0.0 END) AS pct_verified_purchase,
	  percentile_approx(helpful_vote_capped, 0.5) AS median_helpful_vote,
	  SUM(CASE WHEN rating <= 2 THEN 1 ELSE 0 END) AS low_rating_count,
	  SUM(CASE WHEN rating >= 4 THEN 1 ELSE 0 END) AS high_rating_count
	FROM silver_reviews_enriched
	GROUP BY asin, parent_asin, year_month
	"""
)

gold_bi.write.mode("overwrite").format("delta").saveAsTable("gold_bi_product_month")

print("Gold BI table written: gold_bi_product_month")

# COMMAND ----------
# Gold ML: grain = review_id (row-level feature table with explicit target).
w = Window.partitionBy("year_month")

gold_ml = (
	spark.table("silver_reviews_enriched")
	.withColumn("rating_sq", F.pow(F.col("rating"), F.lit(2.0)))
	.withColumn("review_hour", F.hour(F.col("event_ts")))
	.withColumn("review_dayofweek", F.dayofweek(F.col("event_ts")))
	.withColumn("month_helpful_p75", F.percentile_approx(F.col("helpful_vote_capped"), F.lit(0.75)).over(w))
	.withColumn(
		"helpful_review",
		F.when(F.col("helpful_vote_capped") >= F.col("month_helpful_p75"), F.lit(1)).otherwise(F.lit(0)),
	)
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
		"month_helpful_p75",
		"helpful_review",
		"store",
		"price_usd",
	)
)

gold_ml.write.mode("overwrite").format("delta").saveAsTable("gold_ml_review_features")

print("Gold ML table written: gold_ml_review_features")

# COMMAND ----------
# Export Gold ML in portable format and verify loadability.
spark.table("gold_ml_review_features").write.mode("overwrite").parquet(export_path)

exported_df = spark.read.parquet(export_path)
source_count = spark.table("gold_ml_review_features").count()
export_count = exported_df.count()

assert source_count == export_count
print(f"Export verification passed. source_count={source_count}, export_count={export_count}")
print(f"Export location: {export_path}")

# COMMAND ----------
spark.sql("SELECT * FROM gold_bi_product_month ORDER BY review_count DESC LIMIT 20").show(truncate=False)
spark.sql("SELECT helpful_review, COUNT(*) AS n FROM gold_ml_review_features GROUP BY helpful_review ORDER BY helpful_review").show(truncate=False)
