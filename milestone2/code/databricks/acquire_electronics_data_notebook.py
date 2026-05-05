# Databricks notebook source
import os
import json
import requests

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "hw2_etl_pipeline")
dbutils.widgets.text("volume", "amazon_reviews")
dbutils.widgets.text("category", "Electronics")
dbutils.widgets.dropdown("overwrite_download", "false", ["false", "true"])

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
VOLUME = dbutils.widgets.get("volume")
CATEGORY = dbutils.widgets.get("category")
OVERWRITE_DOWNLOAD = dbutils.widgets.get("overwrite_download").strip().lower() == "true"

BASE = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"
RAW_REVIEW_DIR = f"{BASE}/raw/review_categories"
RAW_META_DIR = f"{BASE}/raw/meta_categories"

REVIEW_URL = (
    "https://huggingface.co/datasets/McAuley-Lab/Amazon-Reviews-2023/resolve/main/"
    f"raw/review_categories/{CATEGORY}.jsonl?download=true"
)
META_URL = (
    "https://huggingface.co/datasets/McAuley-Lab/Amazon-Reviews-2023/resolve/main/"
    f"raw/meta_categories/meta_{CATEGORY}.jsonl?download=true"
)

REVIEW_DEST = f"{RAW_REVIEW_DIR}/{CATEGORY}.jsonl"
META_DEST = f"{RAW_META_DIR}/meta_{CATEGORY}.jsonl"


def ensure_volume() -> None:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME}")
    dbutils.fs.mkdirs(RAW_REVIEW_DIR)
    dbutils.fs.mkdirs(RAW_META_DIR)


def stream_download(url: str, dest: str, overwrite: bool = False) -> dict:
    if (not overwrite) and os.path.exists(dest) and os.path.getsize(dest) > 0:
        return {
            "dest": dest,
            "status": "skipped_existing",
            "bytes": os.path.getsize(dest),
        }

    tmp_dest = f"{dest}.part"
    if os.path.exists(tmp_dest):
        os.remove(tmp_dest)

    with requests.get(url, stream=True, timeout=120) as r:
        r.raise_for_status()
        with open(tmp_dest, "wb") as f:
            for chunk in r.iter_content(chunk_size=8 * 1024 * 1024):
                if chunk:
                    f.write(chunk)

    os.replace(tmp_dest, dest)

    return {
        "dest": dest,
        "status": "downloaded",
        "bytes": os.path.getsize(dest),
    }


ensure_volume()
review_result = stream_download(REVIEW_URL, REVIEW_DEST, overwrite=OVERWRITE_DOWNLOAD)
meta_result = stream_download(META_URL, META_DEST, overwrite=OVERWRITE_DOWNLOAD)

summary = {
    "catalog": CATALOG,
    "schema": SCHEMA,
    "volume": VOLUME,
    "category": CATEGORY,
    "overwrite_download": OVERWRITE_DOWNLOAD,
    "review_url": REVIEW_URL,
    "meta_url": META_URL,
    "review": review_result,
    "meta": meta_result,
}

print(json.dumps(summary))
dbutils.notebook.exit(json.dumps(summary))
