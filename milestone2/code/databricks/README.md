# Milestone 2 Databricks Pipeline (CLI-Driven)

This folder contains a re-runnable implementation of the Milestone 2 medallion pipeline for Amazon Reviews 2023 Electronics.

Validated workspace defaults used in successful runs:

- catalog: `workspace`
- schema: `hw2_etl_pipeline`
- volume: `amazon_reviews`
- category: `Electronics`

## Files

- `medallion_pipeline_notebook.py`: Databricks notebook source implementing Bronze, Silver, Gold-BI, Gold-ML, and export verification.
- `acquire_electronics_data_notebook.py`: Databricks notebook source that downloads the Electronics review + metadata files from Hugging Face into UC Volume paths.
- `run_milestone2_bootstrap_any_account.py`: end-to-end bootstrap script that imports notebooks, acquires data, and runs the ML2 medallion pipeline on any Databricks account.
- `run_milestone2_via_cli.sh`: imports notebook via Databricks CLI, submits run, and polls to completion.
- `query_profiling_notebook.py`: profiling notebook source for Milestone 3 representative query timing and plan evidence.
- `run_milestone3_part3_via_api.sh`: imports profiling notebook and orchestrates a run through `databricks api` endpoints.
- `dashboard_queries.sql`: 4 SQL queries for Databricks SQL dashboard tiles.
- `config/milestone2.bootstrap.config.example.json`: template for account-portable Step 0 bootstrap (data acquisition + pipeline execution).
- `config/milestone2.pipeline.config.example.json`: config template for profile/cluster/catalog/schema/volume/category.
- `config/milestone3.profile.config.example.json`: config template for Part 3 API-driven profiling runs.
- `jobs/milestone2_runs_submit.example.json`: sample payload for `databricks runs submit`.

## Prerequisites

1. Databricks CLI installed (`databricks --version`).
2. Databricks profile configured:

```bash
databricks configure --profile DEFAULT
```

3. Data uploaded to UC Volume:

- `/Volumes/<catalog>/<schema>/<volume>/raw/review_categories/Electronics.jsonl`
- `/Volumes/<catalog>/<schema>/<volume>/raw/meta_categories/meta_Electronics.jsonl`

## Run the pipeline

Recommended for clean-account reproducibility (Step 0):

```bash
cp databricks/config/milestone2.bootstrap.config.example.json databricks/config/milestone2.bootstrap.config.json
python databricks/run_milestone2_bootstrap_any_account.py --config databricks/config/milestone2.bootstrap.config.json
```

This step imports acquisition + pipeline notebooks, downloads the same ML2 dataset, runs the pipeline, and writes `evidence/m2_bootstrap_reproducibility.json`.
If the configured profile does not exist, the script falls back to the first valid profile from `databricks auth profiles`.

1. Copy the config template and edit values:

```bash
cp databricks/config/milestone2.pipeline.config.example.json databricks/config/milestone2.pipeline.config.json
```

2. Run:

```bash
bash databricks/run_milestone2_via_cli.sh databricks/config/milestone2.pipeline.config.json
```

## Tables produced

In `<catalog>.<schema>`:

- `bronze_reviews`
- `bronze_meta`
- `silver_reviews`
- `silver_meta`
- `silver_reviews_enriched`
- `gold_bi_product_month`
- `gold_ml_review_features`

## Export output

Parquet export path:

- `/Volumes/<catalog>/<schema>/<volume>/exports/gold_ml_features_electronics`

The notebook validates export row count parity with `gold_ml_review_features`.

## Dashboard

Use `dashboard_queries.sql` to create a Databricks SQL dashboard with 2-4 tiles aligned to the BI question.

## Milestone 3 Part 3 (CLI API Profiling)

This repo includes an API-driven profiling workflow for Part 3 optimization proposals.

1. Copy and edit the Part 3 config:

```bash
cp databricks/config/milestone3.profile.config.example.json databricks/config/milestone3.profile.config.json
```

2. Run profiling via Databricks CLI API commands:

```bash
bash databricks/run_milestone3_part3_via_api.sh databricks/config/milestone3.profile.config.json
```

3. Inspect generated artifacts in `evidence/`:

- `m3_part3_run_api_<run_id>.json`
- `m3_part3_notebook_output_<run_id>.json`
- `m3_part3_query_history_<run_id>.json`
- `m3_part3_metrics_summary_<run_id>.json`

Use these evidence files together with Databricks Query Profile screenshots to write the Part 3 mechanism-based optimization proposals.

## Latest Evidence

- Pipeline success run id: `612263984284229`
- Evidence run id: `233081761946483`
- Silver contract checks: all zero violations, duplicate_review_ids = 0
- Gold-ML export row parity: matched (`43,408,924` rows)
