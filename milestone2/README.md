# Milestone 2

This folder is organized so a reviewer can reproduce the Databricks Milestone 2 pipeline and verify outputs end to end.

## Package Structure

- `code/`: all Python source files and Databricks pipeline assets.
- `evidence/`: run-derived JSON outputs used as objective validation artifacts.
- `data_artifacts/`: parquet artifact paths and retrieval notes.

## Reproduce From Scratch

0. Run the ML2 bootstrap step (new) to make the project reproducible on fresh accounts with no preloaded data:
   - `cp code/databricks/config/milestone2.bootstrap.config.example.json code/databricks/config/milestone2.bootstrap.config.json`
   - Edit `profile` and either set `existing_cluster_id` or leave `new_cluster` as `null` for auto-selection.
   - `python code/databricks/run_milestone2_bootstrap_any_account.py --config code/databricks/config/milestone2.bootstrap.config.json`
   - If the configured profile is missing, the script automatically falls back to the first valid profile returned by `databricks auth profiles`.

1. Configure Databricks CLI auth profile:
   - `databricks configure --profile DEFAULT`
2. Upload data to Unity Catalog volume (or run acquisition notebook source in `code/databricks/acquire_electronics_data_notebook.py`).
3. Import and run the pipeline notebook using:
   - `code/databricks/run_milestone2_via_cli.sh`
4. Execute evidence notebooks:
   - `code/databricks/pipeline_evidence_notebook.py`
   - `code/databricks/gold_output_validation_notebook.py`

The bootstrap step writes `evidence/m2_bootstrap_reproducibility.json` with run IDs and outputs for acquisition + pipeline.

## Verified Successful Run IDs

- Data acquisition run: `725497648060484`
- Pipeline run: `612263984284229`
- Pipeline evidence run: `233081761946483` (task `324883038597977`)
- Gold output evidence run: `187543203572139` (task `160403541887500`)

## Included Deliverables

- Final report PDF
- Pipeline + evidence notebook code
- Dashboard SQL queries (4 tiles)
- Silver/Gold/export evidence JSON files
