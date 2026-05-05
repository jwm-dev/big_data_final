---
marp: true
theme: default
paginate: true
header: 'Amazon Reviews Pipeline — Final Presentation'
footer: 'Jeffrey Gregory | Big Data AAI-3213'
style: |
  section { background-color: #ffffff; font-family: 'Helvetica Neue', Arial, sans-serif; color: #222; }
  h1 { color: #173a5e }
  h2 { color: #173a5e; border-bottom: 1px solid #e6eef8 }
  table { width: 100%; font-size: 0.9em }
  th { background: #173a5e; color: white; padding: 0.45em }
  td { padding: 0.4em }
---

# Amazon Reviews Analytics Pipeline — Final Presentation
## Milestones 1→4, a Narrative

---

## Selected Project Dataset
- I chose to use the **Amazon Reviews 2023** dataset by McAuley Labs, available on Hugging Face at:
- https://huggingface.co/datasets/McAuley-Lab/Amazon-Reviews-2023

---

## Executive Summary
- Built a reproducible Medallion pipeline (Bronze→Silver→Gold) in Databricks for Amazon Reviews.
- Profiled heavy Spark operators and validated a broadcast-based optimization; Databricks Photon frequently auto-broadcasts small dims.
- Pivoted in Milestone 4 to run GPU-accelerated XGBoost locally on the `Industrial_and_Scientific` subset due to paid Databricks GPU limits.
- ML outcome: high top-line metrics (Accuracy 93.5%, F1 90.9%) but semantic limitations demand NLP features.

---

## Timeline
- **M1 (Proposal):** Defined scope, medallion plan, business decisions (Product Managers, Quality Analysts).
- **M2 (Pipeline):** Implemented Bronze→Silver→Gold via Databricks CLI; reproducible bootstrap scripts included.
- **M3 (Profiling):** Exported query profiles and plans; investigated shuffle-heavy joins and aggregation costs.
- **M4 (ML):** Switched to local GPU runs using `Industrial_and_Scientific` (5.1M rows) to benchmark CPU vs GPU.

---

## Data & Scale
| Context | Value |
| :--- | :--- |
| Electronics subset (planned) | ~27 GB raw JSONL; category-wide ~43.9M reviews |
| Local ML subset used (M4 pivot) | `Industrial_and_Scientific` ≈ 5.1M rows (~2 GB) |
| Repro scripts | `milestone2/code/databricks/run_milestone2_bootstrap_any_account.py` |

---

## Medallion: Bronze 
- Raw JSONL → Delta tables; preserved original payload.
- Auditability and ability to re-run/repair ingest; added `_ingest_ts` and `_source_file` for traceability.
- Bronze keeps raw fields; no semantic drops at ingest.

---

## Medallion: Silver 
- Cleaning contract (dedupe, type enforce, impute, derive features).
- Ensures a stable, reproducible feature surface for BI and ML.
- Key ops (from code): dedup by `hash(user_id, asin, timestamp)`, `rating` clipped to [1,5], `price_usd` median-imputed, `store` → `UNKNOWN`.

---

## Medallion: Gold
- Gold-BI: aggregated to `(asin, year_month)` for dashboards (monthly volume, median helpful, rating drift).
- Gold-ML: flattened per-`review_id` feature vectors for training; retains `review_id`, `asin`, `parent_asin`, `user_id` for tracing.
- Note: review text was not preserved as full token arrays in Gold-ML (only lightweight signals like length).

---

## Query Profiling — Representative Findings
- Q1 (Silver join): heavy read rows (~45M), operators showed joins and exchanges in profile exports.
- Q2 (Gold-BI agg): aggregate/group-by dominated by shuffle before final merge.
- Q3 (Gold-ML window): window functions (percentile) introduced partition ordering costs.
- Implemented test: broadcast hint on metadata join; physical plans before/after matched due to Photon auto-optimizations (see repo `profile_exports/`).

---

## Optimization: Mechanism & Reality
- Mechanism: Broadcast dimension side to avoid shuffle (`/*+ BROADCAST(m) */`).
- Reality: Databricks Photon optimizer can auto-broadcast small dims; `q1_silver_before.explain.txt` vs `q1_silver_after_broadcast.explain.txt` show `PhotonBroadcastHashJoin` in both.
- Conclusion: Broadcast reasoning is correct; Photon may have already applied it. Documented for reproducibility and reviewer clarity.

---

## ML Setup
- Features used: `rating`, `rating_sq`, `review_length_chars`, `verified_purchase`, `price_usd` (imputed), `store` (label-encoded).
- Target: `helpful_review` = 1 if helpful votes in top quartile within category-month.
- Split: 80/20 `train_test_split()` with `stratify=y` to preserve class ratio.
- Model: XGBoost (`n_estimators=200`, `max_depth=6`, `learning_rate=0.1`).

---

## ML Results & Hardware 
| Engine | Flag | Time |
| :--- | :---: | :---: |
| CPU baseline | `device="cpu"` | 7.99 s |
| GPU (local) | `device="cuda"` | 2.32 s |

- Top-line metrics: Accuracy 93.5%, F1 90.9% (M4 report).
- GPU speedup: ~3.44x on 5.1M-row workload (local benchmark).

---

## Error Analysis — Why NLP is required
- Observation: model over-relies on `review_length_chars` (scalar proxy) leading to false positives/negatives.
- Example failure modes: long rambling reviews scored high; concise expert reviews scored low.
- Remedy: add Silver-layer NLP (sentence embeddings or TF-IDF+dim-reduction) before Gold-ML export.

---

## Repro & Evidence
- Bootstrap + reproduce: `milestone2/code/databricks/run_milestone2_bootstrap_any_account.py`
- Query profiles & plans: `milestone3/profile_exports/` (explain.txt & .profile.json)
- ML training & timing: `milestone4/code/` and `milestone4/REPORT_M4.md`
- Verified run IDs (Milestone 2 README): acquisition run `725497648060484`, pipeline run `612263984284229`.

---

## Appendix: Suggested Next Steps
1. Re-run Silver to compute and persist NLP embeddings (sentence-BERT) for each review.
2. Retrain Gold-ML including embedding vectors (or PCA reduced vectors) and re-evaluate fairness across short/long review strata.
3. If cloud GPU access is available, re-run end-to-end on Databricks GPU cluster and compare end-to-end reproducibility to local runs.

---

## Github Repo Link
- https://github.com/jwm-dev/big_data_final/tree/main
- Available as reference, should contain all necessary artifacts for reproduction.

---

## Thank you — Questions?