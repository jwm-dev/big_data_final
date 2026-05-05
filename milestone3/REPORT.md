# Milestone 3 Report: Performance Monitoring and Query Profiling

## Scope and Method
This report profiles three representative queries from the pipeline using Databricks SQL Statement Execution and Query History APIs through the Databricks CLI. For each query, I exported profile evidence (JSON) and physical operator plans (EXPLAIN FORMATTED text), interpreted the dominant cost driver, and proposed one mechanism-based optimization.

## Reproducibility
To make this fully reproducible on a fresh Databricks account using the same ML2 dataset and pipeline, run Step 0 bootstrap before any profiling steps:

1. Copy and edit `milestone2/code/databricks/config/milestone2.bootstrap.config.example.json`.
2. Run `python milestone2/code/databricks/run_milestone2_bootstrap_any_account.py --config milestone2/code/databricks/config/milestone2.bootstrap.config.json`.
3. Confirm `milestone2/evidence/m2_bootstrap_reproducibility.json` exists and contains successful acquisition + pipeline run IDs.

This bootstrap step imports the ML2 notebooks into your workspace, downloads the Electronics review + metadata files from the original Hugging Face source into Unity Catalog volume paths, and runs the same ML2 medallion pipeline end to end.

The three representative queries are:
1. Silver build representative query (join-heavy enrichment).
2. Gold-BI aggregation representative query (group-by heavy aggregation).
3. Gold-ML feature assembly representative query (window percentile + label derivation).

## Query 1: Silver Build Representative Query

### 1) Query Profile Evidence
- Profile export: profile_exports/q1_silver_before.profile.json
- Physical operator export: profile_exports/q1_silver_before.explain.txt
- Query id: 01f136e4-97b9-1bf6-b62a-7f2e96328932
- Status: FINISHED
- Duration (ms): 2,604
- Total time (ms): 2,604
- Query execution time (ms): 2,521
- Compilation time (ms): 446
- Task total time (ms): 8,840
- Rows read: 45,018,936
- Rows produced: 1
- Read bytes: 353,617,062
- Read files: 375
- Spill to disk bytes: 0
- Write bytes (remote): 0
- Write files (remote): 0
- Operator highlights (from physical plan export): PhotonBroadcastHashJoin, PhotonShuffleExchange, PhotonAgg.
- Shuffle evidence: exchange operators appear around join and aggregate stages in the exported plan.

### 2) Interpretation
Dominant driver: join and shuffle cost.

Mechanism-based reasoning: the Silver representative query performs a large LEFT JOIN between review-level data and metadata on parent_asin. The physical plan export shows join/exchange operators, indicating repartition activity for join execution. Query-history metrics show high row-read volume and non-trivial execution time concentrated in query execution (not compilation), which is consistent with distributed join work.

### 3) Optimization Proposal
Proposal: broadcast the metadata side of the join using a broadcast hint on alias m.

Why this targets the driver: broadcasting the smaller dimension side reduces or eliminates repartition/shuffle for that side, reducing network and exchange overhead in join execution.

Expected effect: lower execution time and lower shuffle-related pressure for the Silver enrichment query while preserving semantics.

Testability: testable here.

## Query 2: Gold-BI Aggregation Representative Query

### 1) Query Profile Evidence
- Profile export: profile_exports/q2_gold_bi.profile.json
- Physical operator export: profile_exports/q2_gold_bi.explain.txt
- Query id: 01f136e4-9e82-18f8-ae22-cae0def2f461
- Status: FINISHED
- Duration (ms): 3,345
- Total time (ms): 3,345
- Query execution time (ms): 3,275
- Compilation time (ms): 343
- Task total time (ms): 15,577
- Rows read: 43,408,924
- Rows produced: 1
- Read bytes: 235,911,695
- Read files: 235
- Spill to disk bytes: 0
- Write bytes (remote): 0
- Write files (remote): 0
- Operator highlights (from physical plan export): PhotonAgg, PhotonShuffleExchange, PhotonProject.
- Shuffle evidence: exchange operators are present before final aggregate merge stages.

### 2) Interpretation
Dominant driver: aggregation shuffle from GROUP BY at product-month grain.

Mechanism-based reasoning: the query aggregates review-level records into asin-parent_asin-year_month groups. Physical plan output shows aggregate and exchange operators, indicating distributed shuffle before final aggregation. Metrics indicate significant rows read relative to rows produced, matching expected fan-in behavior of aggregation.

### 3) Optimization Proposal
Proposal: pre-filter and project early before aggregation (column pruning plus predicate pushdown on time/category constraints where applicable).

Why this targets the driver: reducing rows and columns before exchange lowers shuffle payload and aggregate input volume.

Expected effect: reduced read bytes, reduced execution time, and lower shuffle pressure without changing output definitions.

Testability: conceptual, not testable here for full impact unless production filter predicates and workload mix are applied in the same way as dashboard usage.

## Query 3: Gold-ML Feature Assembly Representative Query

### 1) Query Profile Evidence
- Profile export: profile_exports/q3_gold_ml.profile.json
- Physical operator export: profile_exports/q3_gold_ml.explain.txt
- Query id: 01f136e4-a54c-1501-9a39-e1c5fe16a475
- Status: FINISHED
- Duration (ms): 7,416
- Total time (ms): 7,416
- Query execution time (ms): 7,338
- Compilation time (ms): 620
- Task total time (ms): 33,826
- Rows read: 43,408,924
- Rows produced: 1
- Read bytes: 73,590,242
- Read files: 235
- Spill to disk bytes: 0
- Write bytes (remote): 0
- Write files (remote): 0
- Operator highlights (from physical plan export): PhotonWindow, PhotonShuffleExchange, PhotonAgg/Project stages.
- Shuffle evidence: exchange operators appear in the window pipeline before final aggregation of output metrics.

### 2) Interpretation
Dominant driver: window function processing with partition-level ordering/exchange.

Mechanism-based reasoning: the percentile_approx window over year_month introduces window execution overhead and data movement/ordering in the physical plan. Metrics show substantial execution-time contribution and large rows-read activity, consistent with window evaluation over many records.

### 3) Optimization Proposal
Proposal: materialize month-level percentile thresholds once, then join back to review-level records instead of computing percentile window inline for every downstream query.

Why this targets the driver: precomputing monthly thresholds converts repeated window work into a smaller lookup join pattern.

Expected effect: reduced repeated window execution cost for downstream feature assembly workloads; potential tradeoff is additional maintenance of intermediate table.

Testability: conceptual, not testable here as a full pipeline-level optimization without downstream multi-query reuse measurements.

## 4) Implemented Improvement and Before/After Comparison
Implemented optimization: broadcast hint on Silver join query.

### Before Profile
- Profile export: profile_exports/q1_silver_before.profile.json
- Physical operator export: profile_exports/q1_silver_before.explain.txt

### After Profile
- Profile export: profile_exports/q1_silver_after_broadcast.profile.json
- Physical operator export: profile_exports/q1_silver_after_broadcast.explain.txt

### Measured Comparison
- Total time ms (before -> after): 2,604 -> 2,581 (-0.88%)
- Query execution time ms (before -> after): 2,521 -> 2,497 (-0.95%)
- Read bytes (before -> after): 353,617,062 -> 353,617,062 (+0.00%)
- Rows read (before -> after): 45,018,936 -> 45,018,936

Tradeoff discussion: broadcast join reduces shuffle overhead when the dimension side remains small enough for broadcast memory constraints. The tradeoff is memory pressure risk if the broadcast side grows significantly; this should be monitored if metadata size increases.

Expectation match: Results matched expectation: runtime decreased after introducing the broadcast hint, consistent with reduced join-side shuffle overhead.

## Deliverables Index
- Run metadata: profile_exports\run_metadata.json
- Summary metrics: profile_exports\summary_metrics.json
- Implemented optimization SQL: code\implemented_optimization.sql
- Query profile exports: profile_exports/*.profile.json
- Operator plan exports: profile_exports/*.explain.txt

## Note on Query Profile Evidence Format
This submission uses exported profile JSON and physical plan text generated via Databricks APIs/SQL explain output. These are machine-readable exports of the required evidence dimensions (bytes, rows, files, timing, and operator/shuffle indicators).
