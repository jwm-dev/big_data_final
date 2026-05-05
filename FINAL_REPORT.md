<style>
/* Academic Publishing Aesthetics */
@page {
    margin: 1in;
}
body {
    font-family: "Times New Roman", Times, serif;
    font-size: 11pt;
    line-height: 1.5;
    color: #000;
}
.title-block {
    text-align: center;
    margin-bottom: 30px;
}
.title-block h1 {
    font-size: 20pt;
    font-weight: normal;
    margin-bottom: 10px;
    line-height: 1.2;
}
.title-block p {
    font-family: "Arial", sans-serif;
    font-size: 11pt;
    margin: 3px 0;
}
.executive-summary {
    font-size: 10.5pt;
    margin: 0 0.5in 25px 0.5in;
    text-align: left;
}
.content-columns {
    column-count: 2;
    column-gap: 0.4in;
    text-align: left; /* Removed justify to prevent clunky spacing */
}
h2 {
    font-size: 12pt;
    font-weight: bold;
    text-transform: uppercase;
    text-align: left;
    border-bottom: 1px solid #ccc;
    margin-top: 1.5em;
    margin-bottom: 0.8em;
    padding-bottom: 3px;
}
h3 {
    font-size: 11pt;
    font-weight: bold;
    font-style: italic;
    margin-top: 1.2em;
    margin-bottom: 0.4em;
}
ul, ol {
    margin-top: 0.2em;
    padding-left: 20px;
}
li {
    margin-bottom: 0.3em;
}
code {
    font-family: "Courier New", Courier, monospace !important;
    font-size: 0.92em !important; /* slightly smaller than body */
    background-color: #f4f6f8 !important;
    padding: 0.08em 0.28em !important;
    border-radius: 3px !important;
    vertical-align: baseline !important;
    display: inline !important;
}
/* Fenced code blocks and syntax-highlighted blocks */
pre, pre code, code[class*="language-"], pre[class*="language-"] {
    font-family: "Courier New", Courier, monospace !important;
    font-size: 8pt !important; /* more compact for printed PDF */
    line-height: 1.1 !important;
    background-color: #f4f6f8 !important;
    padding: 0.45em 0.55em !important;
    border-radius: 3px !important;
    overflow-x: auto !important;
    white-space: pre-wrap !important; /* allow wrapping to avoid overflow */
    word-break: break-word !important;
    max-width: 100% !important;
    display: block !important;
}

/* Highlight.js / Prism containers */
.hljs, .token-line {
    font-size: 8pt !important;
}

/* Reduce spacing around very large code blocks to save pages */
pre { margin: 0.4em 0 !important; padding: 0.4em !important; }
</style>

<div class="title-block">
    <h1>Amazon Reviews Analytics: A Distributed Pipeline and GPU-Accelerated Machine Learning Architecture</h1>
    <p><strong>Jeffrey Gregory</strong></p>
    <p>Big Data AAI-3213 | Semester Project Final Report</p>
</div>

<div class="executive-summary">
<strong>Executive Summary:</strong> This project established a comprehensive data ecosystem utilizing the Amazon Reviews 2023 dataset (McAuley Lab) to diagnose product quality degradation and predict review "helpfulness." Over 43.9 million electronics reviews and ratings were processed through a robust Medallion pipeline in Databricks to clean, impute, and aggregate structural elements. For the business stakeholders, aggregated dashboards tracked historical quality signals. For the predictive layer, an XGBoost classification workflow was trained to predict helpfulness. This pipeline demonstrated the capacity of distributed Spark architectures and yielded a 3.44x algorithmic speedup by executing XGBoost across natively accessed GPU frameworks. Crucially, post-modeling analysis revealed that stripping semantic text arrays during ETL aggregates severely limits predictive viability, establishing the need for future NLP integration.
</div>

<div class="content-columns">

## I. Framing the Objective

Modern e-commerce platforms thrive on the volume and quality of consumer feedback, yet pure chronological sorting fails to support true buyer decisions. 

To address this, the project utilized the Amazon Reviews 2023 dataset, specifically focusing on the **Electronics** metadata payload (encompassing 43.9M total ratings and reviews across 1.6M items). Because a 27GB raw JSONL payload far exceeds single-node memory constraints, this workload demanded an enterprise cloud orchestration environment utilizing Apache Spark.

We scoped two direct decisions mapped to two key stakeholders:
1. **Electronics Product Managers:** Need to flag degrading products. We proposed heuristically tracking items falling below `3.5` stars over a trailing 3-month window with a minimum batch review size. 
2. **Marketplace Quality Analysts:** Need to bubble up high-signal reviews. This required training a classification model to mathematically identify dynamically "helpful" reviews against standard conversational noise.

## II. Medallion Pipeline Architecture

To securely process these JSONL files, we utilized the Medallion architecture (Bronze, Silver, Gold), preserving strict data cleaning definitions across the workflow.

**Bronze Layer:** Data entered via a Unity Catalog Volume. The Delta tables preserved the raw payload state and strictly appended `_ingest_ts` and `_source_file` lineage metadata for auditability.

**Silver Layer:** This step formalized the cleaning contract map. Missing values were constrained and typed:
- *Deduplication:* Handled via a surrogate composite key. 
- *Imputation:* Dropping missing records forfeits valuable modeling context. Thus, missing `price_usd` elements were median-imputed, and null `store` variables were mapped string-literally to `"UNKNOWN"`.
- *Text Logging Limitations:* Review text strings were temporarily measured by character length, rather than preserving massive NLP arrays directly.

**Gold Level (Bifurcated):**
- **Gold-BI:** Data was aggregated strictly to an `(asin, year_month)` grouping dimension, sacrificing review text, to power diagnostic dashboards tracking brand/score decays. Target IDs were resolved into human-readable product names for Product Manager interpretability.
- **Gold-ML:** Data was returned to an individual `review_id` row-grain to structure tabular arrays needed to train an ML classifier.

## III. Distributed Query Optimization

Operating in a distributed environment uncovers deep algorithmic bottlenecks. Utilizing Databricks Query Profiles, we examined our Silver Build operator plans. 

Our heaviest operation was joining the central review repository against dimensional metadata mapping on `parent_asin`. Initially, traditional physical plans (`#EXPLAIN`) projected severe time penalties via `PhotonShuffleExchange`.

Assuming spark required forceful optimization to handle this massive dimension lookup, we manually engineered a **Broadcast Hint** (`/*+ BROADCAST(m) */`) onto the metadata query string. 

**The Discovery:** Analysis of the `q1_silver_before.explain.txt` and `q1_silver_after` revealed identical physical plans. Both utilized a `PhotonBroadcastHashJoin`. The Databricks **Photon Optimizer** natively overrides unoptimized user code autonomously by background-sweeping and broadcasting dimensions below standard thresholds. While the manual integration proved the theoretical mechanism—preventing network cluster shuffling by mapping static arrays cleanly into executor memory—Photon's automated intelligence rendered the specific manual intervention redundant.

## IV. Accelerated Machine Learning

To evaluate whether a review was "Helpful", we formulated the target as a binary label (`1` if a review’s helpful vote count fell into the top quartile of its peer category-month). Using the `Industrial_and_Scientific` partition locally (5.1M records, ~2GB Parquet) for exact hardware validation, we measured the execution bounds.

### A. Feature Strategy
The dataset was composed of `rating`, calculated `review_length_chars`, imputed `price_usd`, and label-encoded categorical `store` data. We executed an 80/20 train/test split. Because E-commerce helpfulness-voting reflects massive class imbalances, we implemented `scikit-learn`'s `stratify=y` flag to enforce parallel label distribution ratios across the isolated test vectors.

### B. CPU vs. GPU Acceleration Profiling
We trained mirrored XGBoost algorithmic models (`n_estimators=200`, `max_depth=6`) over the 5 million row validation set.
- **CPU Time (`device="cpu"`):** 7.99 seconds
- **GPU Time (`device="cuda"`):** 2.32 seconds

**Conclusion:** At massive volumes, algorithmic binning thresholds overwhelm CPU local math caches. Calling native NVIDIA GPU trees wholly circumvents typical PCI-e bridging latency, delivering a proven **3.44x algorithmic enhancement**.

### C. Empirical Error Analysis
While our evaluations yielded impressive statistics (**Accuracy: 0.9351**, **F1: 0.9095**), qualitative error tracking exposed massive blind spots born during our aggregation process. 

Because we previously discarded unstructured review text from the Gold-ML boundaries, the model depended heavily on `review_length_chars`. It generated widespread **False Positives** when buyers wrote long, subjective, "diary-like" reviews, equating sheer length to helpfulness. Correspondingly, **False Negatives** were triggered on effectively brief reviews (e.g. "The calipers calibrate perfectly") because the shortened character length mechanically penalized the algorithm payload. 

## V. Conclusion

The Amazon Reviews pipeline executed a highly resilient Medallion architectural build, gracefully scaling to handle over 40 million records in a cloud-distributed engine. Optimization insights revealed how Databricks Photon automatically shields operations from expensive Network Shuffling payloads via Broadcast arrays, and localized tests codified how tabular tree structures generate sweeping GPU efficiency gains. 

Ultimately, however, identifying true qualitative value necessitates analyzing meaning, not just integers. Subsequent framework iterations must natively adopt Natural Language Processing (NLP) token embedding schemas strictly within the Silver boundaries, abandoning purely scalar textual evaluations directly prior to inference arrays.

</div>