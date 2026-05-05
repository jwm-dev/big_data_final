# Milestone 4: GPU-Accelerated ML Using the Gold-ML Table

## 1. Data Verification

Data was sourced from the HuggingFace Amazon Reviews 2023 `Industrial_and_Scientific` dataset, representing approximately 2GB of raw data. The local extraction and transformation pipeline structured the raw JSON into our Medallion architecture, culminating in a Gold-ML Parquet export (`part-0000.parquet`).

### Verification Details
*   **Schema Consistency:** The schema matches the expected features predefined in Milestone 2: `rating`, `rating_sq`, `review_length_chars`, `verified_purchase`, `price_usd`, and the target label `helpful_review`. The categorical variable `store` was properly maintained and label-encoded locally.
*   **Missingness:** 
    *   `price_usd` and `store` demonstrated expected sparsity typical to industrial items. 
    *   Missing `price_usd` values were safely imputed using the median price.
    *   Missing `store` records were filled with an `"UNKNOWN"` string before Label Encoding.
*   **Splitting Strategy:** We performed an 80/20 train/test split utilizing `scikit-learn`'s `train_test_split()`. Given the extreme class imbalance of `helpful_review` flags, we applied `stratify=y` to ensure both our training and testing data retained the precise class proportions of the overall dataset.

## 2. Training Approach

We leveraged XGBoost for its native support of tree-based ensembling and seamless switching between CPU and GPU hardware configurations.

*   **CPU Baseline:** We trained an `XGBClassifier` (200 estimators, max depth 6, learning rate 0.1) utilizing the strict `"device": "cpu"` configuration for standard processing profiling.
*   **GPU Path:** We mirrored the identical model architecture, utilizing `"device": "cuda"` to push the training histograms to local NVIDIA GPU architecture, maintaining seed states to ensure mathematical parity between runs.

## 3. Evaluation Metrics and Error Analysis

*   **Accuracy:** 0.9351
*   **F1 Score (Weighted):** 0.9095

### Error Analysis (Based on Industrial & Scientific Constraints)

Our error analysis segregated False Positives (predicted helpful, but empirically unhelpful) and False Negatives (predicted unhelpful, but empirically helpful) to compute median feature profiles across testing data. 

**Findings:**
*   **False Positives:** The model frequently predicted long-length reviews as "helpful." In this specific subset, reviews can be incredibly lengthy but rambling, technically inaccurate, or entirely unhelpful to a domain expert purchasing scientific hardware. The model was "tricked" by length over substance.
*   **False Negatives:** The model often penalized short-length reviews. Conversely, many human buyers found extremely brief, binary validations (e.g., "The calipers calibrate perfectly to zero") highly helpful, which contradicted the underlying assumptions the model weighted toward.

## 4. GPU Timing Comparison

*   **CPU Training Time:** 7.9901 seconds
*   **GPU Training Time:** 2.3220 seconds
*   **Calculated Speedup:** 3.44x

### Hardware Analysis and Justification

The GPU speedup on the `Industrial_and_Scientific` set was definitely observable. XGBoost benefits massively from parallelization during histogram building across trees. Though this distinct dataset category is smaller than "Electronics" or "Books," totaling roughly ~2GB in memory, it still possessed 5.1M records. 

While small datasets often run fast purely on CPU because they fit inside CPU cache boundaries, a 5M row DataFrame with tree max-depth parameters successfully overwhelmed standard CPU arithmetic pipelines. The PCI-e data transfer overhead to the VRAM was heavily amortized resulting in an explicitly measured **3.44x time reduction** via NVIDIA GPU processing. Transitioning to the original `Electronics` dataset would exponentially amplify this hardware gap and would exemplify the necessity of the GPU and a cloud computing environment like Databricks.