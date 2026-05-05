# Databricks notebook source
# MAGIC %md
# MAGIC # Milestone 4: GPU-Accelerated ML Using the Gold-ML Table
# MAGIC
# MAGIC This notebook demonstrates loading the exported Gold ML features, verifying the schema, performing a train/test split, and training an XGBoost model on both CPU and GPU to compare performance.

# COMMAND ----------
# MAGIC %pip install xgboost scikit-learn pandas pyarrow matplotlib seaborn
# MAGIC dbutils.library.restartPython()

# COMMAND ----------
import time
import pandas as pd
import xgboost as xgb
import matplotlib.pyplot as plt
import seaborn as sns
from sklearn.model_selection import train_test_split
from sklearn.metrics import accuracy_score, f1_score, classification_report, confusion_matrix
from sklearn.preprocessing import LabelEncoder
from pyspark.sql import SparkSession

# Re-init spark (available in Databricks automatically)
try:
	spark  # type: ignore[name-defined]
except NameError:
	spark = SparkSession.builder.getOrCreate()

# COMMAND ----------
dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "bigdata")
dbutils.widgets.text("volume", "amazon_reviews")
dbutils.widgets.text("category", "Electronics")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
volume = dbutils.widgets.get("volume")
category = dbutils.widgets.get("category")

export_path = f"/Volumes/{catalog}/{schema}/{volume}/exports/gold_ml_features_{category.lower()}"

print(f"Loading Gold ML features from: {export_path}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1. Load and Verify Data

# COMMAND ----------
# Load the parquet file exported from Milestone 2
df_spark = spark.read.parquet(export_path)

# Show schema to verify
df_spark.printSchema()

# Convert to pandas for scikit-learn/xgboost processing (assuming data fits in memory)
print("Converting Spark DataFrame to Pandas DataFrame...")
df = df_spark.toPandas()

print(f"Dataset shape: {df.shape}")

# Verify Missingness (we expect some missing price/store but minimal missingness for core review fields)
print("\nMissing values per column:")
print(df.isnull().sum())

# COMMAND ----------
# MAGIC %md
# MAGIC ## Feature Engineering & Train/Test Split
# MAGIC Target: `helpful_review`
# MAGIC
# MAGIC Features (Numeric/Categorical): `rating`, `rating_sq`, `review_length_chars`, `verified_purchase`, `price_usd`, `store`

# COMMAND ----------
# Fill missing values for ML compatibility
df['price_usd'] = df['price_usd'].fillna(df['price_usd'].median())
df['store'] = df['store'].fillna("UNKNOWN")
df['verified_purchase'] = df['verified_purchase'].astype(int)

# Encode categorical feature 'store'
le = LabelEncoder()
df['store_encoded'] = le.fit_transform(df['store'].astype(str))

features = ['rating', 'rating_sq', 'review_length_chars', 'verified_purchase', 'price_usd', 'store_encoded']
target = 'helpful_review'

X = df[features]
y = df[target]

# Train/test split strategy: 80% train, 20% test, stratified to handle potential target imbalance
X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42, stratify=y)

print(f"Training set size: {X_train.shape[0]}")
print(f"Testing set size: {X_test.shape[0]}")
print(f"Target distribution in train:\n{y_train.value_counts(normalize=True)}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Train Two Paths (CPU vs GPU Baseline)
# MAGIC Using XGBoost CPU (`hist`) vs GPU (`hist` with `device='cuda'` or legacy `tree_method='gpu_hist'`)

# COMMAND ----------
import time

def train_and_eval_xgb(device_config, config_name):
    print(f"\n--- Training {config_name} ---")
    
    # Initialize XGBoost model
    # Note: For modern XGBoost, use `device="cuda"` or `tree_method="hist"` with `device="cuda"`.
    # Fallback to `tree_method="gpu_hist"` for older XGBoost versions.
    model = xgb.XGBClassifier(
        n_estimators=200,
        max_depth=6,
        learning_rate=0.1,
        random_state=42,
        **device_config
    )
    
    # Measure Training Time
    start_time = time.time()
    model.fit(X_train, y_train)
    train_time = time.time() - start_time
    print(f"Training Time ({config_name}): {train_time:.2f} seconds")
    
    # Predict and Eval
    y_pred = model.predict(X_test)
    acc = accuracy_score(y_test, y_pred)
    f1 = f1_score(y_test, y_pred)
    
    print(f"Accuracy: {acc:.4f} | F1 Score: {f1:.4f}")
    
    return model, train_time, y_pred

# COMMAND ----------
# 1. CPU Path
cpu_config = {"device": "cpu"} # For older versions: {"tree_method": "hist"}
cpu_model, cpu_time, cpu_preds = train_and_eval_xgb(cpu_config, "CPU Baseline")

# COMMAND ----------
# 2. GPU Path
gpu_config = {"device": "cuda"} # For older versions: {"tree_method": "gpu_hist"}
try:
    gpu_model, gpu_time, gpu_preds = train_and_eval_xgb(gpu_config, "GPU Accelerated")
except Exception as e:
    print(f"Error training on GPU. Ensure the environment has GPU access and RAPIDS/CUDA configured.\nError: {e}")
    gpu_time = None
    gpu_preds = None

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. Evaluate and Analyze Errors

# COMMAND ----------
print("Classification Report (CPU Model) as Proxy for Baseline:")
print(classification_report(y_test, cpu_preds))

# Confusion Matrix
cm = confusion_matrix(y_test, cpu_preds)
plt.figure(figsize=(6, 5))
sns.heatmap(cm, annot=True, fmt='d', cmap='Blues')
plt.xlabel('Predicted')
plt.ylabel('Actual')
plt.title('Confusion Matrix - Helpful Review Prediction')
plt.show()

# Error Analysis DataFrame
error_df = X_test.copy()
error_df['Actual'] = y_test
error_df['Predicted'] = cpu_preds
error_df['Error'] = error_df['Actual'] != error_df['Predicted']

error_rates = pd.DataFrame()
print("Error Distribution Summary:")
print("Are errors typically occurring for shorter reviews? Average length of correct vs incorrect:")
print(error_df.groupby('Error')['review_length_chars'].mean())

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4. GPU Analysis Summary

# COMMAND ----------
# Output Timing Comparison
print("\n========== TIMING COMPARISON ==========")
print(f"CPU Training Time: {cpu_time:.2f} seconds")
if gpu_time:
    speedup = cpu_time / gpu_time
    print(f"GPU Training Time: {gpu_time:.2f} seconds")
    print(f"GPU Speedup Factor: {speedup:.2x}")
else:
    print("GPU Training failed or skipped.")
    
print("\nEvaluation:")
print("Depending on data size, XGBoost might show enormous GPU speedups or remain CPU-bound. If dataset is < 1M rows, overhead from memory copy to GPU might outweigh raw compute benefits. For larger datasets, GPU acceleration usually provides a tangible speedup.")
