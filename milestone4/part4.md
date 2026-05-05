Semester Project
Milestone 4: GPU-Accelerated ML Using the Gold-ML Table
Purpose

In this milestone you will treat the Gold-ML table as a handoff boundary between your data pipeline and your modeling workflow. Working in a GPU-capable environment, you will train a model using both a CPU baseline and a GPU-accelerated path, evaluate model quality, and produce measurable evidence of where GPU acceleration helps and where it does not. The goal is not to build a competition-winning model but to demonstrate a complete, evidence-based ML workflow with a clear GPU story.
Task

Using the Gold-ML export from Milestone 2, complete the following.

1. Load and Verify Data

Load the Parquet or CSV file into your ML environment. Confirm that the schema matches your Milestone 2 design, that missingness is consistent with your expectations, and that a train/test split is in place. If you did not define a split in Milestone 2, create one here and document your splitting strategy.

2. Train Two Paths

CPU baseline. Train a baseline model using a CPU-only framework such as scikit-learn or a CPU training configuration in XGBoost, PyTorch, or TensorFlow.

GPU path. Train a comparable model using a GPU-accelerated path such as PyTorch or TensorFlow on GPU, RAPIDS cuML, or XGBoost with the gpu_hist tree method, depending on course tooling.

If you cannot access a GPU environment, run the CPU path only and include a clearly written GPU plan describing what framework you would use, how you would configure it, and what timing measurements you would collect.

3. Evaluate and Analyze Errors

Report appropriate evaluation metrics for your task (accuracy, F1, RMSE, silhouette score, etc.). Include a brief error analysis that identifies where the model fails and offers possible explanations, such as data quality gaps, feature limitations, label noise, or class imbalance.

4. GPU Analysis (measurement required)

Provide timing and/or profiling evidence comparing the CPU baseline and GPU path. Explain what benefited from GPU acceleration and what did not. A finding that GPU acceleration provided minimal benefit is perfectly acceptable if it is supported by evidence and reasoning about why (for example, small dataset size, I/O-bound workflow, or overhead from data transfer).
Deliverables

Submit a written report using the Homework 2 template that documents the data verification, training approach for both paths, evaluation metrics, error analysis, and GPU timing comparison. Include relevant code output, timing tables, and any profiling screenshots.

Submit your ML notebook(s) or script(s) separately. Code should be re-runnable in the environment you used.
Rubric
GPU-Accelerated ML Using the Gold-ML Table
GPU-Accelerated ML Using the Gold-ML Table
Criteria 	Ratings 	Pts
This criterion is linked to a Learning Outcome Data Loading & Verification
	
4 pts Excellent Schema, missingness, and train/test split confirmed with clear documentation.
3 pts Satisfactory Data loaded but verification is incomplete or split strategy is undocumented.
1 pts Insufficient Data loaded with no verification or split logic shown.
0 pts Missing No data loading evidence submitted.
	
4 pts
This criterion is linked to a Learning Outcome Model Training (CPU + GPU)
	
4 pts Excellent Both CPU and GPU paths implemented with clear configuration and methodology.
3 pts Satisfactory Both paths attempted but one is poorly documented or configured.
1.33 pts Insufficient Only one path implemented with no GPU plan provided.
0 pts Missing No training submitted.
	
4 pts
This criterion is linked to a Learning Outcome Evaluation & Error Analysis
	
4 pts Excellent Appropriate metrics reported with thoughtful error analysis explaining failure modes.
3 pts Satisfactory Metrics reported but error analysis is shallow or generic.
1 pts Insufficient Metrics missing or no error analysis provided.
0 pts Missing No evaluation submitted.
	
4 pts
This criterion is linked to a Learning Outcome GPU Analysis
	
4 pts Excellent Timing evidence provided with clear explanation of what benefited from GPU and why.
3 pts Satisfactory Timing comparison present but explanation of results is incomplete.
1 pts Insufficient No timing evidence, or claims made without supporting measurements.
0 pts Missing No GPU analysis submitted.
	
4 pts
This criterion is linked to a Learning Outcome Report Quality & Documentation
	
4 pts Excellent Report is clear, concise, and well-organized with evidence throughout.
3 pts Satisfactory Report covers required sections but some decisions lack justification.
1 pts Insufficient Report is disorganized, missing key sections, or inconsistent with code.
0 pts Missing No report submitted.
	
4 pts
Total Points: 20
