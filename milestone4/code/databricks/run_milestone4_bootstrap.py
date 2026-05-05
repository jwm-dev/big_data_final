from __future__ import annotations

import argparse
import base64
import json
import subprocess
import time
from pathlib import Path
from typing import Any, Dict, Optional

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = SCRIPT_DIR.parent.parent

def run_cmd(args: list[str]) -> str:
    print(f"Running: {' '.join(args)}")
    proc = subprocess.run(args, capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        raise RuntimeError(
            f"Command failed ({proc.returncode}): {' '.join(args)}\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        )
    return proc.stdout.strip()


def main():
    profile = "jwm-dev"
    notebook_path = "c:/Users/jwm-d/Desktop/milestone4/milestone4/code/databricks/gpu_ml_pipeline_notebook.py"
    remote_path = "/Users/jeffrey.gregory@ou.edu/milestone4_gpu_ml"

    # Import notebook
    run_cmd(["databricks", "workspace", "import", remote_path, "--file", notebook_path, "--language", "PYTHON", "--format", "SOURCE", "--overwrite", "-p", profile])
    print(f"Uploaded notebook to {remote_path}")

    # To fully automate execution, we would create a job specifying a GPU cluster.
    # However, since cluster policies and node types vary by account, we can instruct the user
    # to run it directly from the UI, OR try to run it via jobs create if we guess the GPU node type.
    
    # For now, print success and guide the user.
    print(f"\nNotebook successfully imported to Databricks Workspace at: {remote_path}")
    print("Please open the Databricks UI and run the notebook on a GPU-enabled ML cluster (e.g. 14.3 LTS ML with a GPU).")
    
if __name__ == "__main__":
    main()