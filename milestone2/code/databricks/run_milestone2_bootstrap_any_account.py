from __future__ import annotations

import argparse
import base64
import json
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional


SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = SCRIPT_DIR.parent.parent
EVIDENCE_DIR = PROJECT_ROOT / "evidence"

DEFAULT_CONFIG = SCRIPT_DIR / "config" / "milestone2.bootstrap.config.json"
EXAMPLE_CONFIG = SCRIPT_DIR / "config" / "milestone2.bootstrap.config.example.json"


def run_cmd(args: list[str]) -> str:
    proc = subprocess.run(args, capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        raise RuntimeError(
            f"Command failed ({proc.returncode}): {' '.join(args)}\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        )
    return proc.stdout.strip()


def resolve_profile(profile: str) -> str:
    try:
        run_cmd(["databricks", "auth", "env", "--profile", profile, "-o", "json"])
        return profile
    except RuntimeError:
        profiles_text = run_cmd(["databricks", "auth", "profiles"])
        lines = [line.strip() for line in profiles_text.splitlines() if line.strip()]
        if len(lines) <= 1:
            raise

        for line in lines[1:]:
            parts = line.split()
            if len(parts) >= 3 and parts[-1].upper() == "YES":
                fallback_profile = parts[0]
                print(
                    f"Requested profile '{profile}' is not valid in this environment. "
                    f"Using first valid profile '{fallback_profile}' instead."
                )
                return fallback_profile

        raise RuntimeError(
            f"Requested profile '{profile}' is invalid and no valid fallback profiles were found."
        )


def get_auth(profile: str) -> tuple[str, str, str]:
    resolved_profile = resolve_profile(profile)
    env_payload = json.loads(
        run_cmd(["databricks", "auth", "env", "--profile", resolved_profile, "-o", "json"])
    )
    host = ((env_payload.get("env") or {}).get("DATABRICKS_HOST") or "").rstrip("/")
    if not host:
        raise RuntimeError("Unable to resolve DATABRICKS_HOST from databricks auth env")

    token_payload = json.loads(
        run_cmd(["databricks", "auth", "token", "--profile", resolved_profile, "-o", "json"])
    )
    token = token_payload.get("access_token", "")
    if not token:
        raise RuntimeError("Unable to resolve access_token from databricks auth token")

    return resolved_profile, host, token


class DatabricksApi:
    def __init__(self, host: str, token: str):
        self.host = host.rstrip("/")
        self.token = token

    def _request(self, method: str, path: str, query: Optional[Dict[str, Any]] = None, body: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        url = f"{self.host}{path}"
        if query:
            url = f"{url}?{urllib.parse.urlencode(query, doseq=True)}"

        data = None
        if body is not None:
            data = json.dumps(body).encode("utf-8")

        req = urllib.request.Request(
            url,
            method=method,
            data=data,
            headers={
                "Authorization": f"Bearer {self.token}",
                "Content-Type": "application/json",
            },
        )

        try:
            with urllib.request.urlopen(req, timeout=180) as resp:
                payload_text = resp.read().decode("utf-8")
                return json.loads(payload_text) if payload_text else {}
        except urllib.error.HTTPError as exc:
            payload_text = exc.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"HTTP {exc.code} for {method} {url}: {payload_text}")

    def get(self, path: str, query: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        return self._request("GET", path, query=query)

    def post(self, path: str, body: Dict[str, Any]) -> Dict[str, Any]:
        return self._request("POST", path, body=body)


def load_config(path: Path) -> Dict[str, Any]:
    if not path.exists():
        raise FileNotFoundError(f"Config file not found: {path}")
    with path.open("r", encoding="utf-8") as f:
        return json.load(f)


def import_notebook(api: DatabricksApi, local_path: Path, workspace_path: str) -> None:
    payload = {
        "path": workspace_path,
        "format": "SOURCE",
        "language": "PYTHON",
        "overwrite": True,
        "content": base64.b64encode(local_path.read_bytes()).decode("utf-8"),
    }
    api.post("/api/2.0/workspace/import", payload)


def choose_cluster_spec(api: DatabricksApi) -> Dict[str, Any]:
    versions = (api.get("/api/2.0/clusters/spark-versions").get("versions") or [])
    node_types = (api.get("/api/2.0/clusters/list-node-types").get("node_types") or [])

    if not versions:
        raise RuntimeError("No spark versions returned by workspace")
    if not node_types:
        raise RuntimeError("No node types returned by workspace")

    lts_versions = [v for v in versions if v.get("long_term_support")]
    selected_version = (lts_versions[0] if lts_versions else versions[0]).get("key")

    active_node_types = [
        n for n in node_types if not n.get("is_deprecated", False) and n.get("node_type_id")
    ]
    selected_node = (active_node_types[0] if active_node_types else node_types[0]).get("node_type_id")

    if not selected_version or not selected_node:
        raise RuntimeError("Unable to auto-select cluster spec")

    return {
        "spark_version": selected_version,
        "node_type_id": selected_node,
        "num_workers": 1,
        "autotermination_minutes": 20,
    }


def submit_run(
    api: DatabricksApi,
    run_name: str,
    notebook_path: str,
    base_parameters: Dict[str, str],
    existing_cluster_id: str,
    new_cluster: Optional[Dict[str, Any]],
) -> int:
    payload: Dict[str, Any] = {
        "run_name": run_name,
        "notebook_task": {
            "notebook_path": notebook_path,
            "base_parameters": base_parameters,
        },
    }

    if existing_cluster_id:
        payload["existing_cluster_id"] = existing_cluster_id
    elif new_cluster:
        payload["new_cluster"] = new_cluster
    else:
        raise RuntimeError("Either existing_cluster_id or new_cluster must be provided")

    response = api.post("/api/2.1/jobs/runs/submit", payload)
    run_id = response.get("run_id")
    if not run_id:
        raise RuntimeError(f"Missing run_id in submit response: {response}")
    return int(run_id)


def wait_for_run(api: DatabricksApi, run_id: int, poll_seconds: int, max_wait_minutes: int) -> Dict[str, Any]:
    deadline = time.time() + max_wait_minutes * 60

    while time.time() < deadline:
        run_payload = api.get("/api/2.1/jobs/runs/get", query={"run_id": run_id})
        state = run_payload.get("state") or {}
        life_cycle = (state.get("life_cycle_state") or "").upper()
        result_state = (state.get("result_state") or "").upper()

        print(f"run_id={run_id} life_cycle={life_cycle} result_state={result_state or 'N/A'}")

        if life_cycle in {"TERMINATED", "SKIPPED", "INTERNAL_ERROR"}:
            if result_state != "SUCCESS":
                raise RuntimeError(f"Run {run_id} failed with state: {state}")
            return run_payload

        time.sleep(max(poll_seconds, 5))

    raise TimeoutError(f"Timed out waiting for run {run_id}")


def get_run_output(api: DatabricksApi, run_id: int) -> Dict[str, Any]:
    return api.get("/api/2.1/jobs/runs/get-output", query={"run_id": run_id})


def parse_notebook_result(output_payload: Dict[str, Any]) -> Dict[str, Any]:
    result_text = ((output_payload.get("notebook_output") or {}).get("result")) or ""
    if not result_text:
        return {"parse_status": "empty", "raw": ""}
    try:
        parsed = json.loads(result_text)
        parsed["parse_status"] = "json"
        return parsed
    except Exception as exc:
        return {
            "parse_status": "raw",
            "raw": result_text,
            "parse_error": str(exc),
        }


def main() -> None:
    parser = argparse.ArgumentParser(description="Bootstrap ML2 dataset + pipeline for any Databricks account")
    parser.add_argument(
        "--config",
        default=str(DEFAULT_CONFIG),
        help="Path to bootstrap config JSON",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate configuration and print actions without submitting runs",
    )
    args = parser.parse_args()

    config_path = Path(args.config).resolve()
    config = load_config(config_path)

    profile = config.get("profile", "DEFAULT")
    workspace_root = config.get("workspace_root", "/Shared/bigdata/m2_bootstrap")
    catalog = config.get("catalog", "workspace")
    schema = config.get("schema", "hw2_etl_pipeline")
    volume = config.get("volume", "amazon_reviews")
    category = config.get("category", "Electronics")
    overwrite_download = str(config.get("overwrite_download", "false")).lower()
    existing_cluster_id = config.get("existing_cluster_id", "")
    new_cluster = config.get("new_cluster")
    poll_seconds = int(config.get("poll_interval_seconds", 20))
    max_wait_minutes = int(config.get("max_wait_minutes", 180))

    if overwrite_download not in {"true", "false"}:
        raise ValueError("overwrite_download must be 'true' or 'false'")

    resolved_profile, host, token = get_auth(profile)
    api = DatabricksApi(host, token)

    acquire_local = SCRIPT_DIR / "acquire_electronics_data_notebook.py"
    pipeline_local = SCRIPT_DIR / "medallion_pipeline_notebook.py"
    if not acquire_local.exists() or not pipeline_local.exists():
        raise FileNotFoundError("Required notebook sources are missing in code/databricks")

    acquire_workspace_path = f"{workspace_root.rstrip('/')}/acquire_electronics_data_notebook"
    pipeline_workspace_path = f"{workspace_root.rstrip('/')}/medallion_pipeline_notebook"

    if not existing_cluster_id and not new_cluster:
        new_cluster = choose_cluster_spec(api)

    print(f"profile={resolved_profile}")
    print(f"workspace_root={workspace_root}")
    print(f"catalog.schema={catalog}.{schema} volume={volume} category={category}")
    if existing_cluster_id:
        print(f"using existing_cluster_id={existing_cluster_id}")
    else:
        print(f"using new_cluster spec={json.dumps(new_cluster, indent=2)}")

    api.post("/api/2.0/workspace/mkdirs", {"path": workspace_root})
    import_notebook(api, acquire_local, acquire_workspace_path)
    import_notebook(api, pipeline_local, pipeline_workspace_path)

    if args.dry_run:
        print("Dry run complete. No Databricks jobs were submitted.")
        return

    acquire_params = {
        "catalog": catalog,
        "schema": schema,
        "volume": volume,
        "category": category,
        "overwrite_download": overwrite_download,
    }
    pipeline_params = {
        "catalog": catalog,
        "schema": schema,
        "volume": volume,
        "category": category,
    }

    acquire_run_id = submit_run(
        api=api,
        run_name="milestone2-bootstrap-acquire-data",
        notebook_path=acquire_workspace_path,
        base_parameters=acquire_params,
        existing_cluster_id=existing_cluster_id,
        new_cluster=new_cluster,
    )
    wait_for_run(api, acquire_run_id, poll_seconds, max_wait_minutes)
    acquire_output = get_run_output(api, acquire_run_id)

    pipeline_run_id = submit_run(
        api=api,
        run_name="milestone2-bootstrap-medallion-pipeline",
        notebook_path=pipeline_workspace_path,
        base_parameters=pipeline_params,
        existing_cluster_id=existing_cluster_id,
        new_cluster=new_cluster,
    )
    wait_for_run(api, pipeline_run_id, poll_seconds, max_wait_minutes)
    pipeline_output = get_run_output(api, pipeline_run_id)

    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    evidence_path = EVIDENCE_DIR / "m2_bootstrap_reproducibility.json"
    payload = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "profile": resolved_profile,
        "requested_profile": profile,
        "workspace_host": host,
        "workspace_root": workspace_root,
        "catalog": catalog,
        "schema": schema,
        "volume": volume,
        "category": category,
        "existing_cluster_id": existing_cluster_id,
        "new_cluster": new_cluster,
        "acquire": {
            "run_id": acquire_run_id,
            "workspace_notebook_path": acquire_workspace_path,
            "output": parse_notebook_result(acquire_output),
        },
        "pipeline": {
            "run_id": pipeline_run_id,
            "workspace_notebook_path": pipeline_workspace_path,
            "output": parse_notebook_result(pipeline_output),
        },
    }
    with evidence_path.open("w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)

    print(f"Bootstrap completed successfully. Evidence written to: {evidence_path}")
    print(f"acquire_run_id={acquire_run_id}")
    print(f"pipeline_run_id={pipeline_run_id}")


if __name__ == "__main__":
    main()
