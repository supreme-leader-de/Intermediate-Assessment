import argparse
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import yaml


PROJECT_ROOT = Path(__file__).resolve().parent
CONFIG_PATH = PROJECT_ROOT / "config" / "pipeline_config.yaml"


def _spark_submit_exists(spark_home: str | None) -> bool:
    if not spark_home:
        return False
    spark_home_path = Path(spark_home)
    spark_submit_name = "spark-submit.cmd" if os.name == "nt" else "spark-submit"
    return (spark_home_path / "bin" / spark_submit_name).exists()


def _java_bin_exists(java_home: str | None) -> bool:
    if not java_home:
        return False
    java_home_path = Path(java_home)
    java_bin_name = "java.exe" if os.name == "nt" else "java"
    return (java_home_path / "bin" / java_bin_name).exists()


def prepare_runtime_environment() -> None:
    # Ensure UTF-8 output so Unicode characters (✓ etc.) don't crash on Windows
    os.environ.setdefault("PYTHONIOENCODING", "utf-8")

    spark_home = os.environ.get("SPARK_HOME")
    if spark_home and not _spark_submit_exists(spark_home):
        print(f"[pipeline] removing invalid SPARK_HOME: {spark_home}")
        os.environ.pop("SPARK_HOME", None)

    java_home = os.environ.get("JAVA_HOME")
    if java_home and not _java_bin_exists(java_home):
        print(f"[pipeline] removing invalid JAVA_HOME: {java_home}")
        os.environ.pop("JAVA_HOME", None)

    # If JAVA_HOME is missing, infer it from the active java command.
    if not os.environ.get("JAVA_HOME"):
        try:
            result = subprocess.run(
                ["java", "-XshowSettings:properties", "-version"],
                capture_output=True,
                text=True,
                check=False,
            )
            settings_text = f"{result.stdout}\n{result.stderr}"
            match = re.search(r"java\.home\s*=\s*(.+)", settings_text)
            if match:
                inferred = match.group(1).strip()
                if _java_bin_exists(inferred):
                    os.environ["JAVA_HOME"] = inferred
                    print(f"[pipeline] inferred JAVA_HOME: {inferred}")
        except Exception:
            # Allow stage scripts to fail with their native error if java lookup fails.
            pass


def load_config() -> dict:
    with open(CONFIG_PATH, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def resolve_project_path(configured_path: str) -> Path:
    normalized = configured_path.replace("\\", "/")
    if normalized.startswith("project/"):
        normalized = normalized[len("project/") :]
    return PROJECT_ROOT / normalized


def reset_streaming_state(config: dict) -> None:
    stream_cfg = config.get("streaming", {})
    checkpoint_path = resolve_project_path(
        stream_cfg.get("checkpoint_location", "project/checkpoints/streaming_transactions")
    )
    output_path = resolve_project_path(
        stream_cfg.get("output_path", "project/data/gold/streaming_aggregates")
    )

    if checkpoint_path.exists():
        shutil.rmtree(checkpoint_path)
        print(f"[pipeline] removed streaming checkpoint: {checkpoint_path}")
    if output_path.exists():
        shutil.rmtree(output_path)
        print(f"[pipeline] removed streaming output: {output_path}")


def run_stage(script_rel_path: str, stage_name: str) -> None:
    script_path = PROJECT_ROOT / script_rel_path
    print(f"\n===== Running: {stage_name} =====")
    subprocess.run([sys.executable, str(script_path)], cwd=PROJECT_ROOT, check=True)
    print(f"===== Completed: {stage_name} =====")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the full data pipeline")
    parser.add_argument(
        "--skip-warehouse",
        action="store_true",
        help="Skip SQL warehouse load/query stage",
    )
    parser.add_argument(
        "--no-reset-streaming-state",
        action="store_true",
        help="Keep existing streaming checkpoint/output instead of resetting before stream run",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    config = load_config()

    prepare_runtime_environment()

    if not args.no_reset_streaming_state:
        reset_streaming_state(config)

    run_stage("ingestion/ingest.py", "Bronze Ingestion")
    run_stage("spark-jobs/transform.py", "Silver Transform")
    run_stage("spark-jobs/gold_layer.py", "Gold Layer")
    run_stage("fraud/detect.py", "Fraud Detection")
    run_stage("streaming/streaming_job.py", "Spark Streaming")
    if not args.skip_warehouse:
        run_stage("warehouse/warehouse.py", "SQL Warehouse")
    print("\nPipeline completed successfully.")
