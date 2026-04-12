"""
AWS EMR MapReduce runner.

Pre-flight checks:
  1. Required env vars are set (S3_BUCKET, EMR_CLUSTER_ID)
  2. mapper.py and reducer.py exist in s3://bucket/scripts/
  3. Input metadata JSONL files exist in s3://bucket/<S3_METADATA_PREFIX>/
  4. EMR cluster is in WAITING state (ready to accept steps)

Then:
  5. Submits Hadoop Streaming step
  6. Polls until step completes or fails
  7. Downloads output TSV from S3 → data/output/<timestamp>/
  8. Writes _SUCCESS_<timestamp> marker locally and to S3
  9. Prints top-20 summary table

Usage
-----
    python mapreduce/emr_runner.py

    # Skip preflight checks (if you know everything is ready)
    python mapreduce/emr_runner.py --skip-checks

    # Custom poll interval (seconds)
    python mapreduce/emr_runner.py --poll 30
"""

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import boto3
from botocore.exceptions import ClientError
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

load_dotenv(PROJECT_ROOT / ".env")

# ── Config ────────────────────────────────────────────────────────────────────

AWS_REGION         = os.getenv("AWS_REGION",          "us-east-1")
AWS_ENDPOINT_URL   = os.getenv("AWS_ENDPOINT_URL")     # None = real AWS
S3_BUCKET          = os.getenv("S3_BUCKET",           "")
S3_METADATA_PREFIX = os.getenv("S3_METADATA_PREFIX",  "metadata")
EMR_CLUSTER_ID     = os.getenv("EMR_CLUSTER_ID",      "")

SCRIPTS_PREFIX = "scripts"
OUTPUT_PREFIX  = "output"
LOCAL_OUTPUT   = PROJECT_ROOT / "data" / "output"

POLL_INTERVAL_DEFAULT = 20   # seconds between status checks


# ── boto3 clients ─────────────────────────────────────────────────────────────

def _s3():
    return boto3.client("s3", region_name=AWS_REGION, endpoint_url=AWS_ENDPOINT_URL)

def _emr():
    return boto3.client("emr", region_name=AWS_REGION, endpoint_url=AWS_ENDPOINT_URL)


# ── Pre-flight checks ─────────────────────────────────────────────────────────

def check_env() -> None:
    missing = [v for v in ("S3_BUCKET", "EMR_CLUSTER_ID") if not os.getenv(v)]
    if missing:
        print(f"[EMR] FAIL  Missing env vars: {', '.join(missing)}")
        print("      Set them in your .env file and retry.")
        sys.exit(1)
    print(f"[EMR] OK    Env vars present  (bucket={S3_BUCKET}, cluster={EMR_CLUSTER_ID})")


def check_scripts() -> None:
    s3 = _s3()
    for script in ("mapper.py", "reducer.py"):
        key = f"{SCRIPTS_PREFIX}/{script}"
        try:
            s3.head_object(Bucket=S3_BUCKET, Key=key)
            print(f"[EMR] OK    s3://{S3_BUCKET}/{key}")
        except ClientError:
            print(f"[EMR] FAIL  s3://{S3_BUCKET}/{key} not found")
            print(f"      Upload with: aws s3 cp mapreduce/{script} s3://{S3_BUCKET}/{key}")
            sys.exit(1)


def check_input() -> None:
    s3 = _s3()
    resp = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=S3_METADATA_PREFIX + "/", MaxKeys=1)
    count = resp.get("KeyCount", 0)
    if count == 0:
        print(f"[EMR] FAIL  No input files under s3://{S3_BUCKET}/{S3_METADATA_PREFIX}/")
        print("      Run kafka/s3_consumer.py first to populate input data.")
        sys.exit(1)
    # Count all objects for the report
    total = 0
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=S3_BUCKET, Prefix=S3_METADATA_PREFIX + "/"):
        total += page.get("KeyCount", 0)
    print(f"[EMR] OK    Input: {total} file(s) under s3://{S3_BUCKET}/{S3_METADATA_PREFIX}/")


def check_cluster() -> None:
    emr = _emr()
    try:
        resp = emr.describe_cluster(ClusterId=EMR_CLUSTER_ID)
        state = resp["Cluster"]["Status"]["State"]
    except ClientError as exc:
        print(f"[EMR] FAIL  Cannot describe cluster {EMR_CLUSTER_ID}: {exc}")
        sys.exit(1)

    if state != "WAITING":
        print(f"[EMR] FAIL  Cluster {EMR_CLUSTER_ID} is in state '{state}', need WAITING")
        print("      Wait for cluster to finish current work or start a fresh one.")
        sys.exit(1)
    print(f"[EMR] OK    Cluster {EMR_CLUSTER_ID} is WAITING (ready)")


# ── Job submission ─────────────────────────────────────────────────────────────

def submit_step(ts: str) -> str:
    emr   = _emr()
    s3_in  = f"s3://{S3_BUCKET}/{S3_METADATA_PREFIX}/"
    s3_out = f"s3://{S3_BUCKET}/{OUTPUT_PREFIX}/{ts}/"
    scripts = (
        f"s3://{S3_BUCKET}/{SCRIPTS_PREFIX}/mapper.py,"
        f"s3://{S3_BUCKET}/{SCRIPTS_PREFIX}/reducer.py"
    )

    step = {
        "Name": f"ObjectLabelCounting_{ts}",
        "ActionOnFailure": "CONTINUE",
        "HadoopJarStep": {
            "Jar": "command-runner.jar",
            "Args": [
                "hadoop-streaming",
                "-files",   scripts,
                "-mapper",  "python3 mapper.py",   # explicit interpreter — avoids shebang/permission issues on EMR nodes
                "-reducer", "python3 reducer.py",
                "-input",   s3_in,
                "-output",  s3_out,
            ],
        },
    }

    resp    = emr.add_job_flow_steps(JobFlowId=EMR_CLUSTER_ID, Steps=[step])
    step_id = resp["StepIds"][0]
    print(f"[EMR] Submitted step {step_id}")
    print(f"      Input  : {s3_in}")
    print(f"      Output : {s3_out}")
    return step_id


# ── Polling ───────────────────────────────────────────────────────────────────

def wait_for_step(step_id: str, poll: int) -> bool:
    emr = _emr()
    print(f"[EMR] Waiting for step {step_id}  (polling every {poll}s)...")
    attempt = 0
    while True:
        resp  = emr.describe_step(ClusterId=EMR_CLUSTER_ID, StepId=step_id)
        state = resp["Step"]["Status"]["State"]
        attempt += 1
        elapsed = attempt * poll
        print(f"[EMR] [{elapsed:>4}s]  Step state: {state}")

        if state == "COMPLETED":
            print(f"[EMR] Step completed successfully.")
            return True
        if state in ("FAILED", "CANCELLED", "INTERRUPTED"):
            status   = resp["Step"]["Status"]
            details  = status.get("FailureDetails", {})
            reason   = details.get("Reason", "unknown")
            message  = details.get("Message", "")
            log_file = details.get("LogFile", "")
            print(f"[EMR] Step {state}.")
            print(f"      Reason  : {reason}")
            if message:
                print(f"      Message : {message}")
            if log_file:
                print(f"      Log file: {log_file}")
            print(f"      Check S3: s3://{S3_BUCKET}/emr-logs/{EMR_CLUSTER_ID}/steps/{step_id}/")
            print(f"      Fetch stderr with:")
            print(f"      aws s3 cp s3://{S3_BUCKET}/emr-logs/{EMR_CLUSTER_ID}/steps/{step_id}/stderr.gz - | gunzip")
            return False

        time.sleep(poll)


# ── Download output ───────────────────────────────────────────────────────────

def download_output(ts: str) -> Path:
    s3        = _s3()
    s3_prefix = f"{OUTPUT_PREFIX}/{ts}/"
    local_dir = LOCAL_OUTPUT / ts
    local_dir.mkdir(parents=True, exist_ok=True)

    paginator = s3.get_paginator("list_objects_v2")
    downloaded = 0
    for page in paginator.paginate(Bucket=S3_BUCKET, Prefix=s3_prefix):
        for obj in page.get("Contents", []):
            key      = obj["Key"]
            filename = Path(key).name
            if not filename or filename.startswith("_"):
                continue                          # skip _SUCCESS, _logs etc.
            local_file = local_dir / filename
            s3.download_file(S3_BUCKET, key, str(local_file))
            print(f"[EMR] Downloaded s3://{S3_BUCKET}/{key} → {local_file}")
            downloaded += 1

    if downloaded == 0:
        print("[EMR] WARN  No output files downloaded — check S3 output prefix.")
    return local_dir


def write_success_marker(local_dir: Path, ts: str) -> None:
    # Local marker
    marker = local_dir / f"_SUCCESS_{ts}"
    marker.write_text(
        json.dumps({"completed_at": ts, "cluster": EMR_CLUSTER_ID, "bucket": S3_BUCKET}, indent=2),
        encoding="utf-8",
    )
    print(f"[EMR] Marker written: {marker}")

    # S3 marker
    s3  = _s3()
    key = f"{OUTPUT_PREFIX}/{ts}/_SUCCESS_{ts}"
    s3.put_object(
        Bucket=S3_BUCKET,
        Key=key,
        Body=marker.read_bytes(),
        ContentType="application/json",
    )
    print(f"[EMR] Marker written: s3://{S3_BUCKET}/{key}")


# ── Summary ───────────────────────────────────────────────────────────────────

def print_summary(local_dir: Path, top_n: int = 20) -> None:
    rows: list[tuple[str, str, float]] = []
    for tsv_file in sorted(local_dir.glob("part-*")):
        for line in tsv_file.read_text(encoding="utf-8").splitlines():
            parts = line.split("\t")
            if len(parts) != 3:
                continue
            label, date, value = parts
            if "__" in label:
                continue           # skip confidence_sum / detection_count rows
            try:
                rows.append((label, date, float(value)))
            except ValueError:
                pass

    if not rows:
        print("[EMR] No summary rows to display.")
        return

    rows.sort(key=lambda r: r[2], reverse=True)
    print(f"\n{'─' * 48}")
    print(f"  {'Category':<22} {'Date':<12} {'Count':>8}")
    print(f"{'─' * 48}")
    for label, date, count in rows[:top_n]:
        print(f"  {label:<22} {date:<12} {int(count):>8}")
    print(f"{'─' * 48}\n")
    print(f"  Results saved to: {local_dir}")
    print(f"  Load into Kibana: import part-*.tsv as index pattern 'emr-results'\n")


# ── Entry point ───────────────────────────────────────────────────────────────

def main() -> None:
    parser = argparse.ArgumentParser(description="Submit and monitor AWS EMR MapReduce job")
    parser.add_argument("--skip-checks", action="store_true", help="Skip pre-flight checks")
    parser.add_argument("--poll", type=int, default=POLL_INTERVAL_DEFAULT,
                        help="Seconds between step status polls")
    args = parser.parse_args()

    ts = datetime.now(tz=timezone.utc).strftime("%Y%m%d-%H%M%S")

    print("\n  AWS EMR MapReduce Runner")
    print(f"  Run ID: {ts}\n")

    if not args.skip_checks:
        print("── Pre-flight checks ─────────────────────────────")
        check_env()
        check_scripts()
        check_input()
        check_cluster()
        print()

    print("── Submitting step ───────────────────────────────")
    step_id = submit_step(ts)
    print()

    print("── Monitoring ────────────────────────────────────")
    success = wait_for_step(step_id, args.poll)
    print()

    if not success:
        print("[EMR] Job failed. Check logs and retry.")
        sys.exit(1)

    print("── Downloading output ────────────────────────────")
    local_dir = download_output(ts)
    write_success_marker(local_dir, ts)
    print()

    print("── Summary ───────────────────────────────────────")
    print_summary(local_dir)


if __name__ == "__main__":
    main()
