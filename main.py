#!/usr/bin/env python3
"""
main.py — Single entry point for the Real-Time Image Analytics Pipeline.

What it does (in order):
  1. Checks the environment  (Python version, Docker, .env file)
  2. Starts Docker services  (Kafka, Elasticsearch, Kibana)
  3. Downloads YOLOv4-tiny model weights if not present
  4. Checks that data/images/ is not empty (add your images there)
  5. Starts the Kafka image producer
  6. Starts the OpenCV consumer  (YOLO → Elasticsearch + local JSONL)
  7. Runs a MapReduce aggregation every 10 min in the background
  8. Prints the Kibana URL and live status

Usage:
    python main.py                    # continuous run (Ctrl+C to stop)
    python main.py --once             # process all images once, then exit
    python main.py --once --drain-time 90   # give consumer 90 s to drain
    python main.py --mapreduce-only   # just run MapReduce on existing metadata
    python main.py --stop             # stop Docker services and exit
"""

import argparse
import signal
import subprocess
import sys
import threading
import time
import urllib.request
from datetime import datetime
from pathlib import Path

# ── Project root ──────────────────────────────────────────────────────────────
ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

# ── ANSI colours ──────────────────────────────────────────────────────────────
GREEN  = "\033[32m"
YELLOW = "\033[33m"
RED    = "\033[31m"
CYAN   = "\033[36m"
BOLD   = "\033[1m"
RESET  = "\033[0m"

def ok(msg):   print(f"{GREEN}  ✓  {msg}{RESET}")
def warn(msg): print(f"{YELLOW}  ⚠  {msg}{RESET}")
def err(msg):  print(f"{RED}  ✗  {msg}{RESET}")
def info(msg): print(f"{CYAN}  →  {msg}{RESET}")
def step(msg): print(f"\n{BOLD}{msg}{RESET}")

# ── Constants ─────────────────────────────────────────────────────────────────
DOCKER_COMPOSE_CMD = ["docker", "compose"]

YOLO_CFG_URL   = "https://raw.githubusercontent.com/AlexeyAB/darknet/master/cfg/yolov4-tiny.cfg"
YOLO_WEIGHTS_URL = "https://github.com/AlexeyAB/darknet/releases/download/darknet_yolo_v4_pre/yolov4-tiny.weights"

IMAGES_DIR    = ROOT / "data" / "images"
METADATA_DIR  = ROOT / "data" / "metadata"
YOLO_DIR      = ROOT / "opencv"
ES_URL        = "http://localhost:9200"
KIBANA_URL    = "http://localhost:5601"
KAFKA_BROKER  = "localhost:9092"
MR_INTERVAL   = 10 * 60   # seconds between MapReduce runs

# ── Background process registry (for clean shutdown) ─────────────────────────
_procs: list[subprocess.Popen] = []
_shutdown = threading.Event()


# ─────────────────────────────────────────────────────────────────────────────
# Step 0 – Environment checks
# ─────────────────────────────────────────────────────────────────────────────

def check_python() -> None:
    step("Step 0 — Environment checks")
    major, minor = sys.version_info[:2]
    if (major, minor) < (3, 12):
        err(f"Python 3.12+ required, found {major}.{minor}")
        err("Run: brew install python@3.12 && python3.12 -m venv venv && source venv/bin/activate")
        sys.exit(1)
    ok(f"Python {major}.{minor}")


def ensure_env() -> None:
    env_file = ROOT / ".env"
    if not env_file.exists():
        err(".env file not found.")
        info("Create it before running the pipeline:")
        info("  cp .env.example .env")
        info("  # then edit .env and fill in AWS credentials and S3/EMR settings")
        sys.exit(1)
    ok(".env present")



def install_dependencies() -> None:
    info("Installing / verifying dependencies from requirements.txt …")
    result = subprocess.run(
        [sys.executable, "-m", "pip", "install", "-r", str(ROOT / "requirements.txt"), "-q", "--break-system-packages"],
        cwd=ROOT,
    )
    if result.returncode != 0:
        err("pip install failed — check the output above and fix requirements.txt")
        sys.exit(1)
    ok("Dependencies installed")


def check_docker() -> None:
    result = subprocess.run(
        ["docker", "info"], capture_output=True, timeout=10
    )
    if result.returncode != 0:
        err("Docker is not running. Start Docker Desktop and try again.")
        sys.exit(1)
    ok("Docker is running")


# ─────────────────────────────────────────────────────────────────────────────
# Step 1 – Docker services
# ─────────────────────────────────────────────────────────────────────────────

def reset_kafka_volume() -> None:
    """Remove Kafka container and its data volume so KRaft starts with a clean cluster ID."""
    subprocess.run(DOCKER_COMPOSE_CMD + ["rm", "-f", "kafka"], cwd=ROOT, capture_output=True)
    # Volume name follows Docker Compose convention: <project>_kafka_data
    project = ROOT.name.lower().replace(" ", "-").replace("_", "-")
    vol = f"{project}_kafka_data"
    subprocess.run(["docker", "volume", "rm", vol], capture_output=True)
    ok("Kafka volume reset (fresh cluster ID)")


def start_docker(keep_kafka_volume: bool = False) -> None:
    step("Step 1 — Starting Docker services (Kafka · Elasticsearch · Kibana)")
    if not keep_kafka_volume:
        reset_kafka_volume()
    info("Pulling images if needed — may take several minutes on first run…")
    # No capture_output so docker pull progress is visible to the user
    result = subprocess.run(
        DOCKER_COMPOSE_CMD + ["up", "-d"],
        cwd=ROOT,
    )
    if result.returncode != 0:
        err("docker compose up failed — check the output above")
        sys.exit(1)
    ok("Docker services started")


def stop_docker() -> None:
    step("Stopping Docker services")
    subprocess.run(DOCKER_COMPOSE_CMD + ["down"], cwd=ROOT)
    ok("Services stopped")


def _wait_http(url: str, label: str, timeout: int = 120) -> None:
    """Poll url until it returns 2xx or timeout."""
    import urllib.error
    deadline = time.time() + timeout
    attempt = 0
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=3) as r:
                if r.status < 300:
                    ok(f"{label} is ready")
                    return
        except Exception:
            pass
        attempt += 1
        if attempt % 5 == 0:
            info(f"Waiting for {label}… ({attempt * 3}s)")
        time.sleep(3)
    err(f"{label} did not become ready within {timeout}s")
    sys.exit(1)


def _wait_kafka(timeout: int = 120) -> None:
    """Wait until Kafka accepts a real producer connection (not just TCP)."""
    from kafka import KafkaProducer
    from kafka.errors import NoBrokersAvailable
    deadline = time.time() + timeout
    attempt = 0
    while time.time() < deadline:
        try:
            p = KafkaProducer(bootstrap_servers=KAFKA_BROKER, request_timeout_ms=3000)
            p.close()
            ok("Kafka is ready")
            return
        except (NoBrokersAvailable, Exception):
            pass
        attempt += 1
        if attempt % 5 == 0:
            info(f"Waiting for Kafka… ({attempt * 3}s)")
        time.sleep(3)
    err(f"Kafka did not become ready within {timeout}s")
    sys.exit(1)


def wait_for_services() -> None:
    step("Step 2 — Waiting for services to be healthy")
    _wait_kafka()
    # wait_for_status=yellow ensures ES is writable, not just reachable
    _wait_http(f"{ES_URL}/_cluster/health?wait_for_status=yellow&timeout=10s", "Elasticsearch")


# ─────────────────────────────────────────────────────────────────────────────
# Step 2 – YOLO model
# ─────────────────────────────────────────────────────────────────────────────

def _download_file(url: str, dest: Path, label: str) -> None:
    """Download url → dest with a simple progress bar."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(".tmp")

    def _reporthook(block_num, block_size, total_size):
        downloaded = block_num * block_size
        if total_size > 0:
            pct = min(downloaded / total_size * 100, 100)
            mb  = downloaded / 1_048_576
            total_mb = total_size / 1_048_576
            print(f"\r  {label}: {mb:.1f}/{total_mb:.1f} MB  ({pct:.0f}%)", end="", flush=True)

    urllib.request.urlretrieve(url, tmp, reporthook=_reporthook)
    print()
    tmp.rename(dest)


def download_yolo_model() -> None:
    step("Step 3 — YOLOv4-tiny model")
    cfg     = YOLO_DIR / "yolov4-tiny.cfg"
    weights = YOLO_DIR / "yolov4-tiny.weights"

    if cfg.exists():
        ok("yolov4-tiny.cfg already present")
    else:
        info("Downloading yolov4-tiny.cfg …")
        _download_file(YOLO_CFG_URL, cfg, "yolov4-tiny.cfg")
        ok("yolov4-tiny.cfg downloaded")

    if weights.exists():
        ok("yolov4-tiny.weights already present")
    else:
        info("Downloading yolov4-tiny.weights …")
        _download_file(YOLO_WEIGHTS_URL, weights, "yolov4-tiny.weights")
        ok("yolov4-tiny.weights downloaded")


# ─────────────────────────────────────────────────────────────────────────────
# Step 3 – Image directory check
# ─────────────────────────────────────────────────────────────────────────────

def _count_images(directory: Path) -> int:
    exts = {".jpg", ".jpeg", ".png", ".bmp"}
    return sum(1 for p in directory.rglob("*") if p.suffix.lower() in exts)


def check_images() -> None:
    step("Step 4 — Checking image directory")
    count = _count_images(IMAGES_DIR)
    if count == 0:
        err(f"No images found in {IMAGES_DIR}")
        err("Add .jpg / .jpeg / .png / .bmp files to that folder and rerun.")
        sys.exit(1)
    ok(f"{count:,} images found in {IMAGES_DIR}")


# ─────────────────────────────────────────────────────────────────────────────
# Step 4 – Pipeline processes
# ─────────────────────────────────────────────────────────────────────────────

def _spawn(script: Path, label: str, extra_args: list[str] | None = None) -> subprocess.Popen:
    # Creates subprocesses for our jobs
    # -u = unbuffered stdout/stderr so output appears immediately in the pipe
    cmd = [sys.executable, "-u", str(script)] + (extra_args or [])
    proc = subprocess.Popen(
        cmd,
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )
    # Registers process globally
    _procs.append(proc)
    # Adds all labels to each line we have processed
    def _tail():
        for line in proc.stdout:
            print(f"  [{label}] {line}", end="")

    threading.Thread(target=_tail, daemon=True).start()
    return proc


def check_aws() -> None:
    step("Step 4b — AWS pre-flight checks (--emr mode)")
    import os
    from dotenv import load_dotenv
    load_dotenv(ROOT / ".env")

    try:
        import boto3
        from botocore.exceptions import ClientError, NoCredentialsError
    except ImportError:
        err("boto3 not installed — run: pip install boto3")
        sys.exit(1)

    s3_bucket      = os.getenv("S3_BUCKET", "")
    emr_cluster_id = os.getenv("EMR_CLUSTER_ID", "")
    aws_region     = os.getenv("AWS_REGION", "us-east-1")
    endpoint_url   = os.getenv("AWS_ENDPOINT_URL")

    # ── S3 bucket reachable ───────────────────────────────────────────────────
    if not s3_bucket:
        err("S3_BUCKET not set in .env")
        sys.exit(1)
    try:
        s3 = boto3.client("s3", region_name=aws_region, endpoint_url=endpoint_url)
        s3.head_bucket(Bucket=s3_bucket)
        ok(f"S3 bucket reachable: s3://{s3_bucket}")
    except NoCredentialsError:
        err("AWS credentials not found — check AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY in .env")
        sys.exit(1)
    except ClientError as exc:
        code = exc.response["Error"]["Code"]
        err(f"S3 bucket check failed ({code}): s3://{s3_bucket}")
        err("Check S3_BUCKET name and AWS credentials in .env")
        sys.exit(1)

    # ── EMR cluster in WAITING state ─────────────────────────────────────────
    if not emr_cluster_id:
        err("EMR_CLUSTER_ID not set in .env")
        sys.exit(1)
    try:
        emr   = boto3.client("emr", region_name=aws_region, endpoint_url=endpoint_url)
        resp  = emr.describe_cluster(ClusterId=emr_cluster_id)
        state = resp["Cluster"]["Status"]["State"]
    except ClientError as exc:
        err(f"Cannot reach EMR cluster {emr_cluster_id}: {exc}")
        err("Check EMR_CLUSTER_ID in .env and that the cluster exists in AWS Console")
        sys.exit(1)

    if state != "WAITING":
        err(f"EMR cluster {emr_cluster_id} is in state '{state}' — need WAITING")
        if state in ("TERMINATED", "TERMINATED_WITH_ERRORS"):
            err("Cluster is terminated. Start a new one in AWS Console → EMR → Create cluster")
        elif state == "BOOTSTRAPPING":
            warn("Cluster is still starting up. Wait a few minutes and retry.")
        elif state == "RUNNING":
            warn("Cluster has a step running. Wait for it to finish.")
        sys.exit(1)

    ok(f"EMR cluster {emr_cluster_id} is WAITING (ready)")


def reset_kafka_topic() -> None:
    """Delete Kafka topic so each run starts from a clean slate (no old messages)."""
    from dotenv import load_dotenv
    import os
    load_dotenv(ROOT / ".env")
    topic = os.getenv("KAFKA_TOPIC", "image-paths")

    # Delete existing topic (ignore error if it doesn't exist)
    subprocess.run(
        DOCKER_COMPOSE_CMD[:1] + ["exec", "kafka", "kafka-topics",
         "--bootstrap-server", "localhost:9092",
         "--delete", "--topic", topic],
        capture_output=True
    )
    time.sleep(2)  # allow broker to complete deletion
    ok(f"Kafka topic '{topic}' cleared (will be auto-created by producer)")


def start_pipeline(use_emr: bool = False) -> tuple[subprocess.Popen, subprocess.Popen]:
    step("Step 5 — Starting producer and consumer")
    METADATA_DIR.mkdir(parents=True, exist_ok=True)

    info("Starting image producer (sends image paths to Kafka)…")
    producer = _spawn(ROOT / "kafka" / "image_producer.py", "Producer",
                      ["--dir", str(IMAGES_DIR)])
    ok(f"Producer PID {producer.pid}")

    # Give producer a moment to connect before consumer starts.
    time.sleep(2)

    consumer_script = "s3_consumer.py" if use_emr else "opencv_consumer.py"
    info(f"Starting consumer ({consumer_script}) …")
    # SCALE: single consumer (default)
    consumer = _spawn(ROOT / "kafka" / consumer_script, "Consumer")
    ok(f"Consumer PID {consumer.pid}")
    # SCALE: 3 parallel consumers — uncomment block below and comment 2 lines above
    # consumers = [_spawn(ROOT / "kafka" / consumer_script, f"Consumer-{i+1}") for i in range(3)]
    # consumer = consumers[0]  # returned so --once mode can track when to stop draining
    # for c in consumers: ok(f"Consumer PID {c.pid}")

    return producer, consumer


# ─────────────────────────────────────────────────────────────────────────────
# Step 5 – Periodic MapReduce
# ─────────────────────────────────────────────────────────────────────────────

def _run_mapreduce(use_emr: bool = False) -> None:
    """Run MapReduce — local runner by default, EMR when --emr flag is set."""
    if use_emr:
        info("[MapReduce] Submitting EMR job…")
        result = subprocess.run(
            [sys.executable, str(ROOT / "mapreduce" / "emr_runner.py")],
            capture_output=True, text=True, cwd=ROOT,
        )
        print(result.stdout)
        if result.returncode != 0:
            warn(f"[MapReduce] EMR runner exited with code {result.returncode}")
            print(result.stderr)
        return

    # Local runner (default)
    if not any(METADATA_DIR.rglob("*.jsonl")):
        info("[MapReduce] No metadata files yet — skipping this run")
        return
    ts = datetime.now().strftime("%Y%m%d-%H%M%S")
    output_dir = ROOT / "data" / "output" / ts
    result = subprocess.run(
        [sys.executable, str(ROOT / "mapreduce" / "local_runner.py"),
         "--input", str(METADATA_DIR),
         "--output", str(output_dir)],
        capture_output=True, text=True, cwd=ROOT,
    )
    print(result.stdout)
    if result.returncode != 0:
        warn(f"[MapReduce] Exited with code {result.returncode}")
        print(result.stderr)


def start_mapreduce_scheduler(interval: int = MR_INTERVAL, use_emr: bool = False) -> None:
    step("Step 6 — MapReduce scheduler")
    mode = "EMR" if use_emr else "local"
    info(f"MapReduce ({mode}) will run every {interval // 60} min (first run after initial batch)")

    def _loop():
        # Wait for the consumer to accumulate some data before the first run.
        time.sleep(min(interval, 300))
        while not _shutdown.is_set():
            info("[MapReduce] Starting aggregation run…")
            _run_mapreduce(use_emr=use_emr)
            _shutdown.wait(timeout=interval)

    threading.Thread(target=_loop, daemon=True, name="mapreduce-scheduler").start()
    ok("MapReduce scheduler running in background")


# ─────────────────────────────────────────────────────────────────────────────
# Shutdown
# ─────────────────────────────────────────────────────────────────────────────

def _shutdown_handler(sig, frame) -> None:
    print(f"\n\n{BOLD}Shutting down…{RESET}")
    _shutdown.set()
    for proc in _procs:
        proc.terminate()
    for proc in _procs:
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
    info("Running final MapReduce on collected metadata…")
    _run_mapreduce()
    ok("Done. Check data/output/ for aggregated results.")
    sys.exit(0)


# ─────────────────────────────────────────────────────────────────────────────
# Status banner
# ─────────────────────────────────────────────────────────────────────────────

def print_status() -> None:
    count = _count_images(IMAGES_DIR)
    print(f"""
{BOLD}{'─' * 56}{RESET}
{BOLD}  Pipeline is running{RESET}

  Images on disk  : {count:,}
  Kafka topic     : {KAFKA_BROKER}  →  image-paths
  Elasticsearch   : {ES_URL}
  Kibana          : {KIBANA_URL}
  Metadata output : {METADATA_DIR}
  MapReduce runs  : every {MR_INTERVAL // 60} min  →  data/output/

{BOLD}  Kibana quick-start:{RESET}
  1. Open {KIBANA_URL}
  2. Stack Management → Index Patterns → Create "image-metadata"
  3. Dashboard → Lens → field: object_labels (Terms aggregation)

  Press Ctrl+C to stop the pipeline and run a final aggregation.
{BOLD}{'─' * 56}{RESET}
""")


# ─────────────────────────────────────────────────────────────────────────────
# Entry point
# ─────────────────────────────────────────────────────────────────────────────

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Real-Time Image Analytics Pipeline",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument("--mapreduce-only", action="store_true",
                   help="Just run MapReduce on existing metadata and exit")
    p.add_argument("--stop", action="store_true",
                   help="Stop Docker services and exit")
    p.add_argument("--mr-interval", type=int, default=MR_INTERVAL,
                   help="Seconds between MapReduce runs")
    p.add_argument("--once", action="store_true",
                   help="Process all images once then run MapReduce, stop Docker, and exit")
    p.add_argument("--emr", action="store_true",
                   help="Use AWS EMR for MapReduce instead of local runner")
    p.add_argument("--keep-docker", action="store_true",
                   help="Keep Docker services running after --once completes")
    p.add_argument("--drain-time", type=int, default=60,
                   help="Seconds to wait for consumer to drain after producer finishes (--once only)")
    p.add_argument("--keep-kafka-docker-volume", action="store_true",
                   help="Skip Kafka volume reset on startup (keeps existing topic data and cluster ID)")
    return p.parse_args()


def main() -> None:
    args = parse_args()

    signal.signal(signal.SIGINT,  _shutdown_handler)
    signal.signal(signal.SIGTERM, _shutdown_handler)

    print(f"\n{BOLD}Real-Time Image Analytics Pipeline{RESET}")
    print("  Kafka · OpenCV · Elasticsearch · MapReduce\n")

    # ── --stop ────────────────────────────────────────────────
    if args.stop:
        stop_docker()
        return

    # ── --mapreduce-only ──────────────────────────────────────
    if args.mapreduce_only:
        step("Running MapReduce on existing metadata")
        _run_mapreduce(use_emr=args.emr)
        return

    # ── Full startup ──────────────────────────────────────────
    check_python()
    ensure_env()
    install_dependencies()
    check_docker()

    start_docker(keep_kafka_volume=args.keep_kafka_docker_volume)
    wait_for_services()

    download_yolo_model()
    check_images()

    if args.emr:
        check_aws()

    reset_kafka_topic()
    producer, consumer = start_pipeline(use_emr=args.emr)

    # ── --once: run through all images, aggregate, then exit ─────────────────
    if args.once:
        step("Step 6 — One-shot mode: waiting for producer to finish…")
        producer.wait()
        ok(f"Producer done (PID {producer.pid})")

        info("Waiting for consumer to process all images (sentinel-driven)…")
        consumer.wait()   # consumer exits on its own when sentinel message arrives
        ok(f"Consumer done (PID {consumer.pid})")

        step("Step 7 — Final MapReduce aggregation")
        _run_mapreduce(use_emr=args.emr)

        if args.keep_docker:
            ok("Pipeline complete. Docker services still running.")
            info(f"  Kibana        : {KIBANA_URL}")
            info(f"  Elasticsearch : {ES_URL}")
            info(f"  Stop manually : python main.py --stop")
        else:
            stop_docker()
            ok("Pipeline complete. Results in data/output/ and Elasticsearch.")
        return

    # ── Continuous mode ───────────────────────────────────────────────────────
    start_mapreduce_scheduler(interval=args.mr_interval, use_emr=args.emr)

    print_status()

    # Keep the main thread alive — producer/consumer run as subprocesses.
    reported_dead: set[int] = set()
    while True:
        for proc in _procs:
            if proc.poll() is not None and proc.pid not in reported_dead:
                if proc.returncode == 0:
                    ok(f"Subprocess (PID {proc.pid}) finished successfully")
                else:
                    warn(f"Subprocess (PID {proc.pid}) exited with code {proc.returncode}")
                reported_dead.add(proc.pid)
        time.sleep(30)


if __name__ == "__main__":
    main()
