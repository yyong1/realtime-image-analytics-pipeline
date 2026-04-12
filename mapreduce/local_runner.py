"""
Local MapReduce runner — replaces AWS EMR for fully offline use.

Reads every JSONL batch file produced by kafka/opencv_consumer.py from
METADATA_DIR, pipes the lines through mapper.py → Unix sort → reducer.py,
and writes the aggregated TSV to data/output/<timestamp>/.

This is equivalent to what EMR does with Hadoop Streaming, so the same
mapper.py and reducer.py are used without any changes.

Usage
-----
    # Use defaults from config (METADATA_DIR → data/output/)
    python mapreduce/local_runner.py

    # Custom paths
    python mapreduce/local_runner.py --input data/metadata --output data/output/run1
"""

import argparse
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_ROOT / ".env")

METADATA_DIR = os.getenv("METADATA_DIR", "data/metadata")

SCRIPTS_DIR = Path(__file__).resolve().parent
MAPPER = SCRIPTS_DIR / "mapper.py"
REDUCER = SCRIPTS_DIR / "reducer.py"


def find_jsonl_files(input_dir: Path) -> list[Path]:
    files = sorted(input_dir.rglob("*.jsonl"))
    if not files:
        raise FileNotFoundError(
            f"No .jsonl files found under '{input_dir.resolve()}'.\n"
            "Run kafka/opencv_consumer.py first to generate metadata."
        )
    return files


def run_mapreduce(input_dir: Path, output_dir: Path) -> Path:
    output_dir.mkdir(parents=True, exist_ok=True)
    output_file = output_dir / "part-00000.tsv"

    jsonl_files = find_jsonl_files(input_dir)
    total_lines = sum(p.stat().st_size for p in jsonl_files)
    print(f"[Local MR] Input : {len(jsonl_files)} file(s), {total_lines / 1024:.1f} KB")
    print(f"[Local MR] Output: {output_file}")

    # Pipeline: cat *.jsonl | python mapper.py | sort | python reducer.py
    #
    # We use subprocess pipes to mirror exactly what Hadoop Streaming does,
    # so any bug in mapper/reducer stdin-stdout handling surfaces here too.

    # Step 1: mapper
    cat_proc = subprocess.Popen(
        [sys.executable, str(MAPPER)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=sys.stderr,
    )

    # Feed all JSONL lines to mapper stdin
    def _feed():
        for path in jsonl_files:
            for line in path.read_bytes().splitlines(keepends=True):
                cat_proc.stdin.write(line)
        cat_proc.stdin.close()

    import threading
    feeder = threading.Thread(target=_feed, daemon=True)
    feeder.start()

    # Step 2: sort mapper output (sort emulates Hadoop shuffle/sort)
    sort_proc = subprocess.Popen(
        ["sort"],
        stdin=cat_proc.stdout,
        stdout=subprocess.PIPE,
        stderr=sys.stderr,
    )
    cat_proc.stdout.close()  # allow cat_proc to receive SIGPIPE if sort exits

    # Step 3: reducer
    reduce_proc = subprocess.Popen(
        [sys.executable, str(REDUCER)],
        stdin=sort_proc.stdout,
        stdout=subprocess.PIPE,
        stderr=sys.stderr,
    )
    sort_proc.stdout.close()

    output_bytes, _ = reduce_proc.communicate()
    feeder.join()

    for proc in (cat_proc, sort_proc, reduce_proc):
        proc.wait()

    if reduce_proc.returncode != 0:
        raise RuntimeError(f"Reducer exited with code {reduce_proc.returncode}")

    output_file.write_bytes(output_bytes)

    line_count = output_bytes.count(b"\n")
    print(f"[Local MR] Done. {line_count} output rows written to {output_file}")
    return output_file


def print_summary(output_file: Path, top_n: int = 20) -> None:
    """Print the top N categories by occurrence count from the TSV output."""
    rows: list[tuple[str, str, float]] = []
    for line in output_file.read_text().splitlines():
        parts = line.split("\t")
        if len(parts) != 3:
            continue
        label, date, value = parts
        # Only show the plain occurrence count rows (skip confidence/detection_count rows)
        if "__" not in label:
            try:
                rows.append((label, date, float(value)))
            except ValueError:
                pass

    # Sort by count descending
    rows.sort(key=lambda r: r[2], reverse=True)

    print(f"\n{'─' * 46}")
    print(f"  {'Category':<20} {'Date':<12} {'Count':>8}")
    print(f"{'─' * 46}")
    for label, date, count in rows[:top_n]:
        print(f"  {label:<20} {date:<12} {int(count):>8}")
    print(f"{'─' * 46}\n")


def main() -> None:
    ts = datetime.now(tz=timezone.utc).strftime("%Y%m%d-%H%M%S")
    parser = argparse.ArgumentParser(
        description="Run MapReduce locally (no AWS required)",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--input", default=METADATA_DIR, help="JSONL metadata directory")
    parser.add_argument("--output", default=f"data/output/{ts}", help="Output directory")
    parser.add_argument("--top", type=int, default=20, help="Rows to print in summary")
    args = parser.parse_args()

    output_file = run_mapreduce(Path(args.input), Path(args.output))
    print_summary(output_file, top_n=args.top)


if __name__ == "__main__":
    main()
