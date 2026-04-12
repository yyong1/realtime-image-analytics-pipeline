#!/usr/bin/env python3
"""
Hadoop Streaming mapper – OpenCV metadata aggregation.

Input  (stdin) : one JSON metadata record per line (JSONL from S3).
Output (stdout): tab-separated   label \\t date \\t 1

Each recognised YOLO object in a record produces one output line.
Images with zero detections emit a special "__no_detection__" label so
the total image count remains traceable.

The date is taken from the `ingested_at` field written by s3_consumer.py.
If absent, today's UTC date is used as a fallback.
"""

import json
import sys
from datetime import datetime, timezone


def _date_from_record(record: dict) -> str:
    ts = record.get("ingested_at") or record.get("processed_at")
    if ts:
        try:
            return datetime.fromisoformat(ts).strftime("%Y-%m-%d")
        except (ValueError, TypeError):
            pass
    return datetime.now(tz=timezone.utc).strftime("%Y-%m-%d")


def main() -> None:
    for raw_line in sys.stdin:
        line = raw_line.strip()
        if not line:
            continue

        try:
            record = json.loads(line)
        except json.JSONDecodeError:
            sys.stderr.write(f"[mapper] Skipping malformed JSON: {line[:120]}\n")
            continue

        date = _date_from_record(record)
        objects: list[dict] = record.get("recognized_objects", [])

        if not objects:
            print(f"__no_detection__\t{date}\t1")
            continue

        seen_labels: set[str] = set()
        for obj in objects:
            raw_label = obj.get("label", "unknown")
            label = raw_label.strip().lower().replace(" ", "_")

            # Emit once per unique label per image (avoid inflating counts
            # when the same category appears multiple times in one frame).
            if label not in seen_labels:
                print(f"{label}\t{date}\t1")
                seen_labels.add(label)

            # Also emit a weighted line with confidence so the reducer can
            # compute average detection confidence per category per day.
            confidence = obj.get("confidence", 0.0)
            print(f"{label}__confidence_sum\t{date}\t{confidence:.6f}")
            print(f"{label}__detection_count\t{date}\t1")


if __name__ == "__main__":
    main()
