#!/usr/bin/env python3
"""
Hadoop Streaming reducer – OpenCV metadata aggregation.

Input  (stdin) : sorted tab-separated lines produced by mapper.py
                 label \\t date \\t value
Output (stdout): aggregated TSV written to S3 via Hadoop:
                 label \\t date \\t total

Three metric types are handled:
  <label>                  – unique-image occurrence count per day
  <label>__confidence_sum  – sum of confidence scores  → used to derive avg
  <label>__detection_count – raw detection count (one per bounding box)

The output is plain TSV; load it into Athena / Elasticsearch downstream.
"""

import sys


def main() -> None:
    current_key: tuple[str, str] | None = None
    accumulator: float = 0.0

    for raw_line in sys.stdin:
        line = raw_line.strip()
        if not line:
            continue

        parts = line.split("\t")
        if len(parts) != 3:
            sys.stderr.write(f"[reducer] Unexpected format (expected 3 cols): {line[:120]}\n")
            continue

        label, date, value_str = parts
        key = (label, date)

        try:
            value = float(value_str)
        except ValueError:
            sys.stderr.write(f"[reducer] Non-numeric value '{value_str}' — skipping.\n")
            continue

        if key == current_key:
            accumulator += value
        else:
            if current_key is not None:
                _emit(current_key, accumulator)
            current_key = key
            accumulator = value

    if current_key is not None:
        _emit(current_key, accumulator)


def _emit(key: tuple[str, str], total: float) -> None:
    label, date = key
    # Keep integer counts as integers for readability.
    if total == int(total):
        print(f"{label}\t{date}\t{int(total)}")
    else:
        print(f"{label}\t{date}\t{total:.6f}")


if __name__ == "__main__":
    main()
