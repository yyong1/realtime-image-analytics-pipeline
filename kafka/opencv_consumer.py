"""
OpenCV Kafka consumer — the core real-time processing worker.

For every image path received from Kafka it:
  1. Runs YOLOv4-tiny detection via the existing opencv/main.py pipeline.
  2. Indexes the resulting metadata into Elasticsearch (near real-time).
  3. Buffers metadata records and flushes them as date-partitioned JSONL files
     for local MapReduce batch processing.
"""

import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv
from kafka import KafkaConsumer

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

load_dotenv(PROJECT_ROOT / ".env")

KAFKA_BROKER  = os.getenv("KAFKA_BROKER",  "localhost:9092")
KAFKA_TOPIC   = os.getenv("KAFKA_TOPIC",   "image-paths")
METADATA_DIR  = os.getenv("METADATA_DIR",  "data/metadata")

from elasticsearch_loader.indexer import index_metadata
from opencv.main import extract_metadata

BATCH_SIZE = int(os.getenv("S3_BATCH_SIZE", "50"))
FLUSH_INTERVAL_SECONDS = int(os.getenv("S3_FLUSH_INTERVAL", "120"))

def _date_prefix(dt: datetime) -> str:
    return f"year={dt.year}/month={dt.month:02d}/day={dt.day:02d}"

def _flush_to_local(lines: list[str], batch_id: int) -> None:
    now = datetime.now(tz=timezone.utc)
    out_dir = Path(METADATA_DIR) / _date_prefix(now)
    out_dir.mkdir(parents=True, exist_ok=True)
    out_file = out_dir / f"batch_{batch_id:06d}.jsonl"
    out_file.write_text("\n".join(lines), encoding="utf-8")
    print(f"[Consumer] Local flush: {len(lines)} records → {out_file}")


# ── Main loop ────────────────────────────────────────────────────────────────

def run() -> None:
    flush = _flush_to_local
    print(f"[Consumer] Storage: local  ({Path(METADATA_DIR).resolve()})")

    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        auto_offset_reset="earliest",  # topic is always fresh (reset before run), read from offset 0
        enable_auto_commit=False,      # commit manually after each flush
        group_id=f"{KAFKA_TOPIC}-opencv-processor",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )

    print(f"[Consumer] Listening on topic '{KAFKA_TOPIC}'...")

    buffer: list[str] = []
    batch_id = 0
    last_flush = datetime.now(tz=timezone.utc)
    processed = 0

    for message in consumer:
        msg: dict = message.value

        # sentinel — producer signals all images have been sent
        if msg.get("sentinel"):
            total = msg.get("total", "?")
            print(f"[Consumer] Sentinel received (producer sent {total} images). Finishing up…")
            if buffer:
                flush(buffer, batch_id)
                consumer.commit()
                buffer.clear()
            print(f"[Consumer] Done. Processed {processed} images.")
            break

        image_path: str = msg.get("image_path", "")
        image_name = Path(image_path).name

        if not Path(image_path).exists():
            print(f"[Consumer] SKIP  {image_name} — file not found")
            continue

        try:
            metadata = extract_metadata(image_path)
        except Exception as exc:
            print(f"[Consumer] ERR   {image_name} — YOLO failed: {exc}")
            continue

        metadata["image_id"] = msg.get("image_id", Path(image_path).stem)
        metadata["ingested_at"] = datetime.now(tz=timezone.utc).isoformat()
        metadata["kafka_offset"] = message.offset
        metadata["kafka_partition"] = message.partition

        objects = metadata.get("recognized_objects", [])
        obj_count = len(objects)
        if objects:
            top = sorted(objects, key=lambda o: o.get("confidence", 0), reverse=True)[:4]
            labels_str = ", ".join(
                f"{o['label']}({o.get('confidence', 0):.2f})" for o in top
            )
            if obj_count > 4:
                labels_str += f" +{obj_count - 4} more"
        else:
            labels_str = "no detections"

        processed += 1

        # 1 — Elasticsearch (real-time)
        es_status = "ES:OK"
        try:
            index_metadata(metadata)
        except Exception as exc:
            body = getattr(exc, "body", None) or {}
            reason = (
                body.get("error", {}).get("reason", str(exc))
                if isinstance(body, dict) else str(exc)
            )
            es_status = f"ES:ERR {reason}"

        print(
            f"[Consumer] #{processed:>5}  {image_name:<40}  "
            f"{obj_count:>2} obj  [{labels_str}]  {es_status}"
        )

        # 2 — JSONL buffer (batch / MapReduce input)
        buffer.append(json.dumps(metadata, ensure_ascii=False))

        # Flush when size or time threshold is reached.
        now = datetime.now(tz=timezone.utc)
        elapsed = (now - last_flush).total_seconds()
        if len(buffer) >= BATCH_SIZE or elapsed >= FLUSH_INTERVAL_SECONDS:
            flush(buffer, batch_id)
            consumer.commit()          # persist offsets so restart doesn't replay
            buffer.clear()
            batch_id += 1
            last_flush = now


if __name__ == "__main__":
    run()
