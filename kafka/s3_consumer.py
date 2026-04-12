"""
S3 Kafka consumer.

Reads image-path messages from Kafka, runs YOLOv4-tiny detection via
opencv/main.py, then writes metadata as date-partitioned JSONL to S3.
This replaces the local JSONL flush in opencv_consumer.py for the AWS path.

Usage
-----
    python kafka/s3_consumer.py
"""

import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import boto3
from dotenv import load_dotenv
from kafka import KafkaConsumer

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

load_dotenv(PROJECT_ROOT / ".env")

KAFKA_BROKER        = os.getenv("KAFKA_BROKER",        "localhost:9092")
KAFKA_TOPIC         = os.getenv("KAFKA_TOPIC",         "image-paths")
AWS_REGION          = os.getenv("AWS_REGION",          "us-east-1")
AWS_ENDPOINT_URL    = os.getenv("AWS_ENDPOINT_URL")     # None = real AWS, set for LocalStack
S3_BUCKET           = os.getenv("S3_BUCKET",           "")
S3_METADATA_PREFIX  = os.getenv("S3_METADATA_PREFIX",  "metadata")
BATCH_SIZE          = int(os.getenv("S3_BATCH_SIZE",    "50"))
FLUSH_INTERVAL      = int(os.getenv("S3_FLUSH_INTERVAL","120"))

from elasticsearch_loader.indexer import index_metadata
from opencv.main import extract_metadata


def _make_s3_client():
    return boto3.client(
        "s3",
        region_name=AWS_REGION,
        endpoint_url=AWS_ENDPOINT_URL,  # None → real AWS, url → LocalStack
    )


def _s3_key(dt: datetime, batch_id: int) -> str:
    ts = dt.strftime("%Y%m%d_%H%M%S")
    return f"{S3_METADATA_PREFIX}/batch_{ts}_{batch_id:04d}.jsonl"


def _flush_to_s3(s3_client, lines: list[str], batch_id: int) -> None:
    now = datetime.now(tz=timezone.utc)
    key = _s3_key(now, batch_id)
    body = "\n".join(lines).encode("utf-8")
    s3_client.put_object(
        Bucket=S3_BUCKET,
        Key=key,
        Body=body,
        ContentType="application/x-ndjson",
    )
    print(f"[S3 Consumer] Flushed {len(lines)} records → s3://{S3_BUCKET}/{key}")


def run() -> None:
    if not S3_BUCKET:
        raise RuntimeError("S3_BUCKET is not set. Check your .env file.")

    s3 = _make_s3_client()
    target = f"s3://{S3_BUCKET}/{S3_METADATA_PREFIX}/"
    endpoint_label = f" (via {AWS_ENDPOINT_URL})" if AWS_ENDPOINT_URL else ""
    print(f"[S3 Consumer] Storage: {target}{endpoint_label}")

    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        auto_offset_reset="earliest",  # topic is always fresh (reset before run), read from offset 0
        enable_auto_commit=False,      # we commit manually after each S3 flush
        group_id=f"{KAFKA_TOPIC}-s3-sink",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )

    print(f"[S3 Consumer] Listening on topic '{KAFKA_TOPIC}'...")

    buffer: list[str] = []
    batch_id = 0
    last_flush = datetime.now(tz=timezone.utc)
    processed = 0

    for message in consumer:
        msg: dict = message.value

        # sentinel — producer signals all images have been sent
        if msg.get("sentinel"):
            total = msg.get("total", "?")
            print(f"[S3 Consumer] Sentinel received (producer sent {total} images). Finishing up…")
            if buffer:
                _flush_to_s3(s3, buffer, batch_id)
                consumer.commit()
                buffer.clear()
            print(f"[S3 Consumer] Done. Processed {processed} images.")
            break

        image_path: str = msg.get("image_path", "")
        image_name = Path(image_path).name

        if not Path(image_path).exists():
            print(f"[S3 Consumer] SKIP  {image_name} — file not found")
            continue

        try:
            metadata = extract_metadata(image_path)
        except Exception as exc:
            print(f"[S3 Consumer] ERR   {image_name} — YOLO failed: {exc}")
            continue

        metadata["image_id"]        = msg.get("image_id", Path(image_path).stem)
        metadata["ingested_at"]     = datetime.now(tz=timezone.utc).isoformat()
        metadata["kafka_offset"]    = message.offset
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

        # Elasticsearch (real-time index)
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
            f"[S3 Consumer] #{processed:>5}  {image_name:<40}  "
            f"{obj_count:>2} obj  [{labels_str}]  {es_status}"
        )

        buffer.append(json.dumps(metadata, ensure_ascii=False))

        now = datetime.now(tz=timezone.utc)
        elapsed = (now - last_flush).total_seconds()
        if len(buffer) >= BATCH_SIZE or elapsed >= FLUSH_INTERVAL:
            _flush_to_s3(s3, buffer, batch_id)
            consumer.commit()          # persist offsets so restart doesn't replay
            buffer.clear()
            batch_id += 1
            last_flush = now


if __name__ == "__main__":
    run()
