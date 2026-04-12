"""
Kafka image producer.

Scans IMAGE_DIR for supported image files and publishes one Kafka message
per image containing its path and a timestamp.  The OpenCV consumer then
picks up each path, runs YOLO detection, and stores the resulting metadata.

Usage
-----
    # Send all images in data/images/
    python kafka/image_producer.py

    # Send at most 500 images from a custom directory
    python kafka/image_producer.py --dir /data/coco/val2017 --limit 500
"""

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv
from kafka import KafkaProducer

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

load_dotenv(PROJECT_ROOT / ".env")

from utils.time_utils import fmt_duration

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
KAFKA_TOPIC  = os.getenv("KAFKA_TOPIC",  "image-paths")
IMAGE_DIR    = os.getenv("IMAGE_DIR",    "data/images")

SUPPORTED_EXTENSIONS = {".jpg", ".jpeg", ".png", ".bmp"}

# SCALE: uncomment to auto-create topic with 3 partitions on startup (3-broker setup)
# from kafka.admin import KafkaAdminClient, NewTopic
# def ensure_topic(partitions: int = 3, replication: int = 3) -> None:
#     admin = KafkaAdminClient(bootstrap_servers=KAFKA_BROKER)
#     topic = NewTopic(name=KAFKA_TOPIC, num_partitions=partitions, replication_factor=replication)
#     try:
#         admin.create_topics([topic], validate_only=False)
#         print(f"[Producer] Topic '{KAFKA_TOPIC}' created ({partitions} partitions)")
#     except Exception:
#         pass  # topic already exists
#     finally:
#         admin.close()


def build_producer(retries: int = 5, delay: int = 5) -> KafkaProducer:
    for attempt in range(1, retries + 1):
        try:
            return KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                # Batch up to 64 KB before flushing for throughput on large datasets.
                batch_size=65536,
                linger_ms=20,
            )
        except Exception as exc:
            if attempt == retries:
                raise
            print(f"[Producer] Kafka not ready (attempt {attempt}/{retries}), retrying in {delay}s… ({exc})")
            time.sleep(delay)


def scan_images(image_dir: str) -> list[Path]:
    base = Path(image_dir)
    if not base.exists():
        raise FileNotFoundError(f"IMAGE_DIR not found: {base.resolve()}") # absolute path convert
    # walks all files/subfolders recursively under base and check if file extension is supported
    paths = [p for p in base.rglob("*") if p.suffix.lower() in SUPPORTED_EXTENSIONS]
    if not paths:
        raise ValueError(f"No images found in {base.resolve()}")
    return sorted(paths)


def publish_images(image_dir: str = IMAGE_DIR, limit: int | None = None) -> int:
    images = scan_images(image_dir)          # get sorted list of all valid image paths
    if limit:
        images = images[:limit]              # cap count if --limit passed

    total = len(images)
    print(f"[Producer] Found {total:,} images in '{image_dir}'. Sending to '{KAFKA_TOPIC}'...")

    producer = build_producer()              # create Kafka producer connection
    sent = 0
    t_start = datetime.now(tz=timezone.utc)  # record start time for ETA calculation

    try:
        for img_path in images:
            message = {
                "image_path": str(img_path.resolve()),           # absolute path so consumer finds the file
                "image_id": img_path.stem,                       # filename without extension, used as unique id
                "timestamp": datetime.now(tz=timezone.utc).isoformat(),  # when this message was produced
            }
            producer.send(
                topic=KAFKA_TOPIC,
                key=img_path.stem.encode("utf-8"),  # key routes same image to same partition
                value=message,
            )
            sent += 1

            if sent % 500 == 0:                          # print progress every 500 images
                producer.flush()                         # force-send buffered messages before reporting
                elapsed = (datetime.now(tz=timezone.utc) - t_start).total_seconds()
                rate = elapsed / sent                    # avg seconds per image so far
                eta  = rate * (total - sent)             # estimated seconds remaining
                print(
                    f"[Producer] {sent:>6,}/{total:,}  "
                    f"({sent / total * 100:.1f}%)  "
                    f"{rate * 1000:.1f} ms/img  "
                    f"elapsed {fmt_duration(elapsed)}  "
                    f"ETA {fmt_duration(eta)}"
                )

        producer.flush()                                 # flush any remaining buffered messages

        # sentinel message — tells consumers to stop after processing all images
        producer.send(
            topic=KAFKA_TOPIC,
            key=b"__sentinel__",
            value={"sentinel": True, "total": sent},
        )
        producer.flush()

        elapsed = (datetime.now(tz=timezone.utc) - t_start).total_seconds()
        rate = elapsed / sent if sent else 0             # guard against division by zero
        print(
            f"[Producer] Done. Sent {sent:,} images in {fmt_duration(elapsed)}  "
            f"({rate * 1000:.1f} ms/img avg)"
        )
    finally:
        producer.close()                                 # always close connection, even on error

    return sent


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Publish image paths to Kafka")
    parser.add_argument("--dir", default=IMAGE_DIR, help="Directory to scan for images")
    parser.add_argument("--limit", type=int, default=None, help="Cap on number of images to send")
    args = parser.parse_args()
    # SCALE: uncomment next line when using 3-broker setup to create topic with 3 partitions
    # ensure_topic()
    publish_images(args.dir, args.limit)
