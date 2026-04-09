import json
import sys
from pathlib import Path

from kafka import KafkaConsumer


PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config.settings import KAFKA_BROKER, KAFKA_TOPIC


consumer = KafkaConsumer(
    KAFKA_TOPIC,
    bootstrap_servers=KAFKA_BROKER,
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id=f"{KAFKA_TOPIC}-consumer",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

for message in consumer:
    print(f"Received message from '{KAFKA_TOPIC}': {message.value}")
