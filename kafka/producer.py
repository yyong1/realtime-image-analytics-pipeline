import json
import sys
from pathlib import Path

from kafka import KafkaProducer


PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config.settings import KAFKA_BROKER, KAFKA_TOPIC


def build_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def send_messages() -> None:
    producer = build_producer()
    try:
        for i in range(10):
            message = {
                "id": i,
                "content": f"Hello World! From message {i}",
            }
            producer.send(topic=KAFKA_TOPIC, key=str(i).encode("utf-8"), value=message)
            print(f"[Producer] sent message to '{KAFKA_TOPIC}': {message}")
        producer.flush()
    finally:
        producer.close()


if __name__ == "__main__":
    send_messages()
