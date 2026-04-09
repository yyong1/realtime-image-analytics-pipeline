import json
import time
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

def send_messages():
    for i in range(10):
        message = {
            'id': i,
            'content': f'Hello World! From message {i}'
        }
        producer.send(topic='messages', key=str(i), value=message)
        print(f"[Producer] sent message {message}")

    producer.flush()
    producer.close()

if __name__ == '__main__':
    send_messages()