from kafka import KafkaProducer
import json
import time
import random
import uuid

producer = KafkaProducer(
    bootstrap_servers="localhost:9093",
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    key_serializer=lambda k: json.dumps(k).encode('utf-8'),
)

print("🟢 Producer started... Sending events every 20 seconds\n")

i = 1

while True:
    event_id = f"evt-{uuid.uuid4()}"   # Unique event id

    record = {
        "event_id": event_id,
        "employee_id": i,
        "name": f"Employee-{i}",
        "salary": random.randint(30000, 150000),
        "location": random.choice(["Chennai", "Hyderabad", "Bangalore", "Pune", "Mumbai"]),
        "department": random.choice(["HR", "IT", "FINANCE", "SALES"]),
        "timestamp": time.time()
    }

    headers = [
        ('source', b'python-producer'),
        ('env', b'dev'),
        ('format', b'json'),
        ('event_id', event_id.encode())
    ]

    # Produce event
    producer.send(
        'input-topic',
        key={"id": i},
        value=record,
        headers=headers
    )

    producer.flush()

    print(f"📨 Sent event {i} with event_id={event_id}")

    i += 1
    time.sleep(20)  # send event every 20 seconds