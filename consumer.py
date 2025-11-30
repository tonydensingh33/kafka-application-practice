from kafka import KafkaConsumer
import json
from s3_writer import write_to_s3

consumer = KafkaConsumer(
    'input-topic',
    bootstrap_servers="localhost:9093",
    auto_offset_reset='earliest',
    enable_auto_commit=False,         # manual commit
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    group_id="python-consumer-group"
)

print("\n🟢 Consumer started... Press CTRL+C to stop.\n")

try:
    for message in consumer:

        event_id = message.value.get("event_id", "NO_EVENT_ID")

        print("\n================= 📨 NEW KAFKA EVENT =================")
        print(f"🧿 Topic      : {message.topic}")
        print(f"📌 Partition  : {message.partition}")
        print(f"🔢 Offset     : {message.offset}")
        print(f"⏱ Timestamp  : {message.timestamp}")
        print(f"🗝 Key        : {message.key}")
        print(f"📦 Value      : {message.value}")
        print(f"🧪 Headers    : {message.headers}")
        print(f"🆔 Event ID   : {event_id}")
        print("=====================================================\n")

        # Write to S3
        write_to_s3(message.value)

        # ACKNOWLEDGE EVENT
        consumer.commit()
        print(f"✔️  ACK sent for event_id={event_id}\n")

except KeyboardInterrupt:
    print("🔴 Consumer stopped.")