from kafka import KafkaProducer
import json
import time

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

topic_name = 'stream-data'

# Generate 6 messages (this will trigger 2 files in MinIO since flush.size=3)
for i in range(6):
    data = {"id": i, "timestamp": time.time(), "message": f"Streaming event {i}"}
    producer.send(topic_name, value=data)
    print(f"Sent: {data}")
    time.sleep(1)

producer.flush()
print("Done!")