import json, random, time, uuid
from datetime import datetime, timezone
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="kafka:9092",
    value_serializer=lambda v: json.dumps(v).encode(),
)

while True:
    for _ in range(10):
        producer.send("sales", {
            "sale_id": str(uuid.uuid4()),
            "sold_at": datetime.now(timezone.utc).isoformat(),
            "customer_id": random.randint(1, 50),
            "product_id": random.randint(1, 6),
            "quantity": random.randint(1, 3),
        })
    producer.flush()
    print("sent 10 sales")
    time.sleep(5)
