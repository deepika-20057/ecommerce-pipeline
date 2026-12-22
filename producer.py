import json, random, time, uuid
from datetime import datetime
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode()
)

products = {"Mobile": 15000, "Laptop": 55000, "Shoes": 2000, "Watch": 3000}

while True:
    product = random.choice(list(products))
    order = {
        "order_id": str(uuid.uuid4()),
        "user_id": random.randint(1, 100),
        "product": product,
        "qty": random.randint(1, 3),
        "price": products[product],
        "time": datetime.now().isoformat()
    }
    producer.send("orders", order)
    print(order)
    time.sleep(2)