import csv, json, os
from kafka import KafkaConsumer

consumer = KafkaConsumer(
    "orders",
    bootstrap_servers="localhost:9092",
    group_id="order-saver",
    auto_offset_reset="earliest",
    value_deserializer=lambda v: json.loads(v.decode())
)

fields = ["order_id", "user_id", "product", "qty", "price", "time"]
new_file = not os.path.exists("orders_raw.csv") or os.path.getsize("orders_raw.csv") == 0

with open("orders_raw.csv", "a", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=fields)
    if new_file:
        writer.writeheader()

    for message in consumer:
        if "order_id" not in message.value:
            continue
        writer.writerow(message.value)
        f.flush()
        print("Saved:", message.value["order_id"])