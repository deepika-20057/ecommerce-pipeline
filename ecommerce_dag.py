import csv
import json
from datetime import datetime
from pathlib import Path
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

FOLDER = Path(__file__).parent

def consume_orders():
    from kafka import KafkaConsumer
    raw = FOLDER / "orders_raw.csv"
    orders = {}
    if raw.exists():
        with open(raw, newline="") as f:
            for row in csv.DictReader(f):
                if row.get("order_id"):
                    orders[row["order_id"]] = row
    consumer = KafkaConsumer(
        "orders",
        bootstrap_servers="ecommerce-kafka:9094",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=10000,
    )
    count = 0
    skipped = 0
    needed = ("order_id", "time", "product", "qty", "price")
    for message in consumer:
        try:
            order = json.loads(message.value.decode("utf-8"))
        except (ValueError, AttributeError):
            order = None
        if not isinstance(order, dict) or not all(order.get(k) for k in needed):
            skipped += 1
            continue
        orders[str(order["order_id"])] = order
        count += 1
    consumer.close()
    print("Kafka messages:", count, "Skipped:", skipped)
    if not orders:
        raise ValueError("No orders")
    fields = list(dict.fromkeys(k for row in orders.values() for k in row))
    temp = FOLDER / "orders_raw.tmp"
    with open(temp, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        writer.writerows(orders.values())
    temp.replace(raw)

def clean_orders():
    seen = {}
    with open(FOLDER / "orders_raw.csv", newline="") as f:
        for row in csv.DictReader(f):
            if row["order_id"] and row["time"]:
                seen[row["order_id"]] = row
    if not seen:
        raise ValueError("No orders")
    with open(FOLDER / "orders_clean.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(next(iter(seen.values()))))
        writer.writeheader()
        writer.writerows(seen.values())

def daily_report():
    totals = {}
    with open(FOLDER / "orders_clean.csv", newline="") as f:
        for row in csv.DictReader(f):
            key = (row["time"][:10], row["product"])
            totals[key] = totals.get(key, 0) + int(row["qty"]) * int(row["price"])
    for (day, product), amount in sorted(totals.items()):
        print(day, product, amount)

with DAG("ecommerce_dag", start_date=datetime(2026, 12, 1), schedule="@hourly", catchup=False):
    consume = PythonOperator(task_id="consume_orders", python_callable=consume_orders)
    clean = PythonOperator(task_id="clean_orders", python_callable=clean_orders)
    report = PythonOperator(task_id="daily_report", python_callable=daily_report)
    consume >> clean >> report
