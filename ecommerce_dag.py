import csv
from datetime import datetime
from pathlib import Path
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

FOLDER = Path(__file__).parent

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

with DAG("ecommerce_dag", start_date=datetime(2026, 12, 1), schedule=None, catchup=False):
    clean = PythonOperator(task_id="clean_orders", python_callable=clean_orders)
    report = PythonOperator(task_id="daily_report", python_callable=daily_report)
    clean >> report