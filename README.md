# E-Commerce Data Pipeline

Kafka, Airflow and Power BI pipeline for e-commerce orders.

## Flow
producer.py -> Kafka (orders topic) -> Airflow (consume -> clean -> report) -> CSV -> Power BI

- The Airflow DAG runs hourly and reads orders directly from Kafka.
- The clean CSV is copied to Power BI manually.

## Files
- producer.py: generates fake orders and sends them to Kafka
- ecommerce_dag.py: Airflow DAG that reads orders, removes duplicates and prints daily sales
- ecommerce_dashboard.pbix: Power BI dashboard of sales by product
- save_orders.py: older manual method to save Kafka orders to CSV
