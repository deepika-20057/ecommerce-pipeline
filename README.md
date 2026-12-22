# E-Commerce Data Pipeline

Kafka and Airflow pipeline for e-commerce orders.

## Flow
producer.py -> Kafka (orders topic) -> save_orders.py -> orders_raw.csv -> Airflow DAG

## Files
- producer.py: generates fake orders and sends them to Kafka
- save_orders.py: reads orders from Kafka and saves them to CSV
- ecommerce_dag.py: Airflow DAG that removes duplicates and prints daily sales
