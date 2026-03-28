from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import pandas as pd
import psycopg2
from psycopg2.extras import execute_batch

# ── Config ────────────────────────────────────────────────
DATA_PATH = "/opt/airflow/dataset"

DB_CONFIG = {
    "host": "postgres",
    "port": 5432,
    "database": "streaming_db",
    "user": "airflow",
    "password": "airflow"
}

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# ── Task Functions ─────────────────────────────────────────
def extract():
    orders = pd.read_csv(f"{DATA_PATH}/olist_orders_dataset.csv")
    print(f"✅ Extracted {len(orders)} orders")

def transform():
    orders    = pd.read_csv(f"{DATA_PATH}/olist_orders_dataset.csv")
    customers = pd.read_csv(f"{DATA_PATH}/olist_customers_dataset.csv")
    items     = pd.read_csv(f"{DATA_PATH}/olist_order_items_dataset.csv")

    orders = orders.dropna(subset=["order_id", "customer_id"])
    orders = orders[orders["order_status"] == "delivered"]

    orders["order_purchase_timestamp"]      = pd.to_datetime(orders["order_purchase_timestamp"])
    orders["order_delivered_customer_date"] = pd.to_datetime(orders["order_delivered_customer_date"])
    orders["delivery_days"] = (
        orders["order_delivered_customer_date"] - orders["order_purchase_timestamp"]
    ).dt.days

    print(f"✅ Transformed {len(orders)} orders")

def load():
    orders    = pd.read_csv(f"{DATA_PATH}/olist_orders_dataset.csv")
    customers = pd.read_csv(f"{DATA_PATH}/olist_customers_dataset.csv")
    sellers   = pd.read_csv(f"{DATA_PATH}/olist_sellers_dataset.csv")
    products  = pd.read_csv(f"{DATA_PATH}/olist_products_dataset.csv")
    items     = pd.read_csv(f"{DATA_PATH}/olist_order_items_dataset.csv")
    payments  = pd.read_csv(f"{DATA_PATH}/olist_order_payments_dataset.csv")
    reviews   = pd.read_csv(f"{DATA_PATH}/olist_order_reviews_dataset.csv")

    # Clean orders
    orders = orders.dropna(subset=["order_id", "customer_id"])
    orders = orders[orders["order_status"] == "delivered"]
    orders["order_purchase_timestamp"]      = pd.to_datetime(orders["order_purchase_timestamp"])
    orders["order_delivered_customer_date"] = pd.to_datetime(orders["order_delivered_customer_date"])
    orders["delivery_days"] = (
        orders["order_delivered_customer_date"] - orders["order_purchase_timestamp"]
    ).dt.days

    # ← Fix: clean delivery_days to avoid integer out of range
    orders["delivery_days"] = pd.to_numeric(orders["delivery_days"], errors="coerce")
    orders["delivery_days"] = orders["delivery_days"].fillna(0).clip(0, 9999).astype(int)

    # Aggregate payments
    payments_agg = payments.groupby("order_id")["payment_value"].sum().reset_index()

    # Reviews
    reviews = reviews[["order_id", "review_score"]].dropna()

    # Fact table
    fact = items.merge(orders,       on="order_id", how="inner") \
                .merge(payments_agg, on="order_id", how="left") \
                .merge(reviews,      on="order_id", how="left")

    fact = fact[[
        "order_id", "customer_id", "seller_id", "product_id",
        "price", "freight_value", "payment_value",
        "review_score", "order_purchase_timestamp", "delivery_days"
    ]].dropna(subset=["order_id"])

    # ← Fix: ensure correct types before inserting
    fact["delivery_days"]   = fact["delivery_days"].fillna(0).astype(int)
    fact["price"]           = fact["price"].fillna(0).astype(float)
    fact["freight_value"]   = fact["freight_value"].fillna(0).astype(float)
    fact["payment_value"]   = fact["payment_value"].fillna(0).astype(float)
    fact["review_score"]    = fact["review_score"].fillna(0).astype(float)

    # Load to PostgreSQL
    conn = psycopg2.connect(**DB_CONFIG)
    cur  = conn.cursor()

    sql = """
        INSERT INTO ecommerce.fact_sales (
            order_id, customer_id, seller_id, product_id,
            price, freight_value, payment_value,
            review_score, order_purchase_timestamp, delivery_days
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT DO NOTHING
    """

    data = [tuple(row) for row in fact.itertuples(index=False)]
    execute_batch(cur, sql, data, page_size=1000)
    conn.commit()
    cur.close()
    conn.close()
    print(f"✅ Loaded {len(data)} rows to fact_sales")

def validate():
    conn = psycopg2.connect(**DB_CONFIG)
    cur  = conn.cursor()

    cur.execute("SELECT COUNT(*) FROM ecommerce.fact_sales")
    count = cur.fetchone()[0]
    print(f"✅ fact_sales row count: {count}")

    cur.close()
    conn.close()

# ── DAG Definition ─────────────────────────────────────────
with DAG(
    dag_id="ecommerce_etl",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    tags=["ecommerce", "etl"]
) as dag:

    t1 = PythonOperator(task_id="extract",   python_callable=extract)
    t2 = PythonOperator(task_id="transform", python_callable=transform)
    t3 = PythonOperator(task_id="load",      python_callable=load)
    t4 = PythonOperator(task_id="validate",  python_callable=validate)

    t1 >> t2 >> t3 >> t4