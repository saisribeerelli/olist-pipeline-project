import os
import pandas as pd
from sqlalchemy import create_engine, text
from dotenv import load_dotenv

load_dotenv()

PG_HOST = os.getenv("DB_HOST", "localhost")
PG_PORT = os.getenv("DB_PORT", "5432")
PG_DB   = os.getenv("DB_NAME", "olist_db")
PG_USER = os.getenv("DB_USER", "postgres")
PG_PASS = os.getenv("DB_PASS", "postgres")

DATA_DIR = os.getenv("DATA_DIR", "data")

CSV_CUSTOMERS = os.path.join(DATA_DIR, "olist_customers_dataset.csv")
CSV_ORDERS = os.path.join(DATA_DIR, "olist_orders_dataset.csv")
CSV_ORDER_ITEMS = os.path.join(DATA_DIR, "olist_order_items_dataset.csv")
CSV_PAYMENTS = os.path.join(DATA_DIR, "olist_order_payments_dataset.csv")

ENGINE_URL = f"postgresql://{PG_USER}:{PG_PASS}@{PG_HOST}:{PG_PORT}/{PG_DB}"
engine = create_engine(ENGINE_URL, pool_pre_ping=True, future=True)

def read_csvs():
    customers = pd.read_csv(CSV_CUSTOMERS, dtype=str)
    orders = pd.read_csv(CSV_ORDERS, dtype=str, parse_dates=['order_purchase_timestamp'], infer_datetime_format=True)
    order_items = pd.read_csv(CSV_ORDER_ITEMS, dtype=str)
    payments = pd.read_csv(CSV_PAYMENTS, dtype=str)
    # Normalize: strip leading/trailing spaces
    for df in (customers, orders, order_items, payments):
        df.columns = [c.strip() for c in df.columns]
        for col in df.select_dtypes(include=['object']).columns:
            df[col] = df[col].astype(str).str.strip().replace({'nan': pd.NA})
    return customers, orders, order_items, payments

def transform(customers, orders, order_items, payments):
    # Merge orders <- customers
    orders_cust = orders.merge(customers, on="customer_id", how="left")
    # Aggregate order_items
    order_items['price_num'] = pd.to_numeric(order_items.get('price', pd.Series()), errors='coerce')
    oi_agg = order_items.groupby('order_id').agg(
        total_items=('order_item_id', 'count'),
        total_amount=('price_num', 'sum')
    ).reset_index()
    orders_full = orders_cust.merge(oi_agg, on='order_id', how='left')
    # Aggregate payments
    payments['payment_value_num'] = pd.to_numeric(payments.get('payment_value', pd.Series()), errors='coerce')
    pay_agg = payments.groupby('order_id').agg(
        payment_total=('payment_value_num','sum'),
        payment_count=('payment_sequential','count'),
        payment_methods=('payment_type','nunique')
    ).reset_index()
    orders_full = orders_full.merge(pay_agg, on='order_id', how='left')
    # Normalize numeric columns
    orders_full['total_items'] = orders_full['total_items'].fillna(0).astype(int)
    orders_full['total_amount'] = orders_full['total_amount'].fillna(0.0).astype(float)
    orders_full['payment_total'] = orders_full['payment_total'].fillna(0.0).astype(float)
    return orders_full

def load_analytics(df_orders_full):
    # Write staging table
    df_orders_full.to_sql('orders_enriched', engine, if_exists='replace', index=False)
    with engine.begin() as conn:
        # Sales summary per customer
        conn.execute(text("""
            DROP TABLE IF EXISTS sales_summary;
            CREATE TABLE sales_summary AS
            SELECT customer_id, customer_unique_id, customer_state,
                   COUNT(order_id) AS orders_count,
                   COALESCE(SUM(total_amount),0) AS total_sales_amount,
                   COALESCE(SUM(payment_total),0) AS total_payments
            FROM orders_enriched
            GROUP BY customer_id, customer_unique_id, customer_state;
        """))
        # Sales by state
        conn.execute(text("""
            DROP TABLE IF EXISTS sales_summary_by_state;
            CREATE TABLE sales_summary_by_state AS
            SELECT customer_state AS state,
                   COUNT(*) AS orders_count,
                   SUM(total_amount) AS total_sales_amount
            FROM orders_enriched
            GROUP BY customer_state;
        """))
        # Delivery performance approximated by order_status
        conn.execute(text("""
            DROP TABLE IF EXISTS delivery_performance_summary;
            CREATE TABLE delivery_performance_summary AS
            SELECT
                COUNT(*) FILTER (WHERE order_status = 'delivered') AS delivered_count,
                COUNT(*) FILTER (WHERE order_status = 'shipped') AS shipped_count,
                COUNT(*) FILTER (WHERE order_status NOT IN ('delivered','shipped')) AS other_status_count,
                ROUND(100.0 * COUNT(*) FILTER (WHERE order_status = 'delivered') / NULLIF(COUNT(*),0),2) AS pct_delivered
            FROM orders_enriched;
        """))

def run():
    print("Starting ETL...")
    customers, orders, order_items, payments = read_csvs()
    print("Transforming data...")
    orders_full = transform(customers, orders, order_items, payments)
    print("Loading analytics to Postgres...")
    load_analytics(orders_full)
    print("ETL complete.")

if __name__ == "__main__":
    run()
