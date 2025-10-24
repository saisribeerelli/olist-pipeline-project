from fastapi import FastAPI, HTTPException, Query
import os
import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

load_dotenv()

DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "olist_db")
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASS = os.getenv("DB_PASS", "postgres")
DATA_DIR = os.getenv("DATA_DIR", "data")

ENGINE_URL = f"postgresql://{DB_USER}:{DB_PASS}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
engine = create_engine(ENGINE_URL, future=True)

app = FastAPI(title="Olist Analytics API")

@app.get("/")
def root():
    return {"service": "olist-analytics-api", "endpoints": ["/customers", "/orders", "/sales_by_state"]}

# Serve customers from CSV (fast for beginners)
@app.get("/customers")
def customers(limit: int = Query(100, ge=1, le=1000), offset: int = 0):
    csv_path = os.path.join(DATA_DIR, "olist_customers_dataset.csv")
    df = pd.read_csv(csv_path, dtype=str).fillna("")
    rows = df.iloc[offset: offset+limit].to_dict(orient="records")
    return {"count": len(df), "limit": limit, "offset": offset, "results": rows}

@app.get("/customers/{customer_id}")
def customer(customer_id: str):
    csv_path = os.path.join(DATA_DIR, "olist_customers_dataset.csv")
    df = pd.read_csv(csv_path, dtype=str).fillna("")
    m = df[df["customer_id"] == customer_id]
    if m.empty:
        raise HTTPException(status_code=404, detail="customer not found")
    return m.iloc[0].to_dict()

@app.get("/orders")
def orders(limit: int = Query(100, ge=1, le=1000), offset: int = 0):
    csv_path = os.path.join(DATA_DIR, "olist_orders_dataset.csv")
    df = pd.read_csv(csv_path, dtype=str).fillna("")
    rows = df.iloc[offset: offset+limit].to_dict(orient="records")
    return {"count": len(df), "limit": limit, "offset": offset, "results": rows}

# Analytics endpoint using Postgres tables created by ETL
@app.get("/sales_by_state")
def sales_by_state():
    q = "SELECT state, orders_count, total_sales_amount FROM sales_summary_by_state ORDER BY total_sales_amount DESC;"
    with engine.connect() as conn:
        df = pd.read_sql(text(q), conn)
    return df.to_dict(orient="records")

@app.get("/delivery_performance")
def delivery_performance():
    q = "SELECT * FROM delivery_performance_summary;"
    with engine.connect() as conn:
        df = pd.read_sql(text(q), conn)
    return df.to_dict(orient="records")
