"""
Automated ETL Pipeline for Sales Analytics
Author: Sai Surya Yeedulapally
Stack: Python · SQL · SQLite (Azure SQL compatible)
Description: Extracts raw sales CSV data, applies transformations, loads to a relational DB,
             and runs KPI queries for business insights.
"""

import sqlite3
import csv
import os
import random
import logging
from datetime import date, timedelta, datetime


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

RAW_CSV = "raw_sales.csv"
DB_FILE = "sales_warehouse.db"


# ─── EXTRACT ───────────────────────────────────────────────────────────────

def generate_raw_data(filepath=RAW_CSV, rows=300):
    """Simulate raw sales data as would come from a source system."""
    products = ["Laptop", "Mouse", "Keyboard", "Monitor", "SSD", "Webcam"]
    regions = ["North", "South", "East", "West"]
    prices = {"Laptop": 55000, "Mouse": 800, "Keyboard": 1500,
               "Monitor": 18000, "SSD": 6000, "Webcam": 4000}
    start = date(2024, 1, 1)

    with open(filepath, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=[
            "order_id", "date", "product", "region",
            "quantity", "unit_price", "discount_pct", "status"
        ])
        writer.writeheader()
        for i in range(1, rows + 1):
            product = random.choice(products)
            day = start + timedelta(days=random.randint(0, 364))
            qty = random.randint(1, 10)
            price = round(prices[product] * random.uniform(0.9, 1.1), 2)
            discount = random.choice([0, 0, 5, 10, 15])
            status = random.choice(["completed", "completed", "completed", "returned", "pending"])
            # Inject some dirty data
            if i % 50 == 0:
                qty = -1  # invalid
            if i % 75 == 0:
                price = None  # missing
            writer.writerow({
                "order_id": f"ORD-{i:04d}", "date": day, "product": product,
                "region": region := random.choice(regions),
                "quantity": qty, "unit_price": price,
                "discount_pct": discount, "status": status,
            })
    log.info(f"[EXTRACT] Raw data generated: {rows} rows → {filepath}")


def extract(filepath=RAW_CSV):
    """Read raw CSV and return list of dicts."""
    log.info(f"[EXTRACT] Reading '{filepath}'...")
    with open(filepath, newline="") as f:
        reader = csv.DictReader(f)
        rows = list(reader)
    log.info(f"[EXTRACT] {len(rows)} rows extracted.")
    return rows


# ─── TRANSFORM ─────────────────────────────────────────────────────────────

def transform(rows):
    """Apply cleaning, type casting, and feature engineering."""
    log.info("[TRANSFORM] Starting transformation...")
    cleaned = []
    skipped = 0

    for row in rows:
        try:
            # Skip non-completed orders
            if row.get("status", "").strip() != "completed":
                skipped += 1
                continue

            # Parse and validate
            order_id = row["order_id"].strip()
            order_date = datetime.strptime(row["date"].strip(), "%Y-%m-%d").date()
            product = row["product"].strip()
            region = row["region"].strip()
            quantity = int(row["quantity"])
            unit_price = float(row["unit_price"])
            discount_pct = float(row.get("discount_pct", 0) or 0)

            # Reject negatives
            if quantity <= 0 or unit_price <= 0:
                skipped += 1
                continue

            # Derived fields
            revenue = round(quantity * unit_price * (1 - discount_pct / 100), 2)
            month = order_date.strftime("%Y-%m")
            quarter = f"Q{(order_date.month - 1) // 3 + 1}-{order_date.year}"

            cleaned.append({
                "order_id": order_id,
                "order_date": str(order_date),
                "product": product,
                "region": region,
                "quantity": quantity,
                "unit_price": unit_price,
                "discount_pct": discount_pct,
                "revenue": revenue,
                "month": month,
                "quarter": quarter,
            })

        except (ValueError, TypeError, KeyError) as e:
            log.warning(f"[TRANSFORM] Skipping row {row.get('order_id', '?')}: {e}")
            skipped += 1

    log.info(f"[TRANSFORM] Done — {len(cleaned)} rows cleaned, {skipped} skipped.")
    return cleaned


# ─── LOAD ──────────────────────────────────────────────────────────────────

def load(records, db_file=DB_FILE):
    """Load transformed records into SQLite (Azure SQL-compatible schema)."""
    log.info(f"[LOAD] Loading into '{db_file}'...")
    conn = sqlite3.connect(db_file)
    cur = conn.cursor()

    cur.executescript("""
        DROP TABLE IF EXISTS fact_sales;
        CREATE TABLE fact_sales (
            order_id      TEXT PRIMARY KEY,
            order_date    TEXT NOT NULL,
            product       TEXT NOT NULL,
            region        TEXT NOT NULL,
            quantity      INTEGER NOT NULL,
            unit_price    REAL NOT NULL,
            discount_pct  REAL DEFAULT 0,
            revenue       REAL NOT NULL,
            month         TEXT,
            quarter       TEXT,
            loaded_at     TEXT DEFAULT (datetime('now'))
        );
    """)

    cur.executemany("""
        INSERT OR REPLACE INTO fact_sales
        (order_id, order_date, product, region, quantity, unit_price,
         discount_pct, revenue, month, quarter)
        VALUES (:order_id, :order_date, :product, :region, :quantity,
                :unit_price, :discount_pct, :revenue, :month, :quarter)
    """, records)

    conn.commit()
    log.info(f"[LOAD] {cur.rowcount} rows loaded into fact_sales.")

    # KPI Reports
    log.info("\n── KPI REPORTS ──────────────────────────────────")

    kpi_queries = {
        "Total Revenue": "SELECT ROUND(SUM(revenue), 2) FROM fact_sales",
        "Total Orders": "SELECT COUNT(*) FROM fact_sales",
        "Top Product": """
            SELECT product, ROUND(SUM(revenue), 2) AS rev
            FROM fact_sales GROUP BY product ORDER BY rev DESC LIMIT 1
        """,
        "Top Region": """
            SELECT region, ROUND(SUM(revenue), 2) AS rev
            FROM fact_sales GROUP BY region ORDER BY rev DESC LIMIT 1
        """,
    }
    for label, sql in kpi_queries.items():
        result = cur.execute(sql).fetchone()
        log.info(f"  {label:<20}: {result}")

    log.info("\n── MONTHLY REVENUE ──────────────────────────────")
    for row in cur.execute("SELECT month, ROUND(SUM(revenue),2) FROM fact_sales GROUP BY month ORDER BY month"):
        log.info(f"  {row[0]}  ₹{row[1]:>12,.2f}")

    conn.close()
    log.info("[LOAD] ETL pipeline complete.\n")


# ─── ORCHESTRATOR ──────────────────────────────────────────────────────────

def run_pipeline():
    log.info("=" * 55)
    log.info("  ETL PIPELINE — Sai Surya Yeedulapally")
    log.info("=" * 55)

    generate_raw_data()
    raw = extract()
    transformed = transform(raw)
    load(transformed)


if __name__ == "__main__":
    run_pipeline()
