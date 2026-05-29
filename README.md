# Automated ETL Pipeline for Sales Analytics

End-to-end ETL (Extract → Transform → Load) pipeline that processes raw CSV sales data, applies business rules, loads to a relational database, and generates KPI reports.

## Pipeline Stages

| Stage | Description |
|-------|-------------|
| **Extract** | Reads raw CSV from source system |
| **Transform** | Cleans, validates, casts types, engineers features (revenue, month, quarter) |
| **Load** | Loads to SQLite (Azure SQL-compatible schema) + runs KPI SQL queries |

## Features
- Handles dirty data: nulls, negatives, missing prices
- Filters only `completed` orders
- Auto-generates revenue, month, and quarter columns
- KPI reports: total revenue, top product, top region, monthly trend

## Tech Stack
- **Python 3.x** · **SQLite3** · Azure SQL compatible schema

## How to Run

```bash
python etl_pipeline.py
```

## Author
Sai Surya Yeedulapally — [GitHub](https://github.com/saisurya0402)
