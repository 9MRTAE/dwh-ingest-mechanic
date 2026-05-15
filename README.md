# ingest_mechanic — ETL Pattern Reference

A consolidated reference of **10 production ETL ingestion patterns** extracted from a real-world data platform. Each pattern covers a different source connector, from relational databases and NoSQL stores to SaaS APIs and cloud-native sources — all landing data into **Google Cloud Storage** as Hive-partitioned Parquet files, orchestrated by **Prefect**.

This repo demonstrates reusable, class-based ETL architecture designed to be adapted across 40+ microservice databases with minimal changes per deployment.

---

## Pattern Overview

| # | Pattern | Source | Output | Key Tech |
|---|---------|--------|--------|----------|
| 1 | `pattern_1_postgresql_gcs.py` | PostgreSQL | GCS Parquet | SQLAlchemy, psycopg2, pyarrow |
| 2 | `pattern_2_mysql_gcs.py` | MySQL + Google Sheets | GCS Parquet | SQLAlchemy, pymysql, Drive API |
| 3 | `pattern_3_mssql_gcs.py` | SQL Server (MSSQL) | GCS Parquet | SQLAlchemy, pyodbc, FreeTDS |
| 4 | `pattern_4_documentdb_gcs.py` | MongoDB / DocumentDB | GCS Parquet | pymongo, BSON, aggregation pipeline |
| 5 | `pattern_5_googleanalytics_gcs.py` | Google Analytics 4 API | GCS Parquet | gapandas4, AWS Secrets Manager |
| 6 | `pattern_6_restapi_gcs.py` | REST API (OAuth2 / Jira) | GCS Parquet | requests, jira SDK, pagination |
| 7 | `pattern_7_awscost_gcs.py` | AWS S3 Cost ZIP/CSV | GCS Parquet | boto3, google-cloud-storage, pyarrow |
| 8 | `pattern_8_dynamodb_gcs.py` | AWS DynamoDB | GCS Parquet | boto3, concurrent.futures |
| 9 | `pattern_9_trackingpixel_gcslogs.py` | GCS gzip Parquet + GCP Cloud Logging | GCS Parquet | gcsfs, aiohttp, asyncio |
| 10 | `pattern_10_odoo_xmlrpc_gcs.py` | Odoo ERP (XML-RPC) | GCS Parquet | xmlrpc.client, Odoo domain syntax |

`PATTERN_INDEX.py` provides a machine-readable registry of all patterns with metadata.

---

## Architecture

Each pattern follows a consistent **Extract → Transform → Load** class structure:

```
ConnectorDB         — manages source connection (DB engine, API client, boto3 resource)
ExtractSourceData   — pulls raw data with incremental date filter
TransformSourceData — type casting, null normalization, bit/int handling
LoadSourceData      — writes Hive-partitioned Parquet to GCS via pyarrow.dataset
```

Orchestration is handled by **Prefect** (v1 task-based pattern). Each class method is wrapped as a `prefect.Task` subclass, with config injected at runtime from `config.py` and `config_flows.py`.

### Incremental Load Strategy

Relational patterns (1–3) use `INFORMATION_SCHEMA` to detect datetime columns, then build a dynamic `WHERE COALESCE(updated_at, created_at) >= :backdate` clause. This avoids full-table scans on large production databases.

### GCS Output Format

All patterns write **Hive-partitioned Parquet** via `pyarrow.dataset.write_dataset`:

```
gs://{GCP_BUCKET}/parquet/application/{source_type}/{table_name}/
  calendar_year=2024/
    month_no=1/
      day_of_month=15/
        part-0.parquet
```

---

## Setup

### 1. Install dependencies

```bash
pip install prefect pyarrow pandas sqlalchemy \
            psycopg2-binary pymysql pyodbc pymongo \
            boto3 google-cloud-storage gcsfs \
            gapandas4 jira aiohttp
```

### 2. Configure credentials

```bash
cp config.example.py config.py
# Edit config.py with your own values — never commit this file
```

See `config.example.py` for a full list of required variables.

### 3. Run a pattern

```python
# Example: run the PostgreSQL pattern standalone (without Prefect)
from pattern_1_postgresql_gcs import ExtractSourceData, TransformSourceData, LoadSourceData

df, df_types = ExtractSourceData().fn_Ingest_Postgresql(
    p_table="your_table",
    p_schema="public",
    p_createdate="created_at",
    p_backdate="2024-01-01"
)
df_clean = TransformSourceData().fn_Transform(df, df_types)
LoadSourceData().fn_Load_To_Datalake(df_clean, source_type="your_service", table="your_table")
```

---

## Notes

- `config.py` and `config_flows.py` are **gitignored** — you must create them from `config.example.py`
- All credentials (DB passwords, API keys, AWS keys) are loaded at runtime from `config.py` — no secrets are hardcoded in the pattern files
- Service/repo names in comments are anonymised (`service_01` … `service_42`) — the patterns themselves are source-agnostic

---

## Tech Stack

`Python` · `Prefect` · `Apache Arrow / PyArrow` · `Google Cloud Storage` · `SQLAlchemy` · `boto3` · `pandas` · `asyncio`
