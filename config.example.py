# ============================================================
# config.example.py — Template for config.py
# ============================================================
# Copy this file to config.py and fill in your own values.
# config.py is gitignored and should never be committed.
#
# This file is loaded by all pattern files via:
#   from config import *
# ============================================================

# ── App Environment ─────────────────────────────────────────
APP_ENV = "develop"          # "develop" | "production"

# ── GCP / GCS ───────────────────────────────────────────────
GCP_PROJECT    = "your-gcp-project-id"
GCP_BUCKET     = "your-gcs-bucket-name"

GCP_BUCKET_PARQUET      = "parquet"       # sub-path for Parquet output
GCP_BUCKET_APPLICATION  = "application"   # sub-path for application data
GCP_BUCKET_AWS_COST     = "awscost"       # sub-path for AWS Cost raw files
GCP_BUCKET_GOOGLESHEET  = "googlesheet"   # sub-path for Google Sheets data

# GCP service account credentials object (google.oauth2.service_account.Credentials)
# Typically loaded from a JSON key file or GCP Secret Manager — not hardcoded here.
CREDENTIAL = None  # replace with: service_account.Credentials.from_service_account_file(...)

# ── Relational DB (PostgreSQL / MySQL / MSSQL) ───────────────
DB_HOST     = "your-db-host"
DB_PORT     = 5432            # 5432 (PostgreSQL) | 3306 (MySQL) | 1433 (MSSQL)
DB_USER     = "your-db-user"
DB_PASSWORD = "your-db-password"
DB_NAME     = "your-db-name"
DB_TYPE     = "postgresql"    # "postgresql" | "mysql" | "mssql+pyodbc"
DB_DRIVER   = "psycopg2"      # "psycopg2" | "pg8000" | "pymysql" | "pyodbc"
DB_ENGINE   = "pyodbc"        # for MSSQL only

# ── MongoDB / DocumentDB ─────────────────────────────────────
DB_HOST_NAME = "your-cluster.mongodb.net"   # MongoDB Atlas / DocumentDB hostname
DB_PASSWORD  = "your-mongo-password"        # overrides relational DB_PASSWORD if needed

# ── AWS ──────────────────────────────────────────────────────
AWS_ACCESS_KEY = "YOUR_AWS_ACCESS_KEY_ID"
AWS_SECRET_KEY = "YOUR_AWS_SECRET_ACCESS_KEY"
AWS_REGION     = "ap-southeast-1"

# AWS S3 (used in GA4 and AWS Cost patterns)
S3_BUCKET_LAKE       = "your-s3-bucket"
S3_BUCKET_PARQUET    = "parquet"
S3_BUCKET_APPLICATION = "application"

# AWS Secrets Manager task (Prefect task that fetches a secret dict)
# Pattern 5 (GA4) and Pattern 7 (AWS Cost) call: AWS_SECRET.run()
# Replace with your own Prefect task or secret-fetching callable.
AWS_SECRET = None  # e.g. a prefect.Task subclass with .run() -> dict

# ── REST API (Pattern 6 — Bearer OAuth2) ────────────────────
API_ENDPOINT               = "https://api.your-service.com/"
API_FLOWACCOUNT_CLIENT_ID  = "your-client-id"
FLOWACCOUNT_SECRET         = "your-client-secret"
API_FLOWACCOUNT_GRANT_TYPE = "client_credentials"
API_FLOWACCOUNT_SCOPE      = "read"

# ── Jira (Pattern 6 — Jira SDK) ─────────────────────────────
JIRA_SERVER = "https://your-org.atlassian.net"
# Jira auth token is passed via token_auth= in jira.JIRA() — store in AWS Secrets Manager

# ── Odoo ERP (Pattern 10) ────────────────────────────────────
ODOO_URL      = "https://your-odoo-instance.com"
ODOO_DB       = "your-odoo-database"
ODOO_USERNAME = "your-odoo-user@example.com"
ODOO_PASSWORD = "your-odoo-password"

# ── Job Scheduling ───────────────────────────────────────────
# These are typically injected by Prefect at runtime via config_flows.py
# JOB_BACKDATE  = "2024-01-01"   # default lookback date for incremental loads
# JOB_STARTDATE = "2024-01-01"
# JOB_ENDDATE   = "2024-12-31"
