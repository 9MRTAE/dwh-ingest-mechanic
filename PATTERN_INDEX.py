# ============================================================
# PATTERN INDEX - Canonical Merged ETL Pattern Reference
# ============================================================
# Total source files: 689
# Total distinct patterns identified: 9
# ============================================================
#
# PATTERN OVERVIEW
# ----------------
# Pattern 1  : PostgreSQL → GCS (Standard)
#              File: pattern_1_postgresql_gcs.py
#              Repos: svc_01_db, service_02, service_03, service_04, service_05,
#                     service_06, service_07, service_08, service_09, service_10, service_11,
#                     service_12, service_13, service_14, service_15,
#                     service_16, service_17, service_18, service_19, service_20
#              (service_39b, service_40 also have fn_ConnectPostgresql but use it as secondary)
#              Count: ~20 repos, the most common pattern
#
# Pattern 2  : MySQL → GCS (Standard)
#              File: pattern_2_mysql_gcs.py
#              Repos: service_21, service_22, service_23, service_24, service_25
#              Count: 5 repos
#
# Pattern 3  : MSSQL (SQL Server) → GCS (Standard)
#              File: pattern_3_mssql_gcs.py
#              Repos: service_26, service_27, service_28, service_29, service_30, service_31
#              Count: 6 repos
#
# Pattern 4  : MongoDB / DocumentDB → GCS
#              File: pattern_4_documentdb_gcs.py
#              Repos: service_32, service_33
#              Count: 2 repos
#
# Pattern 5  : Google Analytics 4 API → GCS
#              File: pattern_5_googleanalytics_gcs.py
#              Repos: service_34, service_35, service_36
#              Count: 3 repos
#
# Pattern 6  : REST API (Bearer Token) → GCS
#              File: pattern_6_restapi_gcs.py
#              Repos: service_37, service_38
#              Count: 2 repos
#
# Pattern 7  : AWS Cost (S3 ZIP/CSV) → GCS
#              File: pattern_7_awscost_gcs.py
#              Repos: service_39b
#              Count: 1 repo (unique multi-step: S3 Copy → CSV Extract → GCS Parquet)
#
# Pattern 8  : AWS DynamoDB → GCS
#              File: pattern_8_dynamodb_gcs.py
#              Repos: service_40b
#              Count: 1 repo
#
# Pattern 9  : GCS Tracking Pixel (gzip Parquet + Google Cloud Logging)
#              File: pattern_9_trackingpixel_gcs.py
#              Repos: service_39, service_40 (GCP Cloud Logging async fetch)
#              Count: 2 repos (both read from GCS/GCP APIs directly, no SQL)
#
# BONUS      : Google Sheets → GCS (sub-pattern within service_24)
#              See pattern_2_mysql_gcs.py — service_24 has additional
#              fn_Load_GoogleSheet_To_Datalake and dedicated tasks files for Sheets
#
# ============================================================
# PATTERN DECISION GUIDE
# ----------------------
# Adding a new ingest repo? Use this guide:
#
# Source is PostgreSQL?          → Pattern 1
# Source is MySQL?               → Pattern 2
# Source is SQL Server (MSSQL)?  → Pattern 3
# Source is MongoDB/DocumentDB?  → Pattern 4
# Source is Google Analytics 4?  → Pattern 5
# Source is REST API (OAuth2)?   → Pattern 6
# Source is AWS S3 / Cost CSV?   → Pattern 7
# Source is AWS DynamoDB?        → Pattern 8
# Source is GCS gzip Parquet or GCP Logging API? → Pattern 9
#
# ============================================================
# KEY SHARED CHARACTERISTICS ACROSS ALL PATTERNS
# -----------------------------------------------
# - Framework: Prefect v1 (prefect.Task subclass, prefect.context logger)
# - Load target: Google Cloud Storage (GCS) as Hive-partitioned Parquet
#   (partition keys: calendar_year / month_no / day_of_month)
# - GCS write: pyarrow.dataset.write_dataset() with GCSFS filesystem
# - Partition behavior: existing_data_behavior='overwrite_or_ignore'
# - Null normalization: replaces 'NaT','None','NaN','nan','<NA>','' → np.nan
# - Column names: lowercased after transform
# - Config: all credentials from config.py (GCP_BUCKET, DB_HOST, etc.)
# ============================================================

PATTERNS = {
    1: {
        "name": "PostgreSQL → GCS",
        "file": "pattern_1_postgresql_gcs.py",
        "repos": [
            "service_01", "service_02", "service_03", "service_04",
            "service_05", "service_06", "service_07", "service_08", "service_09",
            "service_10", "service_11", "service_12", "service_13", "service_14",
            "service_15", "service_16", "service_17", "service_18",
            "service_19", "service_20"
        ],
        "source_type": "PostgreSQL",
        "connector_method": "fn_ConnectPostgresql",
        "extract_method": "fn_Ingest_Postgresql",
        "task_extract_signature": "p_database, p_tablename, p_createdate, p_updatedate, p_backdate, p_startdate, p_enddate, p_schema",
    },
    2: {
        "name": "MySQL → GCS",
        "file": "pattern_2_mysql_gcs.py",
        "repos": ["service_21", "service_22", "service_23", "service_24", "service_25"],
        "source_type": "MySQL",
        "connector_method": "fn_ConnectMySQL_Losaapp",
        "extract_method": "fn_Ingest_Mysql_GCP",
        "task_extract_signature": "p_database, p_tablename, p_createdate, p_updatedate, p_backdate, p_timezone, p_startdate, p_enddate",
        "notes": "service_24 also has Google Sheets sub-pattern (fn_Load_GoogleSheet_To_Datalake)"
    },
    3: {
        "name": "MSSQL (SQL Server) → GCS",
        "file": "pattern_3_mssql_gcs.py",
        "repos": ["service_26", "service_27", "service_28", "service_29", "service_30", "service_31"],
        "source_type": "Microsoft SQL Server",
        "connector_method": "fn_ConnectMsSQL_Popcorn3",
        "extract_method": "fn_Ingest_Mssql",
        "task_extract_signature": "p_database, p_tablename, p_createdate, p_updatedate, p_backdate, p_timezone, p_startdate, p_enddate, p_schema",
        "driver": "FreeTDS (production) / ODBC Driver 17 for SQL Server (dev)",
    },
    4: {
        "name": "MongoDB / DocumentDB → GCS",
        "file": "pattern_4_documentdb_gcs.py",
        "repos": ["service_32", "service_33"],
        "source_type": "MongoDB Atlas / AWS DocumentDB",
        "connector_method": "fn_ConnectDocumentDB",
        "extract_method": "fn_Get_DocumentDB_GCP",
        "task_extract_signature": "p_database, p_tablename, p_createdate, p_updatedate, p_backdate, p_startdate, p_enddate",
        "notes": "Uses MongoDB aggregation pipeline with $addFields + $match for date filtering. BSON → JSON → DataFrame."
    },
    5: {
        "name": "Google Analytics 4 API → GCS",
        "file": "pattern_5_googleanalytics_gcs.py",
        "repos": ["googleanalytics", "googleanalytics_ga4_api", "googleanalytics_gcp"],
        "source_type": "Google Analytics 4 Data API",
        "extract_method": "fn_Get_Source_GA",
        "task_extract_signature": "p_property_id, p_dimensions, p_metrics, p_startdate, p_enddate, p_report_type",
        "notes": "Uses gapandas4 library. Credentials from AWS Secrets Manager (GA_CREDENTIALS key)."
    },
    6: {
        "name": "REST API (Bearer/OAuth2 Token) → GCS",
        "file": "pattern_6_restapi_gcs.py",
        "repos": ["service_37", "service_38"],
        "source_type": "REST API",
        "connector_method": "SendAPI.fn_Get_Token",
        "extract_method": "SendAPI.fn_Get_Data / ExtractSourceData.fn_Extract_From_Source",
        "notes": "service_37 uses Bearer OAuth2; service_38 uses Jira JIRA SDK + JQL. Both paginate results."
    },
    7: {
        "name": "AWS S3 Cost (ZIP/CSV) → GCS Parquet",
        "file": "pattern_7_awscost_gcs.py",
        "repos": ["service_39b"],
        "source_type": "AWS S3 (Cost/Usage CSV Reports in ZIP files)",
        "notes": "3-step process: (1) Copy S3→GCS, (2) Download ZIP from GCS, extract CSV, (3) Write partitioned Parquet. Extra partition key: linkedaccountid."
    },
    8: {
        "name": "AWS DynamoDB → GCS",
        "file": "pattern_8_dynamodb_gcs.py",
        "repos": ["service_40b"],
        "source_type": "AWS DynamoDB",
        "connector_method": "fn_ConnectDynamoDB",
        "extract_method": "fn_Ingest_DynamoDB",
        "task_extract_signature": "p_schema, p_database, p_tablename, p_column, p_option, p_createdate, p_updatedate, p_backdate",
    },
    9: {
        "name": "GCS gzip Parquet / GCP Cloud Logging → GCS",
        "file": "pattern_9_trackingpixel_gcslogs.py",
        "repos": ["service_39", "service_40"],
        "source_type": "GCS gzip Parquet (Jitsu tracking pixel) / GCP Cloud Logging REST API",
        "notes": "service_39 reads gzip Parquet from GCS directly. service_40 uses async aiohttp to fetch logs from GCP Logging API across multiple projects."
    },
}

TOTAL_PATTERNS = len(PATTERNS)

# ============================================================
# PATTERN 10 (added): Odoo ERP (XML-RPC) → GCS
# ============================================================
PATTERNS[10] = {
    "name": "Odoo ERP (XML-RPC) → GCS",
    "file": "pattern_10_odoo_xmlrpc_gcs.py",
    "repos": ["service_41", "service_42"],
    "source_type": "Odoo ERP (XML-RPC API)",
    "connector_class": "OdooConnector",
    "extract_method": "OdooConnector.search_read / get_record_count / get_all_records_paginated",
    "task_extract_signature": "p_module, p_model, p_fields",
    "notes": "Uses xmlrpc.client. Date filter via Odoo domain syntax. service_42 = backup/copy of service_41."
}

TOTAL_PATTERNS = len(PATTERNS)  # = 10
