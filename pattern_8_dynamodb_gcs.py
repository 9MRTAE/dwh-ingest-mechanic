# ============================================================
# PATTERN 8: AWS DynamoDB → GCS (Hive-partitioned Parquet)
# ============================================================
# REPOS USING THIS PATTERN (1 repo):
#   service_40b
#
# WHAT MAKES THIS PATTERN DISTINCT:
#   - Source: AWS DynamoDB (NoSQL key-value store)
#   - boto3 DynamoDB resource API (not SQL)
#   - Supports SCAN and QUERY operations
#   - Incremental filter: DynamoDB FilterExpression using Attr()
#   - Concurrent fetch using concurrent.futures.ThreadPoolExecutor
#   - Date values: stored as ISO8601 strings in DynamoDB
#   - Data type normalization: DynamoDB returns Decimal → must convert to float/int
#   - No INFORMATION_SCHEMA — column type detection done differently
#
# CONNECTION:
#   - Uses boto3.resource('dynamodb') with AWS credentials from config
#   - Table accessed by schema (env) prefix + tablename
#
# VARYING PARAMETERS:
# +------------+-------------------+------------------+------------------------+
# | Repo       | DynamoDB schema   | p_option         | concurrent workers     |
# +------------+-------------------+------------------+------------------------+
# | service_40b| <env_prefix>      | SCAN / QUERY     | ThreadPoolExecutor(5)  |
# +------------+-------------------+------------------+------------------------+
#
# GCS WRITE: same structure as Pattern 1
#   Path: gs://{GCP_BUCKET}/{GCP_BUCKET_PARQUET}/{GCP_BUCKET_APPLICATION}/{p_source_type}/{p_tablename}
# ============================================================

import prefect
from prefect import Task

import pandas as pd
import numpy as np
import boto3
from boto3.dynamodb.conditions import Attr
from botocore.exceptions import ClientError
from datetime import timedelta, date, datetime
from dateutil.parser import parse as dateutil_parse
import concurrent.futures
import time

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

import uuid
import sys

sys.path.append('./')
from config import *


# ============================================================
# [SECTION A] main_components — คลาสหลักสำหรับ ETL logic (DynamoDB)
# ============================================================

# [CLASS] ConnectorDB: จัดการ connection ไปยัง DynamoDB
class ConnectorDB:
    """จัดการ connection ไปยัง AWS DynamoDB"""

    def __init__(self):
        pass

    def fn_ConnectDynamoDB(self):
        """
        สร้าง boto3 DynamoDB resource connection
        Config variables:
            AWS_ACCESS_KEY, AWS_SECRET_KEY: credentials
            AWS_REGION: region เช่น 'ap-southeast-1'
        Returns:
            boto3.resources.factory.dynamodb.ServiceResource
        """
        logger = prefect.context.get("logger")
        dynamodb = boto3.resource(
            'dynamodb',
            aws_access_key_id=AWS_ACCESS_KEY,
            aws_secret_access_key=AWS_SECRET_KEY,
            region_name=AWS_REGION
        )
        return dynamodb


# [CLASS] ExtractSourceData: ดึงข้อมูลจาก DynamoDB
class ExtractSourceData:
    """ดึงข้อมูลจาก DynamoDB ด้วย SCAN หรือ QUERY"""

    def __init__(self):
        self.connectdb = ConnectorDB()

    def fn_Ingest_DynamoDB(
        self,
        p_database,           # ชื่อ database/application เช่น 'urbanice'
        p_schema='production', # environment prefix เช่น 'production', 'staging'
        p_option='SCAN',       # 'SCAN' = full scan, 'QUERY' = index query
        p_tablename='',        # ชื่อ DynamoDB table (จะ prefix ด้วย p_schema)
        p_column='',           # ProjectionExpression (เลือก column เฉพาะ)
        p_createdate='createDate',  # attribute name สำหรับ created timestamp
        p_updatedate='updateDate',  # attribute name สำหรับ updated timestamp
        p_backdate=-1,         # จำนวนวันย้อนหลัง
        p_startdate='',        # range load start date
        p_enddate=''           # range load end date
    ):
        """
        ดึงข้อมูลจาก DynamoDB table
        - p_option='SCAN': ใช้ table.scan() พร้อม FilterExpression
        - p_option='QUERY': ใช้ table.query() สำหรับ indexed access
        - ใช้ concurrent.futures สำหรับ parallel segment scan
        Returns:
            pd.DataFrame: ข้อมูลพร้อม partition columns
        """
        logger = prefect.context.get("logger")
        logger.info('Start: fn_Ingest_DynamoDB')
        dynamodb = self.connectdb.fn_ConnectDynamoDB()

        # DynamoDB table name อาจมี schema prefix เช่น 'production-users'
        full_tablename = f"{p_schema}-{p_tablename}" if p_schema else p_tablename
        table = dynamodb.Table(full_tablename)
        p_backdate = int(p_backdate)

        items = []

        # ──────────────────────────────────────────────────────
        # Step 1: สร้าง date filter condition
        # DynamoDB ใช้ boto3.dynamodb.conditions.Attr()
        # Date values ใน DynamoDB มักเป็น ISO8601 string หรือ unix timestamp
        # ──────────────────────────────────────────────────────
        filter_expression = None

        if p_startdate != '' and p_enddate != '':
            # Range load
            filter_expression = (
                Attr(p_updatedate).between(p_startdate, p_enddate) |
                Attr(p_createdate).between(p_startdate, p_enddate)
            )
        elif p_backdate < 0:
            # Incremental: ย้อนหลัง N วัน
            date_threshold = (datetime.now() + timedelta(days=p_backdate)).strftime('%Y-%m-%d')
            filter_expression = (
                Attr(p_updatedate).gte(date_threshold) |
                Attr(p_createdate).gte(date_threshold)
            )

        # ──────────────────────────────────────────────────────
        # Step 2: SCAN หรือ QUERY
        # ──────────────────────────────────────────────────────
        def scan_segment(segment, total_segments):
            """SCAN หนึ่ง segment ของ DynamoDB table (สำหรับ parallel scan)"""
            scan_kwargs = {
                'Segment': segment,
                'TotalSegments': total_segments
            }
            if filter_expression is not None:
                scan_kwargs['FilterExpression'] = filter_expression
            if p_column:
                scan_kwargs['ProjectionExpression'] = p_column

            segment_items = []
            try:
                done = False
                start_key = None
                while not done:
                    if start_key:
                        scan_kwargs['ExclusiveStartKey'] = start_key
                    response = table.scan(**scan_kwargs)
                    segment_items.extend(response.get('Items', []))
                    start_key = response.get('LastEvaluatedKey', None)
                    done = start_key is None
            except ClientError as e:
                logger.error(f"Segment {segment} error: {e}")
            return segment_items

        if p_option == 'SCAN':
            # Parallel scan: ใช้ ThreadPoolExecutor (5 workers)
            total_segments = 5
            with concurrent.futures.ThreadPoolExecutor(max_workers=total_segments) as executor:
                futures = [
                    executor.submit(scan_segment, s, total_segments)
                    for s in range(total_segments)
                ]
                for future in concurrent.futures.as_completed(futures):
                    items.extend(future.result())

        elif p_option == 'QUERY':
            # Query สำหรับ GSI หรือ primary key
            query_kwargs = {}
            if filter_expression is not None:
                query_kwargs['FilterExpression'] = filter_expression
            done = False
            start_key = None
            while not done:
                if start_key:
                    query_kwargs['ExclusiveStartKey'] = start_key
                response = table.scan(**query_kwargs)  # fallback to scan if no KeyCondition
                items.extend(response.get('Items', []))
                start_key = response.get('LastEvaluatedKey', None)
                done = start_key is None

        # ──────────────────────────────────────────────────────
        # Step 3: แปลง items → DataFrame
        # DynamoDB Decimal → float (pandas ไม่รองรับ Decimal)
        # ──────────────────────────────────────────────────────
        if not items:
            return pd.DataFrame()

        from decimal import Decimal
        def convert_decimals(obj):
            """แปลง Decimal → float recursively"""
            if isinstance(obj, Decimal):
                return float(obj)
            elif isinstance(obj, dict):
                return {k: convert_decimals(v) for k, v in obj.items()}
            elif isinstance(obj, list):
                return [convert_decimals(i) for i in obj]
            return obj

        items_converted = [convert_decimals(item) for item in items]
        df = pd.DataFrame(items_converted)

        # ──────────────────────────────────────────────────────
        # Step 4: เพิ่ม partition columns จาก updateDate/createDate
        # ──────────────────────────────────────────────────────
        if not df.empty:
            if p_updatedate in df.columns or p_createdate in df.columns:
                # เลือก date column ที่มีอยู่
                date_col = p_updatedate if p_updatedate in df.columns else p_createdate

                def safe_parse_date(val):
                    try:
                        return dateutil_parse(str(val))
                    except Exception:
                        return None

                df['_parsed_date'] = df[date_col].apply(safe_parse_date)
                df['calendar_year'] = df['_parsed_date'].apply(lambda x: x.year if x else None)
                df['month_no'] = df['_parsed_date'].apply(lambda x: x.month if x else None)
                df['day_of_month'] = df['_parsed_date'].apply(lambda x: x.day if x else None)
                df = df.drop('_parsed_date', axis=1)
            else:
                # ไม่มี date column → ใช้ TODAY()
                df['calendar_year'] = date.today().year
                df['month_no'] = date.today().month
                df['day_of_month'] = date.today().day

        logger.info(f"DynamoDB {full_tablename}: {len(df)} rows")
        return df


# [CLASS] TransformData: แปลง data types, normalize nulls
class TransformData:
    """แปลง DataFrame จาก DynamoDB"""

    def __init__(self):
        pass

    def fn_Transform_To_String(self, p_dataframe: pd.DataFrame):
        """
        แปลง DataFrame จาก DynamoDB
        Input เป็น DataFrame โดยตรง (ไม่ใช่ tuple — DynamoDB ไม่มี INFORMATION_SCHEMA)
        """
        logger = prefect.context.get("logger")
        logger.info('Start: fn_Transform_To_String')
        df_source = p_dataframe

        df = df_source.astype({
            col: str for col in df_source.columns.difference(["calendar_year", "month_no", "day_of_month"])
        })

        df = df.replace('NaT', np.nan)
        df = df.replace('None', np.nan)
        df = df.replace('NaN', np.nan)
        df = df.replace('nan', np.nan)
        df = df.replace('<NA>', np.nan)
        df = df.replace('', np.nan)

        df.columns = df.columns.str.lower()
        return df


# [CLASS] LoadSourceData: เขียน DataFrame ลง GCS (same as Pattern 1)
class LoadSourceData:
    """เขียน DataFrame ลง GCS"""

    def __init__(self):
        pass

    def fn_Load_To_Datalake_GCP(self, p_source_type, p_tablename, p_dataframe: pd.DataFrame):
        """
        เขียน DataFrame ลง GCS partitioned parquet
        Path: gs://{GCP_BUCKET}/{GCP_BUCKET_PARQUET}/{GCP_BUCKET_APPLICATION}/{p_source_type}/{p_tablename}
        """
        logger = prefect.context.get("logger")
        logger.info('Start: fn_Load_To_Datalake_GCP')
        target_path = f"gs://{GCP_BUCKET}/{GCP_BUCKET_PARQUET}/{GCP_BUCKET_APPLICATION}/{p_source_type}/{p_tablename}"
        logger.info(f"Load to: {target_path}")
        try:
            ds.write_dataset(
                pa.Table.from_pandas(p_dataframe), target_path,
                format='parquet', filesystem=GCSFS,
                partitioning_flavor='hive',
                basename_template=str(uuid.uuid4()) + "{i}" + ".parquet",
                partitioning=['calendar_year', 'month_no', 'day_of_month'],
                existing_data_behavior='overwrite_or_ignore',
                max_partitions=100000
            )
        except Exception as e:
            logger.info(f"Error: {e}")


class DataLake:
    def __init__(self):
        pass


# ============================================================
# [SECTION B] tasks_gcp — Prefect Task classes
# ============================================================

datetime_start = str(datetime.today())[0:23]


# [TASK CLASS] Extract: Prefect Task สำหรับ extract ข้อมูลจาก DynamoDB
class Extract(Task):
    """Prefect Task — wraps ExtractSourceData.fn_Ingest_DynamoDB"""

    def run(
        self,
        p_schema='production',
        p_database='urbanice',
        p_tablename='',
        p_column='',
        p_option='SCAN',
        p_createdate='createDate',
        p_updatedate='updateDate',
        p_backdate=-1,
        p_startdate='',
        p_enddate=''
    ):
        """ดึงข้อมูลจาก DynamoDB"""
        extracted = ExtractSourceData()
        logger = prefect.context.get("logger")
        df = pd.DataFrame()

        try:
            logger.info("Start: fn_Ingest_DynamoDB")
            df = extracted.fn_Ingest_DynamoDB(
                p_database, p_schema, p_option, p_tablename, p_column,
                p_createdate, p_updatedate, p_backdate, p_startdate, p_enddate
            )
            logger.info(f"Extract: {p_database} table: {p_tablename}")
            if not df.empty:
                logger.info('Rows: ' + str(len(df)) + ' , Columns: ' + str(df.shape[1]))
                logger.info(pd.concat([df.iloc[:1], df.tail(1)]))

        except Exception as e:
            logger.error("Error: " + str(e))

        return df


# [TASK CLASS] Transform: Prefect Task สำหรับ transform data
class Transform(Task):
    """Prefect Task — wraps TransformData.fn_Transform_To_String"""

    def run(self, p_dataframe=pd.DataFrame()):
        logger = prefect.context.get("logger")
        transformed = TransformData()
        try:
            df = transformed.fn_Transform_To_String(p_dataframe=p_dataframe)
            if not df.empty:
                logger.info('Rows: ' + str(len(df)) + ' , Columns: ' + str(df.shape[1]))
        except Exception as e:
            logger.error("Error: " + str(e))
        return df


# [TASK CLASS] Load: Prefect Task สำหรับ load data ไป GCS
class Load(Task):
    """Prefect Task — wraps LoadSourceData.fn_Load_To_Datalake_GCP"""

    def run(self, p_source_type, p_tablename, p_dataframe: pd.DataFrame):
        logger = prefect.context.get("logger")
        loaded = LoadSourceData()
        try:
            if not p_dataframe.empty:
                logger.info('Rows: ' + str(len(p_dataframe)) + ' , Columns: ' + str(p_dataframe.shape[1]))
            message = loaded.fn_Load_To_Datalake_GCP(p_source_type, p_tablename, p_dataframe)
        except Exception as e:
            logger.error("Error: " + str(e))
        return message
