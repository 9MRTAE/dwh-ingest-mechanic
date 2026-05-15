# ============================================================
# PATTERN 5: Google Analytics 4 API → GCS (Hive-partitioned Parquet)
# ============================================================
# REPOS USING THIS PATTERN (3 repos):
#   service_34, service_35, service_36
#
# WHAT MAKES THIS PATTERN DISTINCT:
#   - Source: Google Analytics 4 Data API (via gapandas4 library)
#   - No database — calls GA4 RunReportRequest / RunRealtimeReportRequest
#   - Credentials: GA_CREDENTIALS JSON fetched from AWS Secrets Manager
#     (stored in self.aws_secret["GA_CREDENTIALS"]) → written to local file
#   - Supports two report types: 'report' (historical) and 'realtime'
#   - Date loop: for each day in range, makes separate API call per day
#   - No bit/int type handling (df is returned directly, not as tuple)
#   - Transform: simplified — no INFORMATION_SCHEMA, just str conversion + null normalize
#
# VARYING PARAMETERS PER REPO:
# +------------------------+------------------------+------------------------------------+
# | Repo                   | Load method            | GA property IDs / Load target      |
# +------------------------+------------------------+------------------------------------+
# | service_34        | fn_Load_To_Datalake_GCP| GCS (standard GCP_BUCKET path)     |
# |                        | fn_Load_To_Datalake_AWS| S3 (legacy)                        |
# | service_35| fn_Load_To_Datalake    | S3 via PYARROW_S3 (older pattern)  |
# | service_36    | fn_Load_To_Datalake_GCP| GCS (standard GCP_BUCKET path)     |
# |                        | fn_Load_To_Datalake_AWS| S3 (legacy)                        |
# +------------------------+------------------------+------------------------------------+
#
# GCS PATH FORMAT (different from other patterns — includes property_type/source layers):
#   gs://{S3_BUCKET_LAKE}/{S3_BUCKET_PARQUET}/{S3_BUCKET_APPLICATION}/
#        {p_property_type}/{p_source_type}/{p_source_name}/{p_tablename}/
# ============================================================

import prefect
from prefect import Task

import pandas as pd
import numpy as np
from datetime import timedelta, date, datetime

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

import gapandas4 as gp
from google.analytics.data_v1beta.types import MinuteRange

import json
import uuid
import sys

sys.path.append('./')
from config import *


# ============================================================
# [SECTION A] main_components — คลาสหลักสำหรับ ETL logic (Google Analytics)
# ============================================================

# [CLASS] ConnectorDB: placeholder (GA4 ไม่ใช้ DB connection)
class ConnectorDB:
    """GA4 ไม่มี database connection — placeholder class"""
    def __init__(self):
        pass


# [CLASS] ExtractSourceData: ดึงข้อมูลจาก GA4 API
class ExtractSourceData:
    """ดึงข้อมูลจาก Google Analytics 4 Data API ผ่าน gapandas4"""

    def __init__(self):
        # credentials ดึงจาก AWS Secrets Manager (ผ่าน AWS_SECRET task จาก config)
        self.aws_secret = AWS_SECRET.run()

    def fn_Get_Source_GA(
        self,
        p_property_id='',          # GA4 property ID เช่น '123456789'
        p_dimensions=[],           # list ของ dimension names เช่น ['date', 'sessionSource']
        p_metrics=[],              # list ของ metric names เช่น ['sessions', 'users']
        p_minutes_range=[],        # สำหรับ realtime report: [[name, start_minutes, end_minutes]]
        p_startdate="",            # 'YYYY-MM-DD' หรือ '' (default = yesterday)
        p_enddate="",              # 'YYYY-MM-DD' หรือ '' (default = yesterday)
        p_report_type="report"     # 'report' หรือ 'realtime'
    ):
        """
        ดึงข้อมูลจาก GA4 API
        - Credentials: JSON ดึงจาก AWS Secrets Manager แล้วเขียนเป็น local file
        - report type 'report': loop แต่ละวันใน date range → concat DataFrame
        - report type 'realtime': ดึงข้อมูล real-time ตาม minute range
        - เพิ่ม partition columns: calendar_year, month_no, day_of_month
        Returns:
            pd.DataFrame: ข้อมูลจาก GA4 พร้อม partition columns
        """
        logger = prefect.context.get("logger")

        # ──────────────────────────────────────────────────────
        # Step 1: เตรียม GA4 credentials จาก AWS Secrets Manager
        # ──────────────────────────────────────────────────────
        json_content = json.loads(self.aws_secret["GA_CREDENTIALS"])
        with open("ga-credentials.json", 'w') as f:
            f.write(json.dumps(json_content, indent=4))
        service_account = './ga-credentials.json'

        # ──────────────────────────────────────────────────────
        # Step 2: กำหนด default date range
        # ──────────────────────────────────────────────────────
        v_Today = datetime.today()
        v_Yesterday = v_Today + timedelta(hours=7, days=-1)

        # master data (full load): startdate = '1900-01-01' → enddate = yesterday
        if p_startdate == "1900-01-01 00:00:00.000000":
            p_enddate = str(v_Yesterday)

        if p_startdate == "" and p_enddate == "":
            p_startdate = str(v_Yesterday)
            p_enddate = str(v_Yesterday)
        else:
            p_startdate = p_startdate + " 00:00:00.000000"
            p_enddate = p_enddate + " 00:00:00.000000"

        p_startdate = datetime.strptime(p_startdate, '%Y-%m-%d %H:%M:%S.%f').date()
        p_enddate = datetime.strptime(p_enddate, '%Y-%m-%d %H:%M:%S.%f').date()

        # ──────────────────────────────────────────────────────
        # Step 3: สร้าง GA4 API request
        # ──────────────────────────────────────────────────────
        list_dimensions = [gp.Dimension(name=x) for x in p_dimensions]
        list_report_data = []
        df = pd.DataFrame()

        if p_report_type == 'report':
            list_metrics = [gp.Metric(name=x) for x in p_metrics]

            if str(p_startdate) == '1900-01-01 00:00:00.000000':
                # Full load: ดึงครั้งเดียว (full date range)
                report_request = gp.RunReportRequest(
                    property=f"properties/{p_property_id}",
                    dimensions=list_dimensions,
                    metrics=list_metrics,
                    date_ranges=[gp.DateRange(start_date=str(p_startdate), end_date=str(p_enddate))]
                )
                df = gp.query(service_account, report_request, report_type=p_report_type)
                list_report_data.append(df)
            else:
                # Incremental: loop ทีละวัน เพื่อให้ได้ daily granularity
                for n in range(int((p_enddate - p_startdate).days) + 1):
                    daterange = str(p_startdate + timedelta(n))
                    logger.info(daterange)
                    report_request = gp.RunReportRequest(
                        property=f"properties/{p_property_id}",
                        dimensions=list_dimensions,
                        metrics=list_metrics,
                        date_ranges=[gp.DateRange(start_date=daterange, end_date=daterange)]
                    )
                    df = gp.query(service_account, report_request, report_type=p_report_type)
                    list_report_data.append(df)

            df = pd.concat(list_report_data, ignore_index=True)

        elif p_report_type == 'realtime':
            # Realtime report: ใช้ MinuteRange แทน DateRange
            list_minutes_range = [
                MinuteRange(name=x[0], start_minutes_ago=x[1], end_minutes_ago=x[2])
                for x in p_minutes_range
            ]
            report_request = gp.RunRealtimeReportRequest(
                property=f"properties/{p_property_id}",
                dimensions=list_dimensions,
                metrics=[gp.Metric(name="activeUsers")],
                minute_ranges=list_minutes_range
            )
            df = gp.query(service_account, report_request, report_type=p_report_type)

        # ──────────────────────────────────────────────────────
        # Step 4: เพิ่ม partition columns
        # ──────────────────────────────────────────────────────
        df['lake_createdate'] = pd.to_datetime('today').date()

        if str(p_startdate) == '1900-01-01 00:00:00.000000':
            # Full load → ใช้ enddate เป็น partition
            df['calendar_year'] = int(str(p_enddate)[0:4])
            df['month_no'] = int(str(p_enddate)[5:7])
            df['day_of_month'] = int(str(p_enddate)[8:10])
        else:
            # Incremental → ใช้ 'date' column จาก GA4
            df['calendar_year'] = pd.to_datetime(df['date']).dt.year
            df['month_no'] = pd.to_datetime(df['date']).dt.month
            df['day_of_month'] = pd.to_datetime(df['date']).dt.day

        df.columns = df.columns.str.lower()
        df = df.sort_values(['calendar_year', 'month_no', 'day_of_month'], ascending=[True, True, True])

        return df


# [CLASS] TransformData: แปลง data types (simplified — ไม่มี INFORMATION_SCHEMA)
class TransformData:
    """แปลง DataFrame จาก GA4 (ไม่มี bit/int type handling)"""

    def __init__(self):
        pass

    def fn_Transform_To_String(self, p_dataframe: pd.DataFrame):
        """
        แปลง DataFrame จาก GA4
        Input เป็น DataFrame โดยตรง (ไม่ใช่ tuple)
        """
        logger = prefect.context.get("logger")
        logger.info('Start: fn_Transform_To_String')

        df_source = p_dataframe  # GA4 ส่ง DataFrame โดยตรง ไม่ใช่ tuple

        df = df_source.astype({
            col: str for col in df_source.columns.difference(["calendar_year", "month_no", "day_of_month"])
        })

        df = df.replace('NaT', np.nan)
        df = df.replace('None', np.nan)
        df = df.replace('NaN', np.nan)
        df = df.replace('nan', np.nan)
        df = df.replace('<NA>', np.nan)

        return df


# [CLASS] LoadSourceData: เขียน DataFrame ลง GCS หรือ S3
class LoadSourceData:
    """เขียน DataFrame ลง GCS (หรือ S3 สำหรับ legacy)"""

    def __init__(self):
        pass

    def fn_Load_To_Datalake_GCP(
        self,
        p_property_type,   # เช่น 'web', 'mobile'
        p_source_type,     # เช่น 'ga4'
        p_source_name,     # เช่น 'your_app_name'
        p_tablename,       # เช่น 'sessions', 'users'
        p_dataframe: pd.DataFrame
    ):
        """
        เขียน DataFrame ลง GCS
        Path format (ต่างจาก Pattern 1 — มี hierarchy เพิ่ม):
          gs://{S3_BUCKET_LAKE}/{S3_BUCKET_PARQUET}/{S3_BUCKET_APPLICATION}/
               {p_property_type}/{p_source_type}/{p_source_name}/{p_tablename}/
        """
        logger = prefect.context.get("logger")
        logger.info('Start: fn_Load_To_Datalake_GCP')

        target_path = ('gs://' + S3_BUCKET_LAKE + '/' + S3_BUCKET_PARQUET + '/' +
                       S3_BUCKET_APPLICATION + '/' + p_property_type + '/' +
                       p_source_type + '/' + p_source_name + '/' + p_tablename + '/')
        logger.info(f"Load to: {target_path}")

        try:
            ds.write_dataset(
                pa.Table.from_pandas(p_dataframe), target_path,
                format='parquet', filesystem=GCSFS,
                partitioning_flavor='hive',
                basename_template=str(uuid.uuid4()) + "{i}" + ".parquet",
                partitioning=['calendar_year', 'month_no', 'day_of_month'],
                existing_data_behavior='overwrite_or_ignore'
            )
        except Exception as e:
            logger.info(f"Error: {e}")

    def fn_Load_To_Datalake_AWS(
        self,
        p_property_type, p_source_type, p_source_name, p_tablename,
        p_dataframe: pd.DataFrame
    ):
        """
        Legacy: เขียน DataFrame ลง AWS S3 (ใช้ PYARROW_S3 filesystem)
        Path: {S3_BUCKET_LAKE}/{S3_BUCKET_PARQUET}/{S3_BUCKET_APPLICATION}/...
        existing_data_behavior: 'delete_matching' (ต่างจาก GCS ที่ใช้ overwrite_or_ignore)
        """
        if not p_dataframe.empty:
            target_s3 = (S3_BUCKET_LAKE + '/' + S3_BUCKET_PARQUET + '/' +
                         S3_BUCKET_APPLICATION + '/' + p_property_type + '/' +
                         p_source_type + '/' + p_source_name + '/' + p_tablename + '/')
            ds.write_dataset(
                pa.Table.from_pandas(p_dataframe), target_s3,
                format='parquet', filesystem=PYARROW_S3,
                partitioning=['calendar_year', 'month_no', 'day_of_month'],
                partitioning_flavor='hive',
                basename_template=str(uuid.uuid4()) + '{i}' + '.parquet',
                existing_data_behavior='delete_matching'
            )


class DataLake:
    def __init__(self):
        self.aws_secret = AWS_SECRET.run()


# ============================================================
# [SECTION B] tasks_gcp — Prefect Task classes
# ============================================================

datetime_start = str(datetime.today())[0:23]


# [TASK CLASS] Extract: Prefect Task สำหรับ extract ข้อมูลจาก GA4
class Extract(Task):
    """Prefect Task — wraps ExtractSourceData.fn_Get_Source_GA"""

    def run(
        self,
        p_property_id='',
        p_dimensions=[],
        p_metrics=[],
        p_minutes_range=[],
        p_startdate="",
        p_enddate="",
        p_report_type="report",
        **kwargs
    ):
        """ดึงข้อมูลจาก GA4 API"""
        extracted = ExtractSourceData()
        logger = prefect.context.get("logger")

        try:
            df = extracted.fn_Get_Source_GA(
                p_property_id=p_property_id,
                p_dimensions=p_dimensions,
                p_metrics=p_metrics,
                p_minutes_range=p_minutes_range,
                p_startdate=p_startdate,
                p_enddate=p_enddate,
                p_report_type=p_report_type
            )
            logger.info("Extract data source GA")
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
        logger.info("Transform data")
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

    def run(self, p_property_type, p_source_type, p_source_name, p_tablename, p_dataframe: pd.DataFrame):
        """
        Load GA4 data to GCS
        หมายเหตุ: signature ต่างจาก Pattern 1/2/3 — มี p_property_type และ p_source_name เพิ่ม
        """
        logger = prefect.context.get("logger")
        loaded = LoadSourceData()
        try:
            if not p_dataframe.empty:
                logger.info('Rows: ' + str(len(p_dataframe)) + ' , Columns: ' + str(p_dataframe.shape[1]))
            message = loaded.fn_Load_To_Datalake_GCP(
                p_property_type, p_source_type, p_source_name, p_tablename, p_dataframe
            )
        except Exception as e:
            logger.error("Error: " + str(e))
        return message
