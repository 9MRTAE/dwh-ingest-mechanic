# ============================================================
# PATTERN 9: GCS gzip Parquet / GCP Cloud Logging → GCS
# ============================================================
# REPOS USING THIS PATTERN (2 repos):
#   service_39, service_40
#
# WHAT MAKES THIS PATTERN DISTINCT:
#   - Source is NOT a traditional database — data comes from:
#     a) service_39: Parquet files in gzip format stored in GCS
#        (Jitsu event tracking pixel data)
#     b) service_40: GCP Cloud Logging REST API (multi-project async fetch)
#   - No SQL queries — uses GCS file listing + gzip/parquet reading
#   - service_39: uses concurrent file reading + date-based filtering
#   - service_40: async HTTP (aiohttp) calls to GCP Logging API across multiple projects
#                  groups by hour (not day) → extra partition key: hour_of_day
#   - Transform + Load done inline in the single ETL task (not separate tasks)
#
# SUB-PATTERN A: service_39 (GCS gzip Parquet reader)
#   - Read gzip Parquet from GCS → filter by target date → transform → load
#   - Single ETL task class combining E+T+L
#   - Partition keys: calendar_year / month_no / day_of_month (standard)
#
# SUB-PATTERN B: service_40 (GCP Cloud Logging async multi-project)
#   - Async HTTP to https://logging.googleapis.com/v2/entries:list
#   - Filter: timestamp range, resource.type, cluster_name, namespace_name, container_name
#   - Summarize logs by resource fields → pivot severity × resource
#   - Extra partition key: hour_of_day (granularity = hourly not daily)
#   - Load: explicit delete per partition before write
#
# GCS PATH:
#   service_39: gs://{GCP_BUCKET}/{GCP_BUCKET_PARQUET}/{GCP_BUCKET_APPLICATION}/{application}/
#   service_40:   gs://{GCP_BUCKET}/{GCP_BUCKET_PARQUET}/{GCP_BUCKET_APPLICATION}/{p_source_type}
#                  partitioned by calendar_year/month_no/day_of_month/hour_of_day
# ============================================================

import prefect
from prefect import Task

import pandas as pd
import numpy as np
import gzip
from datetime import timedelta, date, datetime

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

import uuid
import sys
import re
from concurrent.futures import ThreadPoolExecutor, as_completed

sys.path.append('./')
from config import *


# ============================================================
# [SECTION A] SUB-PATTERN A: service_39 — GCS gzip Parquet reader
# ============================================================

# [CLASS] TrackingPixelExtract: อ่าน gzip Parquet จาก GCS
class TrackingPixelConnector:
    """อ่านไฟล์ gzip Parquet จาก GCS (Jitsu tracking pixel events)"""

    def __init__(self):
        pass

    def fn_Read_Zip_Files_GCP(files_ls, max_workers=20):
        """
        อ่าน gzip Parquet files จาก GCS แบบ concurrent
        Args:
            files_ls: list ของ GCS blob objects ที่ลงท้ายด้วย .gz
            max_workers (int): จำนวน concurrent threads
        Returns:
            pd.DataFrame: ข้อมูลจากทุก .gz files พร้อม partition columns
        """
        import gcsfs
        logger = prefect.context.get("logger")
        fs = gcsfs.GCSFileSystem()

        def read_one_file(file_gz):
            """อ่าน .gz file เดียว → DataFrame"""
            try:
                with fs.open(f"{GCP_BUCKET}/{file_gz.name}", "rb") as f:
                    with gzip.open(f, "rb") as gz:
                        df = pq.read_table(gz).to_pandas()
                        df['calendar_year'] = df['_timestamp'].dt.year
                        df['month_no'] = df['_timestamp'].dt.month
                        df['day_of_month'] = df['_timestamp'].dt.day
                        return df
            except Exception as e:
                logger.error(f"Error reading {file_gz.name}: {e}")
                return pd.DataFrame()

        gz_files = [f for f in files_ls if f.name.endswith('.gz')]
        dfs = []
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = {executor.submit(read_one_file, f): f for f in gz_files}
            for future in as_completed(futures):
                df = future.result()
                if not df.empty:
                    dfs.append(df)

        if not dfs:
            return pd.DataFrame()

        return pd.concat(dfs, ignore_index=True).reset_index(drop=True)


class TrackingPixelExtractSourceData:
    """ดึงข้อมูล Jitsu Tracking Pixel จาก GCS"""

    def __init__(self):
        pass

    def fn_Ingest_Jitsu_Tracking_Pixel_GCP_TEST(
        self,
        application,      # application name เช่น 'your_app_name'
        p_table,          # event table name เช่น 'pageview'
        p_startdate,      # เวลาเริ่มต้น เช่น '2024-01-01T23:5'
        p_targetdate,     # วันที่ต้องการ เช่น '2024-01-02'
        p_enddate,        # เวลาสิ้นสุด เช่น '2024-01-03T00:0'
        p_backdate='-1'   # '-1' = incremental
    ):
        """
        อ่าน gzip Parquet files จาก GCS และ filter ตาม date
        GCS path: gs://{GCP_BUCKET}/<path_to_gz_files>
        Steps:
          1. list GCS blobs ที่ match path pattern
          2. อ่านด้วย concurrent threads
          3. filter DataFrame ตาม p_targetdate
        Returns:
            pd.DataFrame
        """
        logger = prefect.context.get("logger")
        import gcsfs
        from google.cloud import storage

        df_filter = pd.DataFrame()
        gcp_client = storage.Client(project=GCP_PROJECT, credentials=CREDENTIAL)
        bucket = gcp_client.bucket(GCP_BUCKET)

        # list blobs ใน path ของ application/table
        blob_prefix = f"tracking/{application}/{p_table}/"
        blobs = list(bucket.list_blobs(prefix=blob_prefix))
        gz_blobs = [b for b in blobs if b.name.endswith('.gz')]

        logger.info(f"Found {len(gz_blobs)} .gz files for {application}/{p_table}")

        df = TrackingPixelConnector.fn_Read_Zip_Files_GCP(gz_blobs)

        if not df.empty and p_backdate == '-1':
            # filter เฉพาะ target date
            target = pd.to_datetime(p_targetdate).date()
            df_filter = df[df['day_of_month'] == target.day]
            df_filter = df_filter[df_filter['month_no'] == target.month]
            df_filter = df_filter[df_filter['calendar_year'] == target.year]

        return df_filter


class TrackingPixelLoadSourceData:
    """เขียน DataFrame ลง GCS (tracking pixel path)"""

    def __init__(self):
        pass

    def fn_Load_To_Datalake(self, application, p_dataframe: pd.DataFrame):
        """
        เขียน DataFrame ลง GCS
        Path: gs://{GCP_BUCKET}/{GCP_BUCKET_PARQUET}/{GCP_BUCKET_APPLICATION}/{application}/
        """
        logger = prefect.context.get("logger")
        logger.info('Start: fn_Load_To_Datalake')
        target_path = f"gs://{GCP_BUCKET}/{GCP_BUCKET_PARQUET}/{GCP_BUCKET_APPLICATION}/{application}/"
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


# ============================================================
# [SECTION B] SUB-PATTERN B: service_40 — GCP Cloud Logging async
# ============================================================

class GCPLogsExtractSourceData:
    """ดึง log entries จาก GCP Cloud Logging API แบบ async multi-project"""

    def __init__(self):
        pass

    def fn_Ingest_GoogleCloud(self, p_resource_type, p_cluster_name, p_namespace_name, p_container_name):
        """
        ดึง log entries จาก GCP Cloud Logging REST API
        - time range: 2 ชั่วโมงล่าสุด (UTC now - 2hr ถึง now - 1hr)
        - multi-project: loop ผ่าน PROJECT_IDS list จาก config
        - concurrent: asyncio + aiohttp (10 concurrent connections)
        - filter: resource.type, cluster_name, namespace_name, container_name
        Config variables:
            PROJECT_IDS: list ของ GCP project IDs
            CREDENTIAL: GCP service account credentials
            MAX_LOGS_PER_PROJECT: limit จำนวน log ต่อ project
        Returns:
            pd.DataFrame: log entries พร้อม partition columns (year/month/day/hour)
        """
        import asyncio
        import aiohttp
        import nest_asyncio
        from google.auth.transport.requests import Request
        nest_asyncio.apply()

        logger = prefect.context.get("logger")
        logger.info('Start: fn_Ingest_GoogleCloud')
        df_final = pd.DataFrame()

        try:
            now = datetime.utcnow().replace(minute=0, second=0, microsecond=0)
            start_rfc3339 = (now - timedelta(hours=2)).isoformat("T") + "Z"
            end_rfc3339 = (now - timedelta(hours=1)).isoformat("T") + "Z"

            # สร้าง log filter
            LOG_FILTER = f'timestamp > "{start_rfc3339}" AND timestamp < "{end_rfc3339}" AND resource.labels.location = "asia-southeast1-a"'
            if p_resource_type:
                LOG_FILTER += f' AND resource.type = "{p_resource_type}"'
            if p_cluster_name:
                LOG_FILTER += f' AND resource.labels.cluster_name = "{p_cluster_name}"'
            if p_namespace_name:
                LOG_FILTER += f' AND resource.labels.namespace_name = "{p_namespace_name}"'
            if p_container_name:
                LOG_FILTER += f' AND resource.labels.container_name = "{p_container_name}"'

            logger.info(f"LOG_FILTER: {LOG_FILTER}")

            async def fetch_logs(session, token, project_id, semaphore):
                """ดึง logs จาก project เดียว (async)"""
                url = "https://logging.googleapis.com/v2/entries:list"
                headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
                payload = {
                    "resourceNames": [f"projects/{project_id}"],
                    "filter": LOG_FILTER,
                    "orderBy": "timestamp desc",
                    "pageSize": 1000,
                }
                logs = []
                next_page_token = None
                async with semaphore:
                    while True:
                        if next_page_token:
                            payload["pageToken"] = next_page_token
                        try:
                            async with session.post(url, json=payload, headers=headers) as response:
                                if response.status != 200:
                                    logger.warning(f"Failed {project_id}: {response.status}")
                                    break
                                resp_json = await response.json()
                                entries = resp_json.get("entries", [])
                                for entry in entries:
                                    logs.append({
                                        "project_id": project_id,
                                        "timestamp": entry.get("timestamp"),
                                        "severity": entry.get("severity"),
                                        "log_name": entry.get("logName"),
                                        "resource_type": entry.get("resource", {}).get("type"),
                                        "resource_labels": entry.get("resource", {}).get("labels", {}),
                                        "labels": entry.get("labels", {}),
                                        "text_payload": entry.get("textPayload"),
                                        "json_payload": entry.get("jsonPayload"),
                                    })
                                next_page_token = resp_json.get("nextPageToken")
                                if not next_page_token or len(logs) >= MAX_LOGS_PER_PROJECT:
                                    break
                        except Exception as e:
                            logger.error(f"Error {project_id}: {e}")
                            break
                return logs

            async def get_logs_from_all_projects():
                """รัน async fetch สำหรับทุก project"""
                creds = CREDENTIAL.with_scopes(["https://www.googleapis.com/auth/cloud-platform"])
                creds.refresh(Request())
                token = creds.token
                semaphore = asyncio.Semaphore(10)
                timeout = aiohttp.ClientTimeout(total=60)
                async with aiohttp.ClientSession(timeout=timeout) as session:
                    tasks = [asyncio.create_task(fetch_logs(session, token, pid, semaphore))
                             for pid in PROJECT_IDS]
                    results = await asyncio.gather(*tasks)
                    return [log for project_logs in results for log in project_logs]

            all_logs = asyncio.run(get_logs_from_all_projects())
            if not all_logs:
                logger.info("No logs found")
                return pd.DataFrame()

            df_final = pd.DataFrame(all_logs)
            df_final["json_payload"] = df_final["json_payload"].astype(str)
            df_final["timestamp"] = pd.to_datetime(df_final["timestamp"], errors="coerce")
            df_final["timestamp"] = df_final["timestamp"].dt.tz_localize(None)
            df_final = df_final.dropna(subset=["timestamp"])

            # partition columns (รวม hour_of_day ต่างจาก Pattern อื่น)
            df_final["calendar_year"] = df_final["timestamp"].dt.year
            df_final["month_no"] = df_final["timestamp"].dt.month
            df_final["day_of_month"] = df_final["timestamp"].dt.day
            df_final["hour_of_day"] = df_final["timestamp"].dt.hour
            df_final["hour"] = df_final["timestamp"].dt.floor("h")

        except Exception as e:
            logger.error(f"Error: {e}")

        return df_final

    def summarize_logs_by_resource_fields(self, df):
        """
        สรุป log counts ตาม resource fields + severity
        Output: pivot table ที่มี severity columns (DEBUG/INFO/WARNING/ERROR/CRITICAL)
        """
        def safe_get(d, key):
            return d.get(key) if isinstance(d, dict) else None

        df["cluster_name"] = df["resource_labels"].apply(lambda x: safe_get(x, "cluster_name")).fillna("-")
        df["namespace_name"] = df["resource_labels"].apply(lambda x: safe_get(x, "namespace_name")).fillna("-")
        df["container_name"] = df["resource_labels"].apply(lambda x: safe_get(x, "container_name")).fillna("-")
        df["severity"] = df["severity"].fillna("NA")

        grouped = (
            df.groupby(["hour", "calendar_year", "month_no", "day_of_month", "hour_of_day",
                        "resource_type", "cluster_name", "namespace_name", "container_name", "severity"])
            .size().reset_index(name="log_count")
        )

        summary_pivot = grouped.pivot_table(
            index=["hour", "calendar_year", "month_no", "day_of_month", "hour_of_day",
                   "resource_type", "cluster_name", "namespace_name", "container_name"],
            columns="severity",
            values="log_count",
            fill_value=0
        ).reset_index()

        severity_cols = [col for col in summary_pivot.columns
                         if col not in ["hour", "calendar_year", "month_no", "day_of_month",
                                        "hour_of_day", "resource_type", "cluster_name",
                                        "namespace_name", "container_name"]]
        summary_pivot["TOTAL"] = summary_pivot[severity_cols].sum(axis=1)
        return summary_pivot


class GCPLogsLoadSourceData:
    """เขียน GCP Logs DataFrame ลง GCS — partitioned by hour_of_day"""

    def __init__(self):
        pass

    def clean_partition_path(fs, path):
        """ลบ partition path ก่อน write"""
        if fs.exists(path):
            files = fs.ls(path, detail=False)
            for f in files:
                fs.rm(f, recursive=True)

    def fn_Load_To_Datalake_GCP(self, p_source_type, p_dataframe: pd.DataFrame):
        """
        เขียน GCP Logs ลง GCS
        Partition keys: calendar_year / month_no / day_of_month / hour_of_day
        (เพิ่ม hour_of_day ต่างจาก Pattern อื่น — GCP Logs granularity เป็น hourly)
        """
        logger = prefect.context.get("logger")
        logger.info('Start: fn_Load_To_Datalake_GCP')
        target_path = f"gs://{GCP_BUCKET}/{GCP_BUCKET_PARQUET}/{GCP_BUCKET_APPLICATION}/{p_source_type}"
        logger.info(f"Load to: {target_path}")

        try:
            # ลบ partition เก่า (hourly granularity)
            group_keys = ['calendar_year', 'month_no', 'day_of_month', 'hour_of_day']
            for keys, group_df in p_dataframe.groupby(group_keys):
                year, month, day, hour = keys
                partition_path = (f"{target_path}/calendar_year={year}"
                                  f"/month_no={month}/day_of_month={day}/hour={hour}")
                GCPLogsLoadSourceData.clean_partition_path(GCSFS, partition_path)

            ds.write_dataset(
                pa.Table.from_pandas(p_dataframe), target_path,
                format='parquet', filesystem=GCSFS,
                partitioning_flavor='hive',
                basename_template=str(uuid.uuid4()) + "{i}" + ".parquet",
                # extra partition: hour_of_day
                partitioning=['calendar_year', 'month_no', 'day_of_month', 'hour_of_day'],
                existing_data_behavior='overwrite_or_ignore',
                max_partitions=100000
            )
        except Exception as e:
            logger.info(f"Error: {e}")


# ============================================================
# [SECTION C] tasks_gcp — Prefect Task classes
# ============================================================

datetime_start = str(datetime.today())[0:23]


# [TASK CLASS] ETL (service_39): combined Extract+Transform+Load task
class ETL(Task):
    """
    Prefect Task — GCS gzip Parquet reader pattern
    รวม Extract+Transform+Load ในรอบเดียว (ต่างจาก Pattern อื่น)
    Loop ผ่านทุกวันใน backdate range → ดึงข้อมูล → transform → load
    """

    def run(self, application, p_table, p_backdate):
        """
        Args:
            application (str): application name เช่น 'your_app_name'
            p_table (str): event table เช่น 'pageview'
            p_backdate (int/str): จำนวนวันย้อนหลัง เช่น -7
        """
        extracted = TrackingPixelExtractSourceData()
        logger = prefect.context.get("logger")

        try:
            days_back = int(p_backdate)
            start_date = datetime.today() + timedelta(days=days_back - 1)
            end_date = datetime.today()

            logger.info(f'p_backdate: {p_backdate}')
            logger.info(f'start_date: {start_date} : end_date: {end_date}')

            # loop ทีละวัน
            for i in range((end_date - start_date).days + 1):
                target_date = start_date + timedelta(days=i)
                date_id = target_date.strftime("%Y-%m-%d")
                logger.info(f'Processing day: {date_id}')

                target = pd.to_datetime(date_id).date()
                st_date = target - timedelta(days=1)
                en_date = target + timedelta(days=1)

                JOB_STARTDATE = f'{st_date.year}-{st_date.month:02d}-{st_date.day:02d}T23:5'
                JOB_TARGETDATE = f'{target.year}-{target.month:02d}-{target.day:02d}'
                JOB_ENDDATE = f'{en_date.year}-{en_date.month:02d}-{en_date.day:02d}T00:0'

                df = extracted.fn_Ingest_Jitsu_Tracking_Pixel_GCP_TEST(
                    application, p_table,
                    p_startdate=JOB_STARTDATE,
                    p_targetdate=JOB_TARGETDATE,
                    p_enddate=JOB_ENDDATE,
                    p_backdate='-1'
                )

                if not df.empty:
                    # Transform inline
                    df_source = df.astype({
                        col: str for col in df.columns.difference(["calendar_year", "month_no", "day_of_month"])
                    })
                    df_source = df_source.replace({'NaT': np.nan, 'None': np.nan, 'NaN': np.nan,
                                                   'nan': np.nan, '<NA>': np.nan, '': np.nan})
                    df_source.columns = df_source.columns.str.lower()

                    # Load inline
                    TrackingPixelLoadSourceData().fn_Load_To_Datalake(application, df_source)
                    logger.info(f'Rows: {len(df_source)} , Application: {application}')

        except Exception as e:
            logger.error("Error: " + str(e))


# [TASK CLASS] Extract (service_40): ดึง GCP Logs
class ExtractGCPLogs(Task):
    """Prefect Task — ดึง GCP Cloud Logging entries"""

    def run(self, p_resource_type, p_cluster_name, p_namespace_name, p_container_name):
        extracted = GCPLogsExtractSourceData()
        logger = prefect.context.get("logger")
        df = pd.DataFrame()
        try:
            df = extracted.fn_Ingest_GoogleCloud(
                p_resource_type, p_cluster_name, p_namespace_name, p_container_name
            )
            if not df.empty:
                logger.info('Rows: ' + str(len(df)) + ' , Columns: ' + str(df.shape[1]))
        except Exception as e:
            logger.error("Error: " + str(e))
        return df


# [TASK CLASS] Load (service_40): เขียน GCP Logs ลง GCS
class LoadGCPLogs(Task):
    """Prefect Task — เขียน GCP Logs ลง GCS พร้อม hourly partitioning"""

    def run(self, p_source_type, p_dataframe: pd.DataFrame):
        logger = prefect.context.get("logger")
        loaded = GCPLogsLoadSourceData()
        try:
            if not p_dataframe.empty:
                logger.info('Rows: ' + str(len(p_dataframe)) + ' , Columns: ' + str(p_dataframe.shape[1]))
            message = loaded.fn_Load_To_Datalake_GCP(p_source_type, p_dataframe)
        except Exception as e:
            logger.error("Error: " + str(e))
        return message
