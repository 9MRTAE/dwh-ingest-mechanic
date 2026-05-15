# ============================================================
# PATTERN 7: AWS S3 Cost (ZIP/CSV) → GCS Parquet
# ============================================================
# REPOS USING THIS PATTERN (1 repo):
#   service_39b
#
# WHAT MAKES THIS PATTERN DISTINCT:
#   - Source: AWS S3 bucket containing Cost/Usage ZIP files with CSV inside
#   - 3-step pipeline: Copy S3→GCS → Extract ZIP/CSV → Write Parquet to GCS
#   - boto3 for AWS S3 access, google.cloud.storage for GCS upload
#   - Extra partition key: linkedaccountid (in addition to year/month/day)
#   - LoadSourceData cleans existing partitions before writing (explicit delete)
#   - CopySourceData class: copies raw files from S3 to GCS (optional step 1)
#   - Alternate extract: fn_Ingest_AWS (direct from S3) vs fn_Ingest_CSV (from GCS copy)
#   - Date filter: configurable via JOB_BACKDATE from config_flows
#
# PIPELINE STEPS:
#   Step 1 (CopyFile task):  S3 list → download to /tmp → upload to GCS raw bucket
#   Step 2 (Extract task):   GCS raw bucket → download ZIP → extract CSV → pd.read_csv
#   Step 3 (Transform task): normalize strings/nulls
#   Step 4 (Load task):      write partitioned Parquet to GCS
#                             partitions: linkedaccountid / calendar_year / month_no / day_of_month
#
# SPECIAL COLUMNS CREATED DURING EXTRACT:
#   zipname, filename, filedate, date, calendar_year, month_no, day_of_month,
#   UsageQuantity (float), UnblendedRate (float), UnBlendedCost (float)
#
# GCS PATHS:
#   Raw copy: gs://{GCP_BUCKET}/{GCP_BUCKET_AWS_COST}/{file_key}
#   Parquet:  gs://{GCP_BUCKET}/{GCP_BUCKET_PARQUET}/{GCP_BUCKET_APPLICATION}/{p_source_type}/
#             partitioned by linkedaccountid/calendar_year/month_no/day_of_month
# ============================================================

import prefect
from prefect import Task

import pandas as pd
import numpy as np
import sqlalchemy as SA
from datetime import timedelta, datetime
import calendar
import zipfile
import os

import boto3
from google.cloud import storage

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

import uuid
import sys

sys.path.append('./')
from config import *
from config_flows import *


# ============================================================
# [SECTION A] main_components — คลาสหลักสำหรับ ETL logic (AWS Cost)
# ============================================================

# [HELPER] ฟังก์ชัน utility สำหรับ handle decimal values และ date fill
def safe_bignumeric(val):
    """
    แปลงค่าเป็น string ที่รองรับ BigQuery BIGNUMERIC (38 decimal places)
    Returns None ถ้า conversion ล้มเหลว
    """
    try:
        from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
        d = Decimal(val)
        return str(d.quantize(
            Decimal('1.00000000000000000000000000000000000000'),
            rounding=ROUND_HALF_UP
        ))
    except (Exception,):
        return None


def fill_null_with_last_day(row):
    """
    เติมค่า None ใน 'date' column ด้วยวันสุดท้ายของเดือนจาก 'backup_date'
    ใช้กับ df.apply(fill_null_with_last_day, axis=1)
    """
    if pd.notnull(row['date']):
        return row['date']
    ref = row['backup_date']
    if pd.isnull(ref):
        return np.nan
    year = ref.year
    month = ref.month
    last_day = calendar.monthrange(year, month)[1]
    return pd.Timestamp(year, month, last_day)


# [CLASS] CopySourceData: คัดลอกไฟล์จาก AWS S3 ไปยัง GCS (Step 1)
class CopySourceData:
    """คัดลอก AWS Cost/Usage ZIP files จาก S3 ไปยัง GCS raw bucket"""

    def __init__(self):
        pass

    def fn_Copy_To_Datalake_GCP(self, aws_file_key):
        """
        list ไฟล์ใน S3 bucket → download ไฟล์ที่ match aws_file_key → upload ไป GCS
        Args:
            aws_file_key (str): suffix ของชื่อไฟล์ที่ต้องการ เช่น '.zip', '2024-01.zip'
        Config variables used:
            AWS_ACCESS_KEY, AWS_SECRET_KEY: credentials สำหรับ boto3
            S3_BUCKET: ชื่อ S3 bucket
            GCP_BUCKET: ชื่อ GCS bucket
            GCP_BUCKET_AWS_COST: prefix path ใน GCS
            GCP_PROJECT, CREDENTIAL: GCP credentials
        """
        logger = prefect.context.get("logger")
        logger.info('Start: fn_Copy_To_Datalake_GCP')
        df_final = pd.DataFrame()

        try:
            s3 = boto3.client('s3',
                              aws_access_key_id=AWS_ACCESS_KEY,
                              aws_secret_access_key=AWS_SECRET_KEY)
            response = s3.list_objects_v2(Bucket=S3_BUCKET)

            if 'Contents' in response:
                gcp_client = storage.Client(project=GCP_PROJECT, credentials=CREDENTIAL)
                bucket = gcp_client.bucket(GCP_BUCKET)
                download_directory = '/tmp'

                for obj in response['Contents']:
                    file_key = obj['Key']
                    if file_key.endswith(aws_file_key):
                        logger.info(file_key)
                        temp_file = f'/tmp/{file_key}'
                        local_file_path = os.path.join(download_directory, file_key)
                        os.makedirs(os.path.dirname(local_file_path), exist_ok=True)
                        s3.download_file(GCP_BUCKET, file_key, local_file_path)

                        # upload ไป GCS
                        gcp_blob_name = f'{GCP_BUCKET_AWS_COST}/{file_key}'
                        blob = bucket.blob(gcp_blob_name)
                        blob.upload_from_filename(temp_file)

        except Exception as e:
            logger.info(f"Error: {e}")

        return df_final


# [CLASS] ExtractSourceData: ดึงข้อมูลจาก GCS ZIP หรือ AWS S3 ZIP โดยตรง
class ExtractSourceData:
    """ดึงข้อมูลจาก ZIP/CSV files"""

    def __init__(self):
        pass

    def fn_Ingest_CSV(self, aws_file_key):
        """
        ดึงข้อมูล CSV จาก ZIP file ที่อยู่ใน GCS (Step 2A — หลัง Copy)
        Args:
            aws_file_key (str): suffix ชื่อไฟล์ เช่น '.zip'
        Process:
            1. list blobs ใน GCS prefix GCP_BUCKET_AWS_COST
            2. download ZIP ไป /tmp
            3. extract ZIP → อ่าน CSV
            4. เพิ่ม metadata columns: zipname, filename, filedate, date
            5. เพิ่ม numeric columns: UsageQuantity, UnblendedRate, UnBlendedCost
            6. เพิ่ม partition columns: calendar_year, month_no, day_of_month
        Returns:
            pd.DataFrame: ข้อมูล AWS Cost/Usage
        """
        logger = prefect.context.get("logger")
        logger.info('Start: fn_Ingest_CSV')
        df_final = pd.DataFrame()

        try:
            gcp_client = storage.Client(project=GCP_PROJECT, credentials=CREDENTIAL)
            bucket = gcp_client.bucket(GCP_BUCKET)
            blobs = bucket.list_blobs(prefix=f'{GCP_BUCKET_AWS_COST}/', delimiter=None)
            zip_blobs = [blob for blob in blobs if blob.name.endswith(aws_file_key)]

            for blob in zip_blobs:
                file_key = blob.name
                logger.info(f'Processing: {file_key}')

                zip_filename = os.path.basename(file_key)
                temp_file = f'/tmp/{zip_filename}'
                blob.download_to_filename(temp_file)

                temp_folder = f'/tmp/unzipped/{zip_filename}'
                os.makedirs(temp_folder, exist_ok=True)

                with zipfile.ZipFile(temp_file, 'r') as zip_ref:
                    zip_ref.extractall(temp_folder)

                csv_files = [f for f in os.listdir(temp_folder) if f.endswith('.csv')]
                if not csv_files:
                    logger.warning(f"No CSV in {file_key}")
                    continue

                csv_path = os.path.join(temp_folder, csv_files[0])
                df = pd.read_csv(csv_path)

                # เพิ่ม metadata columns
                df['zipname'] = zip_filename
                df['filename'] = os.path.basename(csv_path)
                df['filedate'] = df['filename'].str.extract(r'(\d{4}-\d{2})\.csv')
                df['filedate'] = pd.to_datetime(df['filedate'], format='%Y-%m').dt.date
                df['date'] = df['UsageStartDate'].combine_first(df['UsageEndDate'])
                df['date'] = (df['date'].astype('string').str[0:4] +
                              df['date'].str[5:7].str.zfill(2) +
                              df['date'].str[8:10].str.zfill(2))
                df['date'] = pd.to_datetime(df['date']).dt.date
                df['backup_date'] = df['filedate']
                df['date'] = df.apply(fill_null_with_last_day, axis=1)

                # partition columns
                df['calendar_year'] = pd.to_datetime(df['date']).dt.year
                df['month_no'] = pd.to_datetime(df['date']).dt.month
                df['day_of_month'] = pd.to_datetime(df['date']).dt.day

                # numeric columns (แปลงเป็น float เพื่อ handle BigQuery NUMERIC)
                df['UsageQuantity'] = pd.to_numeric(df['UsageQuantity']).astype(float)
                df['UnblendedRate'] = pd.to_numeric(df['UnblendedRate']).astype(float)
                df['UnBlendedCost'] = pd.to_numeric(df['UnBlendedCost']).astype(float)

                # cleanup temp file
                if os.path.exists(temp_file):
                    os.remove(temp_file)

                df_final = pd.concat([df_final, df], ignore_index=True)

        except Exception as e:
            logger.error(f"Error: {e}")

        return df_final

    def fn_Ingest_AWS(self, aws_file_key):
        """
        ดึงข้อมูล CSV จาก AWS S3 โดยตรง (Step 2B — ไม่ผ่าน GCS copy)
        ประหยัด cost เพราะ download จาก S3 ตรงๆ แทนการ transfer ผ่าน GCS
        Filter: กรองเฉพาะ records ที่มี date >= JOB_BACKDATE วัน
        Returns:
            pd.DataFrame: ข้อมูล AWS Cost/Usage (filtered)
        """
        logger = prefect.context.get("logger")
        logger.info('Start: fn_Ingest_AWS')
        df_final = pd.DataFrame()

        try:
            s3 = boto3.client('s3',
                              aws_access_key_id=AWS_ACCESS_KEY,
                              aws_secret_access_key=AWS_SECRET_KEY)
            response = s3.list_objects_v2(Bucket=S3_BUCKET)

            if 'Contents' in response:
                for obj in response['Contents']:
                    file_key = obj['Key']
                    if file_key.endswith(aws_file_key):
                        logger.info(f'===== {file_key} =====')
                        zip_filename = os.path.basename(file_key)
                        temp_file = f'/tmp/{zip_filename}'

                        # cleanup existing temp files
                        import shutil
                        if os.path.isdir(temp_file):
                            shutil.rmtree(temp_file)
                        elif os.path.isfile(temp_file):
                            os.remove(temp_file)

                        download_directory = '/tmp'
                        local_file_path = os.path.join(download_directory, file_key)
                        os.makedirs(os.path.dirname(local_file_path), exist_ok=True)
                        s3.download_file(S3_BUCKET, file_key, local_file_path)

                        temp_folder = f'/tmp/unzipped/{zip_filename}'
                        os.makedirs(temp_folder, exist_ok=True)
                        with zipfile.ZipFile(temp_file, 'r') as zip_ref:
                            zip_ref.extractall(temp_folder)

                        csv_files = [f for f in os.listdir(temp_folder) if f.endswith('.csv')]
                        csv_path = os.path.join(temp_folder, csv_files[0])
                        df = pd.read_csv(csv_path)

                        # เพิ่ม metadata + numeric + partition columns (same as fn_Ingest_CSV)
                        df['zipname'] = file_key.replace('/tmp/', '').strip()
                        df['filename'] = csv_path.replace('/tmp/unzipped/', '').strip()
                        df['filedate'] = df['filename'].str.extract(r'(\d{4}-\d{2})\.csv')
                        df['filedate'] = pd.to_datetime(df['filedate'], format='%Y-%m').dt.date
                        df['date'] = df['UsageStartDate'].combine_first(df['UsageEndDate'])
                        df['date'] = pd.to_datetime(df['date'])
                        df['calendar_year'] = df['date'].dt.year
                        df['month_no'] = df['date'].dt.month
                        df['day_of_month'] = df['date'].dt.day
                        df['UsageQuantity'] = pd.to_numeric(df['UsageQuantity']).astype(float)
                        df['UnblendedRate'] = pd.to_numeric(df['UnblendedRate']).astype(float)
                        df['UnBlendedCost'] = pd.to_numeric(df['UnBlendedCost']).astype(float)

                        # filter ตาม JOB_BACKDATE (จาก config_flows)
                        df = df[df['date'].dt.date >= (datetime.now() + timedelta(days=int(JOB_BACKDATE))).date()]

                        if os.path.exists(temp_file):
                            os.remove(temp_file)

                        df_final = pd.concat([df_final, df], ignore_index=True)

        except Exception as e:
            logger.info(f"Error: {e}")

        return df_final


# [CLASS] TransformData: แปลง data types, normalize nulls (simplified)
class TransformData:
    """แปลง DataFrame จาก CSV — ไม่มี bit/int type metadata (มาจาก CSV ไม่ใช่ DB)"""

    def __init__(self):
        pass

    def fn_Transform_To_String(self, p_dataframe: pd.DataFrame):
        """
        แปลง DataFrame จาก CSV
        Input เป็น DataFrame โดยตรง (ไม่ใช่ tuple)
        calendar_year/month_no/day_of_month ไม่แปลงเป็น string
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


# [CLASS] LoadSourceData: เขียน DataFrame ลง GCS พร้อม partition cleanup
class LoadSourceData:
    """เขียน DataFrame ลง GCS — ลบ partition เก่าก่อนเขียน"""

    def __init__(self):
        pass

    def clean_partition_path(fs, path):
        """ลบไฟล์ทั้งหมดใน GCS partition path"""
        if fs.exists(path):
            files = fs.ls(path, detail=False)
            for f in files:
                fs.rm(f, recursive=True)
            print(f"Deleted: {path}")
        else:
            print(f"Path not found: {path}")

    def fn_Load_To_Datalake_GCP(self, p_source_type, p_dataframe: pd.DataFrame):
        """
        เขียน DataFrame ลง GCS
        Partition keys: linkedaccountid / calendar_year / month_no / day_of_month
        (เพิ่ม linkedaccountid ต่างจาก Pattern อื่น)
        Args:
            p_source_type (str): เช่น 'awscost'
        Path: gs://{GCP_BUCKET}/{GCP_BUCKET_PARQUET}/{GCP_BUCKET_APPLICATION}/{p_source_type}
        """
        logger = prefect.context.get("logger")
        logger.info('Start: fn_Load_To_Datalake_GCP')
        target_path = f"gs://{GCP_BUCKET}/{GCP_BUCKET_PARQUET}/{GCP_BUCKET_APPLICATION}/{p_source_type}"
        logger.info(f"Load to: {target_path}")

        try:
            # ลบ partition เก่าก่อน (explicit delete per partition group)
            group_keys = ['linkedaccountid', 'calendar_year', 'month_no', 'day_of_month']
            for keys, group_df in p_dataframe.groupby(group_keys):
                linkedaccountid, year, month, day = keys
                partition_path = (f"{target_path}/linkedaccountid={linkedaccountid}"
                                  f"/calendar_year={year}/month_no={month}/day_of_month={day}")
                LoadSourceData.clean_partition_path(GCSFS, partition_path)

            ds.write_dataset(
                pa.Table.from_pandas(p_dataframe), target_path,
                format='parquet', filesystem=GCSFS,
                partitioning_flavor='hive',
                basename_template=str(uuid.uuid4()) + "{i}" + ".parquet",
                # partition keys: linkedaccountid + standard date partitions
                partitioning=['linkedaccountid', 'calendar_year', 'month_no', 'day_of_month'],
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


# [TASK CLASS] CopyFile: คัดลอกไฟล์จาก S3 ไป GCS (optional step)
class CopyFile(Task):
    """Prefect Task — คัดลอก ZIP file จาก S3 ไป GCS"""

    def run(self, aws_file_key):
        copy = CopySourceData()
        logger = prefect.context.get("logger")
        try:
            df = copy.fn_Copy_To_Datalake_GCP(aws_file_key)
            if not df.empty:
                logger.info('Rows: ' + str(len(df)) + ' , Columns: ' + str(df.shape[1]))
        except Exception as e:
            logger.error("Error: " + str(e))
        return df


# [TASK CLASS] Extract: ดึงข้อมูล CSV จาก GCS ZIP
class Extract(Task):
    """Prefect Task — ดึงข้อมูลจาก ZIP/CSV ใน GCS"""

    def run(self, aws_file_key):
        extract = ExtractSourceData()
        logger = prefect.context.get("logger")
        try:
            df = extract.fn_Ingest_CSV(aws_file_key)
            if not df.empty:
                logger.info('Rows: ' + str(len(df)) + ' , Columns: ' + str(df.shape[1]))
        except Exception as e:
            logger.error("Error: " + str(e))
        return df


# [TASK CLASS] ExtractAWS: ดึงข้อมูล CSV จาก S3 โดยตรง
class ExtractAWS(Task):
    """Prefect Task — ดึงข้อมูลจาก ZIP/CSV ใน AWS S3 โดยตรง"""

    def run(self, aws_file_key):
        extract = ExtractSourceData()
        logger = prefect.context.get("logger")
        try:
            df = extract.fn_Ingest_AWS(aws_file_key)
            if not df.empty:
                logger.info('Rows: ' + str(len(df)) + ' , Columns: ' + str(df.shape[1]))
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

    def run(self, p_source_type, p_dataframe: pd.DataFrame):
        """หมายเหตุ: ไม่มี p_tablename ใน signature เพราะ partition ด้วย linkedaccountid"""
        logger = prefect.context.get("logger")
        loaded = LoadSourceData()
        try:
            if not p_dataframe.empty:
                logger.info('Rows: ' + str(len(p_dataframe)) + ' , Columns: ' + str(p_dataframe.shape[1]))
            message = loaded.fn_Load_To_Datalake_GCP(p_source_type, p_dataframe)
        except Exception as e:
            logger.error("Error: " + str(e))
        return message
