# ============================================================
# PATTERN 10: Odoo ERP (XML-RPC) → GCS
# ============================================================
# REPOS USING THIS PATTERN (2 repos):
#   service_41, service_42
#
# WHAT MAKES THIS PATTERN DISTINCT:
#   - Source: Odoo ERP system via XML-RPC API (xmlrpc.client)
#   - Authentication: Odoo username/password via common.authenticate()
#   - Data model access: models.execute_kw() for search_read, search_count
#   - Pagination: manual offset-based pagination (page_size=100)
#   - Date filter: uses Odoo domain syntax [['create_date', '>=', date], ['write_date', '>=', date]]
#   - service_42: identical to service_41 (backup version — same code, likely for testing)
#   - No INFORMATION_SCHEMA — field type info from Odoo fields_get() API
#
# CONFIG VARIABLES:
#   ODOO_URL, ODOO_DB, ODOO_USERNAME, ODOO_PASSWORD: Odoo connection
#   JOB_BACKDATE: from config_flows — used for date filter
#   JOB_STARTDATE, JOB_ENDDATE: for range load
#
# GCS PATH:
#   gs://{GCP_BUCKET}/{GCP_BUCKET_PARQUET}/{GCP_BUCKET_APPLICATION}/{p_source_type}/{p_module}/
# ============================================================

import prefect
from prefect import Task

import pandas as pd
import numpy as np
import requests
import json
import xmlrpc.client
from datetime import timedelta, date, datetime

import pyarrow as pa
import pyarrow.dataset as ds

import uuid
import sys
import math

sys.path.append('./')
from config import *
from config_flows import *


# ============================================================
# [SECTION A] main_components — คลาสหลักสำหรับ ETL logic (Odoo XML-RPC)
# ============================================================

# [CLASS] OdooConnector: จัดการ connection และ API calls ไปยัง Odoo
class OdooConnector:
    """จัดการ Odoo ERP connection ผ่าน XML-RPC"""

    def __init__(self):
        """
        สร้าง connection ไปยัง Odoo
        Config variables: ODOO_URL, ODOO_DB, ODOO_USERNAME, ODOO_PASSWORD
        """
        self.url = ODOO_URL
        self.db = ODOO_DB
        self.username = ODOO_USERNAME
        self.password = ODOO_PASSWORD

        # common: สำหรับ authenticate
        self.common = xmlrpc.client.ServerProxy(f'{ODOO_URL}/xmlrpc/2/common')
        # uid: user ID หลัง authenticate
        self.uid = self.common.authenticate(ODOO_DB, ODOO_USERNAME, ODOO_PASSWORD, {})
        # models: สำหรับ data operations
        self.models = xmlrpc.client.ServerProxy(f'{ODOO_URL}/xmlrpc/2/object')

    def search_read(self, model, domain=[], fields=[]):
        """
        ค้นหาและอ่าน records จาก Odoo model
        Args:
            model (str): Odoo model เช่น 'account.move', 'sale.order'
            domain (list): Odoo domain syntax เช่น [['state', '=', 'done']]
            fields (list): fields ที่ต้องการ เช่น ['id', 'name', 'date']
        Returns:
            list: list ของ dict (records)
        """
        if not self.uid:
            raise ValueError("Authentication failed")
        return self.models.execute_kw(
            self.db, self.uid, self.password,
            model, 'search_read',
            [domain], {'fields': fields}
        )

    def get_record_count(self, model, domain=[]):
        """นับจำนวน records ที่ match domain"""
        if not self.uid:
            raise ValueError("Authentication failed")
        return self.models.execute_kw(
            self.db, self.uid, self.password,
            model, 'search_count', [domain]
        )

    def get_model_fields(self, model):
        """ดึง field definitions ของ Odoo model (ใช้แทน INFORMATION_SCHEMA)"""
        if not self.uid:
            raise ValueError("Authentication failed")
        return self.models.execute_kw(
            self.db, self.uid, self.password,
            model, 'fields_get',
            [], {'attributes': ['string', 'type']}
        )

    def get_all_records_paginated(self, model, domain=[], fields=[], page_size=100):
        """
        ดึง records ทั้งหมดแบบ paginated
        Args:
            page_size (int): จำนวน records ต่อ page (default 100)
        Returns:
            list: all records combined
        """
        total = self.get_record_count(model, domain)
        total_pages = math.ceil(total / page_size)
        all_records = []

        for page in range(total_pages):
            offset = page * page_size
            records = self.models.execute_kw(
                self.db, self.uid, self.password,
                model, 'search_read',
                [domain], {'fields': fields, 'offset': offset, 'limit': page_size}
            )
            all_records.extend(records)

        return all_records


# [CLASS] ConnectorDB: wrapper สำหรับ BigQuery DWH connection (optional)
class ConnectorDB:
    """BigQuery DWH connection (optional — ใช้สำหรับ reference data lookup)"""

    def __init__(self):
        pass

    def fn_ConnectDWH(self):
        from google.oauth2 import service_account
        from google.cloud import bigquery
        credential = service_account.Credentials.from_service_account_file(
            SERVICE_ACCOUNT, scopes=BIGQUERY_SCOPES)
        client = bigquery.Client(credentials=credential)
        return client


# [CLASS] ExtractSourceData: ดึงข้อมูลจาก Odoo
class ExtractSourceData:
    """ดึงข้อมูลจาก Odoo ERP ผ่าน OdooConnector"""

    def __init__(self):
        self.connectdb = ConnectorDB()


# [CLASS] TransformData: แปลง data types จาก Odoo
class TransformData:
    """แปลง DataFrame จาก Odoo API response"""

    def __init__(self):
        pass

    def fn_Transform_To_String(self, p_dataframe: pd.DataFrame):
        """
        แปลง DataFrame จาก Odoo
        Odoo ส่ง fields บางตัวเป็น list เช่น [1, 'Name'] → ต้องแปลงเป็น string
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
        df = df.replace('False', np.nan)  # Odoo ส่ง False แทน NULL

        df.columns = df.columns.str.lower()
        return df


# [CLASS] LoadSourceData: เขียน DataFrame ลง GCS
class LoadSourceData:
    """เขียน DataFrame ลง GCS"""

    def __init__(self):
        self.format_type = 'parquet'
        self.partitioning_type = 'hive'
        self.existing_data = 'overwrite_or_ignore'

    def clean_partition_path(fs, path):
        """ลบ partition เก่าก่อน write"""
        if fs.exists(path):
            files = fs.ls(path, detail=False)
            for f in files:
                fs.rm(f, recursive=True)

    def fn_Load_To_Datalake_GCP(self, p_source_type, p_module, p_dataframe: pd.DataFrame):
        """
        เขียน DataFrame ลง GCS
        Path: gs://{GCP_BUCKET}/{GCP_BUCKET_PARQUET}/{GCP_BUCKET_APPLICATION}/{p_source_type}/{p_module}/
        """
        logger = prefect.context.get("logger")
        logger.info('Start: fn_Load_To_Datalake_GCP')
        target_path = f"gs://{GCP_BUCKET}/{GCP_BUCKET_PARQUET}/{GCP_BUCKET_APPLICATION}/{p_source_type}/{p_module}/"
        logger.info(f"Load to: {target_path}")

        try:
            LoadSourceData.clean_partition_path(GCSFS, target_path)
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
# [SECTION B] tasks_gcp — Prefect Task classes
# ============================================================

datetime_start = str(datetime.today())[0:23]


# [TASK CLASS] Extract: ดึงข้อมูลจาก Odoo model
class Extract(Task):
    """Prefect Task — ดึงข้อมูลจาก Odoo ERP ผ่าน XML-RPC"""

    def run(self, p_module, p_model, p_fields):
        """
        Args:
            p_module (str): module identifier เช่น 'account', 'sale'
            p_model (str): Odoo model เช่น 'account.move', 'sale.order'
            p_fields (list): list ของ field names ที่ต้องการ
        Returns:
            tuple: (df_data, df_field_types)
        """
        logger = prefect.context.get("logger")
        data_final = pd.DataFrame()
        df_check_datatype = pd.DataFrame()

        try:
            p_backdate = int(JOB_BACKDATE)
            odoo = OdooConnector()

            # สร้าง domain filter ตาม JOB_BACKDATE
            if p_backdate != (-1):
                p_date = (datetime.now() + timedelta(days=p_backdate)).strftime("%Y-%m-%d")
                domain = [['create_date', '>=', p_date], ['write_date', '>=', p_date]]
            else:
                # full load: ใช้ JOB_STARTDATE / JOB_ENDDATE
                domain = [['create_date', '>=', JOB_STARTDATE], ['write_date', '>=', JOB_ENDDATE]]

            total_data = odoo.get_record_count(p_model, domain)
            logger.info(f"Model: {p_model}, Total: {total_data}")

            if total_data != 0:
                # ดึง field type info จาก Odoo (แทน INFORMATION_SCHEMA)
                df_check_datatype = pd.DataFrame(odoo.get_model_fields(p_model))

                # ดึงข้อมูลแบบ paginated
                page_size = 100
                total_pages = math.ceil(total_data / page_size)

                for page in range(total_pages):
                    offset = page * page_size
                    records = odoo.models.execute_kw(
                        odoo.db, odoo.uid, odoo.password,
                        p_model, 'search_read',
                        [domain], {'fields': p_fields, 'offset': offset, 'limit': page_size}
                    )
                    df_page = pd.DataFrame(records)
                    data_final = pd.concat([data_final, df_page], ignore_index=True)

            # เพิ่ม partition columns จาก write_date หรือ create_date
            if not data_final.empty:
                date_col = 'write_date' if 'write_date' in data_final.columns else 'create_date'
                data_final['calendar_year'] = pd.to_datetime(data_final[date_col]).dt.year
                data_final['month_no'] = pd.to_datetime(data_final[date_col]).dt.month
                data_final['day_of_month'] = pd.to_datetime(data_final[date_col]).dt.day

            logger.info(f"Total extracted: {len(data_final)}")

        except Exception as e:
            logger.error("Error: " + str(e))

        return data_final, df_check_datatype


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

    def run(self, p_source_type, p_module, p_dataframe: pd.DataFrame):
        logger = prefect.context.get("logger")
        loaded = LoadSourceData()
        try:
            if not p_dataframe.empty:
                logger.info('Rows: ' + str(len(p_dataframe)) + ' , Columns: ' + str(p_dataframe.shape[1]))
            message = loaded.fn_Load_To_Datalake_GCP(p_source_type, p_module, p_dataframe)
        except Exception as e:
            logger.error("Error: " + str(e))
        return message
