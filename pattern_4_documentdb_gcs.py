# ============================================================
# PATTERN 4: MongoDB / DocumentDB → GCS (Hive-partitioned Parquet)
# ============================================================
# REPOS USING THIS PATTERN (2 repos):
#   service_32, service_33
#
# WHAT MAKES THIS PATTERN DISTINCT:
#   - Source: MongoDB Atlas (service_32) or AWS DocumentDB (service_33)
#   - No SQL — uses MongoDB aggregation pipeline with $addFields + $match
#   - Date filtering uses unix timestamps (time.mktime())
#   - Result serialized: BSON → JSON (bson.json_util.dumps) → pd.DataFrame
#   - Partition columns derived from unix timestamp: pd.to_datetime(unit='s')
#   - Transform: returns empty df_check (no INFORMATION_SCHEMA concept)
#   - bit/int type handling is effectively skipped (df_check has no rows)
#
# VARYING PARAMETERS:
# +---------+---------------------------+----------------------+-------------------+
# | Repo    | MongoDB connection string | p_createdate field   | collection names  |
# +---------+---------------------------+----------------------+-------------------+
# | service_32  | <your-cluster>           | $created_date        | messages, rooms,  |
# |         | .mongodb.net              | $updated_date        | sticker, unread   |
# +---------+---------------------------+----------------------+-------------------+
# | service_33  | service_33-prd.mlfav          | $created_date        | (various)         |
# |         | .mongodb.net              | $updated_date        |                   |
# +---------+---------------------------+----------------------+-------------------+
#
# Connection string differences:
#   service_32:  fixed server embedded in code
#   service_33:  uses DB_HOST_NAME config variable for server portion
#
# GCS WRITE BEHAVIOR: same as Pattern 1 (calendar_year/month_no/day_of_month)
# ============================================================

import prefect
from prefect import Task

import pandas as pd
import numpy as np
from pymongo import MongoClient
from bson.json_util import dumps
import json
import time
from datetime import timedelta, date, datetime

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

import uuid
import sys

sys.path.append('./')
from config import *


# ============================================================
# [SECTION A] main_components — คลาสหลักสำหรับ ETL logic (DocumentDB/MongoDB)
# ============================================================

# [CLASS] ConnectorDB: จัดการ database connection สำหรับ MongoDB / DocumentDB
class ConnectorDB:
    """จัดการ connection ไปยัง MongoDB Atlas หรือ AWS DocumentDB"""

    def __init__(self):
        pass

    def fn_ConnectDocumentDB(self, p_database):
        """
        สร้าง MongoDB connection โดยใช้ credentials จาก config
        Args:
            p_database (str): ชื่อ database ใน MongoDB
        Returns:
            pymongo.database.Database: database connection object
        
        หมายเหตุ connection string format:
          service_32:  "mongodb+srv://{user}:{pass}@<your-cluster>.mongodb.net/..."
          service_33:  "mongodb+srv://{user}:{pass}@{DB_HOST_NAME}/..."  ← ใช้ DB_HOST_NAME จาก config
        """
        logger = prefect.context.get("logger")

        # Generic format ที่ใช้ DB_HOST_NAME จาก config
        # service_32 hardcode server name ใน code แต่ pattern เดียวกัน
        connection_string = "mongodb+srv://{username}:{password}@{server}/?retryWrites=true&w=majority"
        connection_string_mongodb = connection_string.format(
            username=DB_USER,
            password=DB_PASSWORD,
            server=DB_HOST_NAME   # config variable: ชื่อ MongoDB Atlas cluster
        )
        logger.info("MongoDB connection: " + connection_string_mongodb)
        client = MongoClient(connection_string_mongodb)
        conn = client[p_database]
        return conn


# [CLASS] ExtractSourceData: ดึงข้อมูลจาก MongoDB collection ด้วย aggregation pipeline
class ExtractSourceData:
    """ดึงข้อมูลจาก MongoDB ด้วย aggregation pipeline สำหรับ date filtering"""

    def __init__(self):
        logger = prefect.context.get("logger")
        self.connectdb = ConnectorDB()

    def fn_Get_DocumentDB_GCP(
        self,
        p_database,               # ชื่อ MongoDB database
        p_tablename="",           # ชื่อ collection (เทียบเท่า table)
        p_createdate='$created_date',  # MongoDB field path (ใช้ $ prefix)
        p_updatedate='$updated_date',
        p_backdate=-1,            # จำนวนวันย้อนหลัง
        p_startdate='',           # range load start date 'YYYY-MM-DD'
        p_enddate=''              # range load end date 'YYYY-MM-DD'
    ):
        """
        ดึงข้อมูลจาก MongoDB collection ด้วย aggregation pipeline
        - ใช้ $addFields เพื่อสร้าง coalesced date field
        - ใช้ $match เพื่อ filter ตาม unix timestamp
        - แปลง BSON → JSON → DataFrame
        - เพิ่ม partition columns: calendar_year, month_no, day_of_month
        Returns:
            tuple: (df_data, df_empty_check, df_empty_check)
            หมายเหตุ: df_check[1] และ [2] เป็น empty DataFrame เพราะไม่มี INFORMATION_SCHEMA
        """
        logger = prefect.context.get("logger")
        logger.info('fn_ConnectDocumentDB')
        conn = self.connectdb.fn_ConnectDocumentDB(p_database)
        p_backdate = int(p_backdate)

        if p_createdate != '' and p_updatedate != '':
            if p_startdate != '' and p_enddate != '':
                # Range load: ระบุ startdate/enddate
                # แปลงวันที่ → unix timestamp สำหรับ MongoDB $match
                date_start = time.mktime(
                    datetime.strptime(str(p_startdate) + ' 00:00:01', "%Y-%m-%d %X").timetuple()
                )
                date_end = time.mktime(
                    datetime.strptime(str(p_enddate) + ' 23:59:59', "%Y-%m-%d %X").timetuple()
                )

                result = conn[p_tablename].aggregate([
                    # เพิ่ม field ใหม่: coalesce updatedate กับ createdate
                    {"$addFields": {
                        "updated_date_coalesce": {"$ifNull": [p_updatedate, p_createdate]}
                    }},
                    # filter ตาม unix timestamp range
                    {"$match": {"$and": [
                        {"updated_date_coalesce": {"$gt": date_start}},
                        {"updated_date_coalesce": {"$lte": date_end}}
                    ]}}
                ])

            else:
                if p_backdate < 0:
                    # Incremental load: ย้อนหลัง N วัน
                    date_now = datetime.today() + timedelta(hours=7, days=-1)
                    date_back = datetime.today() + timedelta(hours=7, days=p_backdate)
                    date_now = date_now.date()
                    date_back = date_back.date()

                    date_start = time.mktime(
                        datetime.strptime(str(date_back) + ' 00:00:01', "%Y-%m-%d %X").timetuple()
                    )
                    date_end = time.mktime(
                        datetime.strptime(str(date_now) + ' 23:59:59', "%Y-%m-%d %X").timetuple()
                    )

                    result = conn[p_tablename].aggregate([
                        {"$addFields": {
                            "updated_date_coalesce": {"$ifNull": [p_updatedate, p_createdate]}
                        }},
                        {"$match": {"$and": [
                            {"updated_date_coalesce": {"$gt": date_start}},
                            {"updated_date_coalesce": {"$lte": date_end}}
                        ]}}
                    ])
                else:
                    # Full load: ไม่มี date filter
                    result = conn[p_tablename].aggregate([
                        {"$addFields": {
                            "updated_date_coalesce": {"$ifNull": [p_updatedate, p_createdate]}
                        }}
                    ])
        else:
            # ไม่ระบุ date column → full load
            result = conn[p_tablename].find()

        # ──────────────────────────────────────────────────────
        # แปลง BSON cursor → JSON → DataFrame
        # ──────────────────────────────────────────────────────
        json_data = dumps(result, ensure_ascii=False, indent=4)  # BSON → JSON string
        json_data = json.loads(json_data)                         # JSON string → dict
        df = pd.DataFrame(json_data)                              # dict → DataFrame

        if not df.empty:
            if p_createdate != '' and p_updatedate != '':
                # สร้าง partition columns จาก unix timestamp
                df['calendar_year'] = pd.to_datetime(df['updated_date_coalesce'], unit='s').dt.year
                df['month_no'] = pd.to_datetime(df['updated_date_coalesce'], unit='s').dt.month
                df['day_of_month'] = pd.to_datetime(df['updated_date_coalesce'], unit='s').dt.day
                df = df.drop('updated_date_coalesce', axis=1)
            else:
                # ไม่มี date → ใช้ TODAY() เป็น partition
                df['calendar_year'] = date.today().strftime("%Y")
                df['month_no'] = date.today().strftime("%m")
                df['day_of_month'] = date.today().strftime("%d")

        # empty DataFrame สำหรับ type checking (ไม่มี INFORMATION_SCHEMA ใน MongoDB)
        df_check = pd.DataFrame(columns=['COLUMN_NAME'])

        return df, df_check, df_check


# [CLASS] TransformData: แปลง data types, จัดการ NULL values, lowercase column names
class TransformData:
    """แปลง DataFrame จาก MongoDB"""

    def __init__(self):
        pass

    def fn_Transform_To_String(self, p_dataframe: pd.DataFrame):
        """
        แปลง DataFrame จาก MongoDB
        หมายเหตุ: df_datatype_int และ df_datatype_bit เป็น empty DataFrames
        ดังนั้น bit/int handling sections จะไม่ทำงาน (empty columns list)
        """
        logger = prefect.context.get("logger")
        logger.info('Start: fn_Transform_To_String')

        df_source = p_dataframe[0]
        df_datatype_int = p_dataframe[1]  # empty DataFrame
        df_datatype_bit = p_dataframe[2]  # empty DataFrame

        # bit/int handling (จะ skip ถ้า df_datatype_bit/int empty)
        if not df_datatype_bit.empty:
            df_source[df_datatype_bit.COLUMN_NAME] = df_source[df_datatype_bit.COLUMN_NAME].applymap(ord)
            df_source[df_datatype_bit.COLUMN_NAME] = np.where(
                df_source[df_datatype_bit.COLUMN_NAME] == 0, 'false', 'true')

        if not df_datatype_int.empty:
            df_source[df_datatype_int.COLUMN_NAME] = df_source[df_datatype_int.COLUMN_NAME].astype("Int64")

        df = df_source.astype({
            col: str for col in df_source.columns.difference(["calendar_year", "month_no", "day_of_month"])
        })

        df = df.replace('NaT', np.nan)
        df = df.replace('None', np.nan)
        df = df.replace('NaN', np.nan)
        df = df.replace('nan', np.nan)
        df = df.replace('<NA>', np.nan)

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


# [TASK CLASS] Extract: Prefect Task สำหรับ extract ข้อมูลจาก MongoDB
class Extract(Task):
    """Prefect Task — wraps ExtractSourceData.fn_Get_DocumentDB_GCP"""

    def run(
        self,
        p_database,
        p_tablename,
        p_createdate='$created_date',
        p_updatedate='$updated_date',
        p_backdate=-1,
        p_startdate='',
        p_enddate='',
        **kwargs
    ):
        """ดึงข้อมูลจาก MongoDB/DocumentDB"""
        extracted = ExtractSourceData()
        logger = prefect.context.get("logger")

        try:
            df, df_check1, df_check2 = extracted.fn_Get_DocumentDB_GCP(
                p_database, p_tablename, p_createdate, p_updatedate,
                p_backdate, p_startdate, p_enddate
            )
            logger.info(f"Extract DocumentDB: {p_database} collection: {p_tablename}")
            if not df.empty:
                logger.info('Rows: ' + str(len(df)) + ' , Columns: ' + str(df.shape[1]))
                logger.info(pd.concat([df.iloc[:1], df.tail(1)]))

        except Exception as e:
            logger.error("Error: " + str(e))

        return df, df_check1, df_check2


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
