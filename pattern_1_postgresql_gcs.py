# ============================================================
# PATTERN 1: PostgreSQL → GCS (Hive-partitioned Parquet)
# ============================================================
# REPOS USING THIS PATTERN (20 repos):
#   service_01, service_02, service_03, service_04,
#   service_05, service_06, service_07, service_08, service_09,
#   service_10, service_11, service_12, service_13, service_14,
#   service_15, service_16, service_17, service_18,
#   service_19, service_20
#
# WHAT MAKES THIS PATTERN DISTINCT:
#   - Source: PostgreSQL via SQLAlchemy (psycopg2 or pg8000 driver)
#   - Incremental filter: INFORMATION_SCHEMA.COLUMNS → detect date column type
#     → build WHERE clause with COALESCE(updatedate, createdate) >= backdate
#   - Transform: handle bit columns (ord→'true'/'false'), int columns (→Int64),
#     then cast everything to str, normalize NULLs, lowercase column names
#   - Load: pyarrow.dataset.write_dataset to GCS partitioned by year/month/day
#   - Tasks: Extract/Transform/Load each subclass prefect.Task
#
# VARYING PARAMETERS PER REPO:
# +--------------------+-------------------+---------------+-----------------+
# | Repo               | DB_NAME (config)  | p_createdate  | p_schema        |
# +--------------------+-------------------+---------------+-----------------+
# | service_01         | svc_01_db         | CreateDate    | public          |
# | service_02         | svc_02_db         | created_at    | public          |
# | service_03         | svc_03_db         | createdAt     | public          |
# | service_04         | svc_04_db         | createdAt     | public          |
# | service_05         | svc_05_db         | created_date  | public          |
# | service_06         | svc_06_db         | createdAt     | public          |
# | service_07         | svc_07_db         | createdAt     | public          |
# | service_08         | svc_08_db         | created_date  | public          |
# | service_09         | svc_09_db         | created_at    | public          |
# | service_10         | svc_10_db         | createdAt     | public          |
# | service_11         | svc_11_db         | CreateDate    | public          |
# | service_12         | svc_12_db         | createdAt     | public          |
# | service_13         | svc_13_db         | createdAt     | public          |
# | service_14         | svc_14_db         | createdAt     | public          |
# | service_15         | svc_15_db         | created_date  | public          |
# | service_16         | svc_16_db         | createdAt     | public          |
# | service_17         | svc_17_db         | createdAt     | public          |
# | service_18         | svc_18_db         | createdAt     | public          |
# | service_19         | svc_19_db         | createdAt     | public          |
# | service_20         | svc_20_db         | createdAt     | public          |
# +--------------------+-------------------+---------------+-----------------+
#
# GCS WRITE BEHAVIOR:
#   - Path: gs://{GCP_BUCKET}/{GCP_BUCKET_PARQUET}/{GCP_BUCKET_APPLICATION}/{source_type}/{table}
#   - Partitioning: hive-style (calendar_year= / month_no= / day_of_month=)
#   - existing_data_behavior: 'overwrite_or_ignore'
#   - max_partitions: 100000
# ============================================================

import prefect
from prefect import Task

import pandas as pd
import numpy as np
import sqlalchemy as SA
from datetime import timedelta, datetime

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

import uuid
import sys

sys.path.append('./')
from config import *


# ============================================================
# [SECTION A] main_components — คลาสหลักสำหรับ ETL logic
# ============================================================

# [CLASS] ConnectorDB: จัดการ database connection สำหรับ PostgreSQL
class ConnectorDB:
    """จัดการ database connection คืนค่า SQLAlchemy engine/connection object"""

    def __init__(self):
        pass

    def fn_ConnectPostgresql(self, p_database):
        """
        สร้าง SQLAlchemy connection ไปยัง PostgreSQL
        Args:
            p_database (str): ชื่อ database (ใช้ตรวจสอบ, actual DB_NAME มาจาก config)
        Returns:
            sqlalchemy.engine.Connection
        """
        logger = prefect.context.get("logger")

        # connection string มาจาก config.py — DB_TYPE, DB_DRIVER, DB_USER, DB_PASSWORD,
        # DB_HOST, DB_PORT, DB_NAME ถูก set ไว้ใน config ของแต่ละ repo
        connectionstring = f"{DB_TYPE}+{DB_DRIVER}://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
        engine = SA.create_engine(connectionstring)
        conn = engine.connect()
        return conn


# [CLASS] ExtractSourceData: สร้าง incremental SQL query และดึงข้อมูลจาก PostgreSQL
class ExtractSourceData:
    """สร้าง SQL query แบบ incremental โดย auto-detect data type และดึงข้อมูล"""

    def __init__(self):
        self.connectdb = ConnectorDB()

    def fn_Ingest_Postgresql(
        self,
        p_database,           # ชื่อ database เช่น 'service_01', 'service_10'
        p_tablename,          # ชื่อ table เช่น 'post', 'orders'
        p_createdate='CreateDate',   # column สำหรับ created timestamp (default ต่างกันตาม repo)
        p_updatedate='UpdateDate',   # column สำหรับ updated timestamp
        p_backdate=-1,        # จำนวนวันย้อนหลัง (-1 = เมื่อวาน, -7 = 7 วัน, 0 = full load)
        p_startdate='',       # วันเริ่มต้น (ถ้าต้องการ range load เช่น '2023-01-01')
        p_enddate='',         # วันสิ้นสุด (ถ้าต้องการ range load เช่น '2023-01-31')
        p_schema='public',    # PostgreSQL schema (ส่วนใหญ่เป็น 'public')
        p_query_join="",      # custom SQL fragment สำหรับกรณี join table
        p_tablename_join=""   # ชื่อ table ที่ join (ใช้คู่กับ p_query_join)
    ):
        """
        ดึงข้อมูลจาก PostgreSQL แบบ incremental พร้อม auto-detect data type
        Returns:
            tuple: (df_data, df_datatype_int, df_datatype_bit)
        """
        logger = prefect.context.get("logger")
        conn = self.connectdb.fn_ConnectPostgresql(p_database)
        p_backdate = int(p_backdate)
        p_timezone = 7  # timezone offset สำหรับ Bangkok time (UTC+7)

        # ──────────────────────────────────────────────────────
        # Step 1: ตรวจสอบ data type ของทุก column ใน table
        # เพื่อจัดการ int และ bit column พิเศษในขั้น transform
        # ──────────────────────────────────────────────────────
        sql_check_datatype = """
            SELECT column_name, data_type
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE table_catalog = '{database}'
              AND table_schema = '{schema}'
              AND table_name = '{tablename}'
        """.format(database=p_database, schema=p_schema, tablename=p_tablename)

        df_check_datatype = pd.read_sql(sql_check_datatype, conn)
        df_datatype_int = df_check_datatype[df_check_datatype['data_type'].isin(['smallint', 'integer', 'bigint'])]
        df_datatype_bit = df_check_datatype[df_check_datatype['data_type'].isin(['bit'])]

        # ──────────────────────────────────────────────────────
        # Step 2: สร้าง SELECT clause
        # กรณี join table: SELECT A.*, B.<createdate>, B.<updatedate>
        # กรณีไม่มี createdate/updatedate: เพิ่ม partition columns จาก NOW()
        # ──────────────────────────────────────────────────────
        if p_query_join != "":
            sql_select = """SELECT A.*,B.{createdate},B.{updatedate} """
            sql_from = p_query_join
        else:
            if p_createdate != "" and p_updatedate != "":
                sql_select = """SELECT * """
                sql_from = """FROM {schema}."{tablename}" AS B """
            else:
                # table ที่ไม่มี date column → ใช้ NOW() เป็น partition key
                sql_select = """SELECT *,
                    CAST(NOW() AS TIMESTAMP) AS ftCreateDate,
                    CAST(NOW() AS TIMESTAMP) AS ftUpdateDate,
                    EXTRACT(YEAR FROM NOW()) AS calendar_year,
                    EXTRACT(MONTH FROM NOW()) AS month_no,
                    EXTRACT(DAY FROM NOW()) AS day_of_month """
                sql_from = """FROM {schema}."{tablename}" AS B """

        sql_where = ''
        sql_daily = ''

        # ──────────────────────────────────────────────────────
        # Step 3: สร้าง WHERE clause สำหรับ incremental filter
        # ตรวจสอบ data type ของ createdate column:
        #   - timestamp/datetime → ใช้ CAST AS DATE
        #   - integer (unix timestamp) → ใช้ to_timestamp()
        # ──────────────────────────────────────────────────────
        if p_createdate != "" and p_updatedate != "":
            if p_query_join != "":
                p_tablename = p_tablename_join
                sql_check_date = """
                    SELECT data_type FROM INFORMATION_SCHEMA.COLUMNS
                    WHERE table_catalog = '{database}' AND table_schema = '{schema}'
                      AND table_name = '{tablename}' AND column_name = '{createdate}'
                """.format(database=p_database, tablename=p_tablename,
                           createdate=p_createdate, schema=p_schema)
                df_check_date = pd.read_sql(sql_check_date, conn)
                datetype = df_check_date.data_type[0]
            else:
                df_check_date = df_check_datatype[df_check_datatype['column_name'] == p_createdate].reset_index(drop=True)
                datetype = df_check_date.data_type[0]

            # เพิ่ม partition columns ตาม data type ของ date column
            if datetype in ('datetime', 'timestamp with time zone', 'timestamp without time zone'):
                sql_select += ',EXTRACT(YEAR FROM COALESCE(B."{updatedate}", B."{createdate}")) AS calendar_year '
                sql_select += ',EXTRACT(MONTH FROM COALESCE(B."{updatedate}", B."{createdate}")) AS month_no '
                sql_select += ',EXTRACT(DAY FROM COALESCE(B."{updatedate}", B."{createdate}")) AS day_of_month '
                sql_where_createdate = 'B."{createdate}"'
                sql_where_updatedate = 'B."{updatedate}"'

            elif datetype == 'integer':
                # unix timestamp → ใช้ to_timestamp()
                sql_select += ",EXTRACT('Year' from to_timestamp(COALESCE({updatedate},{createdate}))) as calendar_year "
                sql_select += ",EXTRACT('Month' from to_timestamp(COALESCE({updatedate},{createdate}))) as month_no "
                sql_select += ",EXTRACT('Day' from to_timestamp(COALESCE({updatedate},{createdate}))) as day_of_month "
                sql_where_createdate = 'to_timestamp({createdate})'
                sql_where_updatedate = 'to_timestamp({updatedate})'
            else:
                return 'Not datetype data!'

            # สร้าง WHERE date filter
            if p_startdate != '' and p_enddate != '':
                # Range load: ระบุ startdate/enddate
                sql_where = 'WHERE '
                sql_daily = """(CAST(COALESCE(""" + sql_where_updatedate + """,""" + sql_where_createdate + """) AS DATE) BETWEEN '{startdate}' AND '{enddate}')"""
            else:
                if p_backdate < 0:
                    # Incremental load: ย้อนหลัง N วัน
                    operator = '>' if p_backdate < -1 else '='
                    sql_where = 'WHERE '
                    sql_daily = """(CAST(COALESCE(""" + sql_where_updatedate + """,""" + sql_where_createdate + """) AS DATE) """ + operator + """ CAST(CAST(NOW() AS TIMESTAMP) + INTERVAL '{timezone} HOURS' + INTERVAL '{backdate} DAY' AS DATE))"""

        # ──────────────────────────────────────────────────────
        # Step 4: รวม query และดึงข้อมูล
        # ──────────────────────────────────────────────────────
        sql_full = sql_select + sql_from + sql_where + sql_daily
        sql_full = sql_full.format(
            schema=p_schema, tablename=p_tablename,
            createdate=p_createdate, updatedate=p_updatedate,
            timezone=p_timezone, backdate=p_backdate,
            startdate=p_startdate, enddate=p_enddate
        )
        logger.info(sql_full)
        df = pd.read_sql(sql_full, conn)

        return df, df_datatype_int, df_datatype_bit


# [CLASS] TransformData: แปลง data types, จัดการ NULL values, lowercase column names
class TransformData:
    """แปลง DataFrame ให้อยู่ในรูปแบบ string พร้อม normalize null values"""

    def __init__(self):
        pass

    def fn_Transform_To_String(self, p_dataframe: pd.DataFrame):
        """
        แปลง DataFrame:
        1. bit column → 'true'/'false' string
        2. int column → Int64 (nullable integer)
        3. ทุก column → str (ยกเว้น partition columns)
        4. normalize null values → np.nan
        5. lowercase column names
        Args:
            p_dataframe: tuple (df_data, df_datatype_int, df_datatype_bit)
        Returns:
            pd.DataFrame: transformed DataFrame
        """
        logger = prefect.context.get("logger")
        logger.info('Start: fn_Transform_To_String')

        df_source = p_dataframe[0]
        df_datatype_int = p_dataframe[1]
        df_datatype_bit = p_dataframe[2]

        # แปลง bit column: ord() → 0/1 → 'false'/'true'
        df_source[df_datatype_bit.column_name] = df_source[df_datatype_bit.column_name].applymap(ord)
        df_source[df_datatype_bit.column_name] = np.where(df_source[df_datatype_bit.column_name] == 0, 'false', 'true')

        # แปลง int column → Int64 (pandas nullable integer type)
        df_source[df_datatype_int.column_name] = df_source[df_datatype_int.column_name].astype("Int64")

        # แปลงทุก column เป็น string (ยกเว้น partition columns ที่ต้องเป็น numeric)
        df = df_source.astype({
            col: str for col in df_source.columns.difference(["calendar_year", "month_no", "day_of_month"])
        })

        # normalize null values — แทนที่ทุกรูปแบบของ null ด้วย np.nan
        df = df.replace('NaT', np.nan)
        df = df.replace('None', np.nan)
        df = df.replace('NaN', np.nan)
        df = df.replace('nan', np.nan)
        df = df.replace('<NA>', np.nan)
        df = df.replace('', np.nan)

        # lowercase column names ทั้งหมด
        df.columns = df.columns.str.lower()

        return df


# [CLASS] LoadSourceData: เขียน DataFrame ลง GCS เป็น Parquet แบบ partitioned
class LoadSourceData:
    """เขียน DataFrame ลง GCS เป็น Hive-partitioned Parquet"""

    def __init__(self):
        pass

    def fn_Load_To_Datalake_GCP(self, p_source_type, p_tablename, p_dataframe: pd.DataFrame):
        """
        เขียน DataFrame ลง GCS path แบบ partitioned parquet
        Args:
            p_source_type (str): ประเภท source เช่น 'service_01', 'service_10'
            p_tablename (str): ชื่อ table เช่น 'post', 'orders'
            p_dataframe: DataFrame ที่ผ่าน transform แล้ว
        Path format:
            gs://{GCP_BUCKET}/{GCP_BUCKET_PARQUET}/{GCP_BUCKET_APPLICATION}/{p_source_type}/{p_tablename}
        Partition keys:
            calendar_year / month_no / day_of_month (hive style)
        """
        logger = prefect.context.get("logger")
        logger.info('Start: fn_Load_To_Datalake_GCP')

        # สร้าง GCS target path จาก config variables
        target_path = f"gs://{GCP_BUCKET}/{GCP_BUCKET_PARQUET}/{GCP_BUCKET_APPLICATION}/{p_source_type}/{p_tablename}"
        logger.info(f"Load to: {target_path}")

        try:
            ds.write_dataset(
                pa.Table.from_pandas(p_dataframe),
                target_path,
                format='parquet',
                filesystem=GCSFS,                          # GCSFS object จาก config.py
                partitioning_flavor='hive',
                basename_template=str(uuid.uuid4()) + "{i}" + ".parquet",
                partitioning=['calendar_year', 'month_no', 'day_of_month'],
                existing_data_behavior='overwrite_or_ignore',  # ไม่ลบ partition เก่า แต่ไม่ duplicate
                max_partitions=100000
            )
        except Exception as e:
            logger.info(f"Error: {e}")


# [CLASS] DataLake: placeholder สำหรับ datalake utility operations
class DataLake:
    def __init__(self):
        pass


# ============================================================
# [SECTION B] tasks_gcp — Prefect Task classes
# ============================================================

datetime_start = str(datetime.today())[0:23]


# [TASK CLASS] Extract: Prefect Task สำหรับ extract ข้อมูลจาก PostgreSQL
class Extract(Task):
    """Prefect Task — wraps ExtractSourceData.fn_Ingest_Postgresql"""

    def run(
        self,
        p_database,
        p_tablename,
        p_createdate='created_date',   # default ต่างกันตาม repo (ดูตารางด้านบน)
        p_updatedate='updated_date',
        p_backdate=1,
        p_startdate='',
        p_enddate='',
        p_schema='public',
        p_query_join='',
        p_tablename_join='',
        **kwargs
    ):
        """ดึงข้อมูลจาก PostgreSQL และ return (df, df_datatype_int, df_datatype_bit)"""
        extracted = ExtractSourceData()
        logger = prefect.context.get("logger")
        flow_run_name = prefect.context.get("flow_name")

        try:
            df, df_datatype_int, df_datatype_bit = extracted.fn_Ingest_Postgresql(
                p_database, p_tablename, p_createdate, p_updatedate,
                p_backdate, p_startdate, p_enddate, p_schema,
                p_query_join, p_tablename_join
            )
            if not df.empty:
                logger.info('Rows: ' + str(len(df)) + ' , Columns: ' + str(df.shape[1]))
                logger.info(pd.concat([df.iloc[:1], df.tail(1)]))

        except Exception as e:
            error_message = "Error: " + str(e)
            logger.error(error_message)

        return df, df_datatype_int, df_datatype_bit


# [TASK CLASS] Transform: Prefect Task สำหรับ transform data
class Transform(Task):
    """Prefect Task — wraps TransformData.fn_Transform_To_String"""

    def run(self, p_dataframe=pd.DataFrame()):
        """แปลง DataFrame และ return cleaned DataFrame"""
        logger = prefect.context.get("logger")
        logger.info("Transform data")
        transformed = TransformData()

        try:
            df = transformed.fn_Transform_To_String(p_dataframe=p_dataframe)
            logger.info("Transform data source database")
            if not df.empty:
                logger.info('Rows: ' + str(len(df)) + ' , Columns: ' + str(df.shape[1]))
                if len(df) > 1:
                    logger.info(pd.concat([df.iloc[:1], df.tail(1)]))
                else:
                    logger.info(df)

        except Exception as e:
            error_message = "Error: " + str(e)
            logger.error(error_message)

        return df


# [TASK CLASS] Load: Prefect Task สำหรับ load data ไป GCS
class Load(Task):
    """Prefect Task — wraps LoadSourceData.fn_Load_To_Datalake_GCP"""

    def run(self, p_source_type, p_tablename, p_dataframe: pd.DataFrame):
        """เขียน DataFrame ลง GCS และ return message"""
        logger = prefect.context.get("logger")
        loaded = LoadSourceData()

        try:
            logger.info(f"Load data to bucket {p_source_type} table {p_tablename}")
            if not p_dataframe.empty:
                logger.info('Rows: ' + str(len(p_dataframe)) + ' , Columns: ' + str(p_dataframe.shape[1]))
                logger.info(pd.concat([p_dataframe.iloc[:1], p_dataframe.tail(1)]))

            message = loaded.fn_Load_To_Datalake_GCP(
                p_source_type=p_source_type,
                p_tablename=p_tablename,
                p_dataframe=p_dataframe
            )

        except Exception as e:
            error_message = "Error: " + str(e)
            logger.error(error_message)

        return message
