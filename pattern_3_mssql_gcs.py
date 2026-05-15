# ============================================================
# PATTERN 3: MSSQL (SQL Server) → GCS (Hive-partitioned Parquet)
# ============================================================
# REPOS USING THIS PATTERN (6 repos):
#   service_26, service_27, service_28, service_29, service_30, service_31
#
# WHAT MAKES THIS PATTERN DISTINCT:
#   - Source: Microsoft SQL Server via SQLAlchemy + pyodbc (FreeTDS in production)
#   - SQL dialect: T-SQL — DATEPART(), ISNULL(), GETDATE(), CONVERT()
#   - Driver: FreeTDS (production/docker), ODBC Driver 17 for SQL Server (dev)
#   - Connection uses APP_ENV check: if develop → ODBC Driver 17, else FreeTDS
#   - service_26 has extended variants: fn_Ingest_Mssql_Fillter, fn_Ingest_Mssql_Column
#     for custom column projection and record-level filtering
#   - service_27 + service_28 + service_31 + service_29 + service_30:
#     base fn_Ingest_Mssql only (standard)
#
# VARYING PARAMETERS PER REPO:
# +---------------+------------------+---------------+-----------+
# | Repo          | DB_NAME (config) | p_schema      | driver    |
# +---------------+------------------+---------------+-----------+
# | service_26    | svc_26_db        | dbo           | FreeTDS   |
# | service_27    | svc_27_db         | dbo           | FreeTDS   |
# | service_28    | svc_28_db         | dbo           | FreeTDS   |
# | service_29    | svc_29_db         | dbo           | FreeTDS   |
# | service_30    | svc_30_db         | dbo           | FreeTDS   |
# | service_31    | svc_31_db         | dbo           | FreeTDS   |
# +---------------+------------------+---------------+-----------+
#
# INFORMATION_SCHEMA QUERY (T-SQL):
#   Uses TABLE_SCHEMA and COLUMN_NAME,DATA_TYPE (same as MySQL)
#   Checks for 'datetime' type (T-SQL) not 'timestamp with time zone' (PostgreSQL)
#
# GCS WRITE BEHAVIOR: same as Pattern 1
# ============================================================

import prefect
from prefect import Task

import pyodbc
import pandas as pd
import numpy as np
import sqlalchemy as SA
from datetime import timedelta, date, datetime

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

import uuid
import sys

sys.path.append('./')
from config import *


# ============================================================
# [SECTION A] main_components — คลาสหลักสำหรับ ETL logic (MSSQL)
# ============================================================

# [CLASS] ConnectorDB: จัดการ database connection สำหรับ SQL Server
class ConnectorDB:
    """จัดการ database connection สำหรับ Microsoft SQL Server"""

    def __init__(self):
        pass

    def fn_ConnectMsSQL_Popcorn3(self, p_database):
        """
        สร้าง SQLAlchemy connection ไปยัง MSSQL
        ใช้ FreeTDS ใน production (docker/linux) และ ODBC Driver 17 ใน dev (macOS/Windows)
        Args:
            p_database (str): ชื่อ database
        Returns:
            sqlalchemy.engine.Connection
        """
        logger = prefect.context.get("logger")

        # เลือก driver ตาม environment
        v_driver = 'FreeTDS'
        if not APP_ENV or APP_ENV == 'develop':
            v_driver = 'ODBC Driver 17 for SQL Server'

        url = f"{DB_TYPE}+{DB_ENGINE}://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{p_database}?driver={v_driver}"
        logger.info(f'url: {url}')
        engine = SA.create_engine(url)
        conn = engine.connect()
        return conn

    def fn_ConnectDWH(self, p_database='dwh'):
        """
        สร้าง connection ไปยัง DWH database (optional — ใช้ใน service_27/service_28/service_31)
        บางครั้งใช้สำหรับ read reference data จาก internal DWH
        """
        logger = prefect.context.get("logger")
        v_driver = 'FreeTDS'
        if not APP_ENV or APP_ENV == 'develop':
            v_driver = 'ODBC Driver 17 for SQL Server'
        url = f"{DB_TYPE}+{DB_ENGINE}://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{p_database}?driver={v_driver}"
        engine = SA.create_engine(url)
        conn = engine.connect()
        return conn


# [CLASS] ExtractSourceData: สร้าง incremental SQL query และดึงข้อมูลจาก MSSQL
class ExtractSourceData:
    """สร้าง T-SQL query แบบ incremental"""

    def __init__(self):
        self.connectdb = ConnectorDB()

    def fn_Ingest_Mssql(
        self,
        p_database='ERP',     # ชื่อ database เช่น 'ERP', 'svc_28_db'
        p_tablename='',        # ชื่อ table
        p_createdate='ftCreateDate',
        p_updatedate='ftUpdateDate',
        p_backdate=-1,
        p_timezone=0,          # timezone offset (โดยมากเป็น 0 สำหรับ MSSQL)
        p_startdate='',
        p_enddate='',
        p_schema='dbo',        # T-SQL schema (default: dbo)
        p_query_join="",
        p_tablename_join=""
    ):
        """
        ดึงข้อมูลจาก MSSQL แบบ incremental (T-SQL syntax)
        ข้อแตกต่างจาก PostgreSQL/MySQL:
        - ใช้ ISNULL() แทน COALESCE()/IFNULL()
        - ใช้ DATEPART(YEAR/MONTH/DAY, ...) แทน EXTRACT()/YEAR()
        - ใช้ CONVERT(DATE, ...) แทน CAST(... AS DATE)
        - ใช้ DATEADD(DAY, N, GETDATE()) สำหรับ backdate filter
        Returns:
            tuple: (df_data, df_datatype_int, df_datatype_bit)
        """
        logger = prefect.context.get("logger")
        conn = self.connectdb.fn_ConnectMsSQL_Popcorn3(p_database)
        p_backdate = int(p_backdate)

        # ──────────────────────────────────────────────────────
        # Step 1: ตรวจสอบ data type ของทุก column (T-SQL INFORMATION_SCHEMA)
        # ──────────────────────────────────────────────────────
        sql_check_datatype = """
            SELECT COLUMN_NAME, DATA_TYPE
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_SCHEMA = '{schema}' AND TABLE_NAME = '{tablename}'
        """.format(schema=p_schema, tablename=p_tablename)

        df_check_datatype = pd.read_sql(sql_check_datatype, conn)
        df_datatype_int = df_check_datatype[df_check_datatype['DATA_TYPE'].isin(['int', 'bigint', 'smallint', 'tinyint'])]
        df_datatype_bit = df_check_datatype[df_check_datatype['DATA_TYPE'].isin(['bit'])]

        # ──────────────────────────────────────────────────────
        # Step 2: สร้าง SELECT clause (T-SQL syntax)
        # ──────────────────────────────────────────────────────
        if p_query_join != "":
            sql_select = """SELECT A.*,B.{createdate},B.{updatedate} """
            sql_from = p_query_join
        else:
            if p_createdate != "" and p_updatedate != "":
                sql_select = """SELECT * """
                sql_from = """FROM [{schema}].[{tablename}] AS B """
            else:
                sql_select = """SELECT *,
                    GETDATE() AS ftCreateDate, GETDATE() AS ftUpdateDate,
                    DATEPART(YEAR, GETDATE()) AS calendar_year,
                    DATEPART(MONTH, GETDATE()) AS month_no,
                    DATEPART(DAY, GETDATE()) AS day_of_month """
                sql_from = """FROM [{schema}].[{tablename}] AS B """

        sql_where = ''
        sql_daily = ''

        # ──────────────────────────────────────────────────────
        # Step 3: ตรวจสอบ data type ของ date column
        # ──────────────────────────────────────────────────────
        if p_createdate != "" and p_updatedate != "":
            if p_query_join != "":
                p_tablename = p_tablename_join
                sql_check_date = """
                    SELECT DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS
                    WHERE TABLE_SCHEMA = '{schema}' AND TABLE_NAME = '{tablename}'
                      AND COLUMN_NAME = '{createdate}'
                """.format(schema=p_schema, tablename=p_tablename, createdate=p_createdate)
                df_check_date = pd.read_sql(sql_check_date, conn)
                datetype = df_check_date.DATA_TYPE[0]
            else:
                df_check_date = df_check_datatype[df_check_datatype['COLUMN_NAME'] == p_createdate].reset_index(drop=True)
                datetype = df_check_date.DATA_TYPE[0]

            if datetype == 'datetime' or datetype == 'datetime2' or datetype == 'date':
                # T-SQL: DATEPART สำหรับ partition columns
                sql_select += ',DATEPART(YEAR, ISNULL(B.{updatedate}, B.{createdate})) AS calendar_year '
                sql_select += ',DATEPART(MONTH, ISNULL(B.{updatedate}, B.{createdate})) AS month_no '
                sql_select += ',DATEPART(DAY, ISNULL(B.{updatedate}, B.{createdate})) AS day_of_month '
                sql_where_createdate = 'B.{createdate}'
                sql_where_updatedate = 'B.{updatedate}'
            else:
                return 'Not datetype data!'

            # สร้าง WHERE date filter (T-SQL syntax)
            if p_startdate != '' and p_enddate != '':
                sql_where = 'WHERE '
                sql_daily = """(CONVERT(DATE, ISNULL(""" + sql_where_updatedate + """,""" + sql_where_createdate + """)) BETWEEN '{startdate}' AND '{enddate}')"""
            else:
                if p_backdate < 0:
                    operator = ">" if p_backdate < -1 else "="
                    sql_where = "WHERE "
                    # T-SQL: DATEADD สำหรับ backdate
                    sql_daily = """(CONVERT(DATE, ISNULL(""" + sql_where_updatedate + """,""" + sql_where_createdate + """)) """ + operator + """ CONVERT(DATE, DATEADD(DAY, {backdate}, GETDATE())))"""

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

    def fn_Ingest_Mssql_Fillter(
        self, p_database='ERP', p_tablename='',
        p_createdate='ftCreateDate', p_updatedate='ftUpdateDate',
        p_backdate=-1, p_timezone=0, p_startdate='', p_enddate='',
        p_schema='dbo', p_query_join="", p_tablename_join="", p_fillter=""
    ):
        """
        Extended version ของ fn_Ingest_Mssql พร้อม additional WHERE filter
        ใช้ใน service_26 สำหรับ filter เพิ่มเติมเช่น project_id, status
        Args:
            p_fillter (str): additional WHERE clause เช่น "AND ProjectID = '001'"
        """
        # เหมือน fn_Ingest_Mssql แต่ append p_fillter ต่อท้าย WHERE clause
        pass  # implementation เหมือน fn_Ingest_Mssql + p_fillter

    def fn_Ingest_Mssql_Column(
        self, p_database='ERP', p_tablename='', p_column='*',
        p_createdate='ftCreateDate', p_updatedate='ftUpdateDate',
        p_backdate=-1, p_timezone=0, p_startdate='', p_enddate='',
        p_schema='dbo', p_query_join="", p_tablename_join=""
    ):
        """
        Variant สำหรับ select เฉพาะบาง column (custom projection)
        ใช้ใน service_26 สำหรับ table ขนาดใหญ่ที่ไม่ต้องการทุก column
        Args:
            p_column (str): comma-separated column list เช่น 'id, name, createdate'
        """
        pass  # implementation เหมือน fn_Ingest_Mssql แต่ใช้ p_column แทน *


# [CLASS] TransformData: แปลง data types, จัดการ NULL values, lowercase column names
class TransformData:
    """แปลง DataFrame (MSSQL)"""

    def __init__(self):
        pass

    def fn_Transform_To_String(self, p_dataframe: pd.DataFrame):
        """
        แปลง DataFrame จาก MSSQL
        หมายเหตุ: MSSQL bit column ส่งมาเป็น bool หรือ int โดยตรง ไม่ใช่ bytes
        ดังนั้นบางกรณีไม่ต้องใช้ ord()
        """
        logger = prefect.context.get("logger")
        logger.info('Start: fn_Transform_To_String')

        df_source = p_dataframe[0]
        df_datatype_int = p_dataframe[1]
        df_datatype_bit = p_dataframe[2]

        # MSSQL bit type → handle ตาม driver
        if not df_datatype_bit.empty:
            try:
                df_source[df_datatype_bit.COLUMN_NAME] = df_source[df_datatype_bit.COLUMN_NAME].applymap(ord)
                df_source[df_datatype_bit.COLUMN_NAME] = np.where(
                    df_source[df_datatype_bit.COLUMN_NAME] == 0, 'false', 'true')
            except TypeError:
                # MSSQL ผ่าน pyodbc อาจส่ง bool ตรงๆ
                df_source[df_datatype_bit.COLUMN_NAME] = df_source[df_datatype_bit.COLUMN_NAME].astype(str)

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
        df = df.replace('', np.nan)

        df.columns = df.columns.str.lower()
        return df


# [CLASS] LoadSourceData: เขียน DataFrame ลง GCS
class LoadSourceData:
    """เขียน DataFrame ลง GCS (identical to Pattern 1)"""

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


# [TASK CLASS] Extract: Prefect Task สำหรับ extract ข้อมูลจาก MSSQL
class Extract(Task):
    """Prefect Task — wraps ExtractSourceData.fn_Ingest_Mssql"""

    def run(
        self,
        p_database,
        p_tablename,
        p_createdate='ftCreateDate',
        p_updatedate='ftUpdateDate',
        p_backdate=1,
        p_timezone=0,
        p_startdate='',
        p_enddate='',
        p_schema='dbo',
        p_query_join='',
        p_tablename_join='',
        **kwargs
    ):
        """ดึงข้อมูลจาก MSSQL และ return (df, df_datatype_int, df_datatype_bit)"""
        extracted = ExtractSourceData()
        logger = prefect.context.get("logger")

        try:
            df, df_datatype_int, df_datatype_bit = extracted.fn_Ingest_Mssql(
                p_database, p_tablename, p_createdate, p_updatedate,
                p_backdate, p_timezone, p_startdate, p_enddate,
                p_schema, p_query_join, p_tablename_join
            )
            logger.info(f"Extract data source database {p_database} table {p_tablename}")
            if not df.empty:
                logger.info('Rows: ' + str(len(df)) + ' , Columns: ' + str(df.shape[1]))
                logger.info(pd.concat([df.iloc[:1], df.tail(1)]))

        except Exception as e:
            logger.error("Error: " + str(e))

        return df, df_datatype_int, df_datatype_bit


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
                logger.info(pd.concat([df.iloc[:1], df.tail(1)]))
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
            logger.info(f"Load data to bucket {p_source_type} table {p_tablename}")
            if not p_dataframe.empty:
                logger.info('Rows: ' + str(len(p_dataframe)) + ' , Columns: ' + str(p_dataframe.shape[1]))
                logger.info(pd.concat([p_dataframe.iloc[:1], p_dataframe.tail(1)]))
            message = loaded.fn_Load_To_Datalake_GCP(p_source_type, p_tablename, p_dataframe)
        except Exception as e:
            logger.error("Error: " + str(e))
        return message
