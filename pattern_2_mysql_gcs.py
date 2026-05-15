# ============================================================
# PATTERN 2: MySQL → GCS (Hive-partitioned Parquet)
# ============================================================
# REPOS USING THIS PATTERN (5 repos):
#   service_21, service_22, service_23, service_24, service_25
#
# WHAT MAKES THIS PATTERN DISTINCT:
#   - Source: MySQL via SQLAlchemy (pymysql driver)
#   - SQL dialect: MySQL syntax — IFNULL(), YEAR(), MONTH(), DAY(),
#     DATE_FORMAT(), DATE_ADD(...INTERVAL), FROM_UNIXTIME()
#   - INFORMATION_SCHEMA uses TABLE_SCHEMA (not table_catalog) and
#     DATA_TYPE (capitalized) vs PostgreSQL's data_type
#   - Connector: fn_ConnectMySQL_Losaapp (primary) + fn_ConnectMySQL_Database1 (secondary)
#   - service_24 also has Google Sheets sub-pattern (see below)
#
# VARYING PARAMETERS PER REPO:
# +-------------------+------------------+---------------+---------------+
# | Repo              | DB_NAME (config) | p_createdate  | p_timezone    |
# +-------------------+------------------+---------------+---------------+
# | service_21        | svc_21_db        | ftCreateDate  | 0             |
# | service_22        | svc_22_db        | ftCreateDate  | 7             |
# | service_23        | svc_23_db        | ftCreateDate  | 0             |
# | service_24        | svc_24_db        | ftCreateDate  | 0             |
# | service_25        | svc_25_db        | created_date  | 0             |
# +-------------------+------------------+---------------+---------------+
#
# GOOGLE SHEETS SUB-PATTERN (service_24 only):
#   - Uses Google Drive API + Sheets API to read data
#   - Separate task files: tasks_service_24_sheet_*.py
#   - Load method: fn_Load_GoogleSheet_To_Datalake (different GCS path)
#   - GCS path: gs://{GCP_BUCKET}/{GCP_BUCKET_PARQUET}/{GCP_BUCKET_GOOGLESHEET}/{tablename}
# ============================================================

import prefect
from prefect import Task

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
# [SECTION A] main_components — คลาสหลักสำหรับ ETL logic (MySQL)
# ============================================================

# [CLASS] ConnectorDB: จัดการ database connection สำหรับ MySQL
class ConnectorDB:
    """จัดการ database connection สำหรับ MySQL"""

    def __init__(self):
        pass

    def fn_ConnectMySQL_Losaapp(self, p_database):
        """
        สร้าง SQLAlchemy connection ไปยัง MySQL (primary database)
        Args:
            p_database (str): ชื่อ database
        Returns:
            sqlalchemy.engine.Connection
        """
        logger = prefect.context.get("logger")
        # DB_TYPE='mysql', DB_DRIVER='pymysql' ใน config
        connectionstring = f"{DB_TYPE}+{DB_DRIVER}://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
        logger.info('Connect MySQL: ' + connectionstring)
        engine = SA.create_engine(connectionstring)
        conn = engine.connect()
        return conn

    def fn_ConnectMySQL_Database1(self, p_database):
        """
        สร้าง SQLAlchemy connection ไปยัง MySQL (secondary database)
        ใช้กรณีที่ repo มี 2 database เช่น Losaapp + secondary source
        """
        logger = prefect.context.get("logger")
        connectionstring = f"{DB_TYPE}+{DB_DRIVER}://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
        logger.info('Connect MySQL Database1: ' + connectionstring)
        engine = SA.create_engine(connectionstring)
        conn = engine.connect()
        return conn


# [CLASS] ExtractSourceData: สร้าง incremental SQL query และดึงข้อมูลจาก MySQL
class ExtractSourceData:
    """สร้าง MySQL SQL query แบบ incremental"""

    def __init__(self):
        self.connectdb = ConnectorDB()

    def fn_Ingest_Mysql_GCP(
        self,
        p_database,           # ชื่อ database
        p_tablename,          # ชื่อ table
        p_createdate='ftCreateDate',  # column created timestamp
        p_updatedate='ftUpdateDate',  # column updated timestamp
        p_backdate=-1,        # จำนวนวันย้อนหลัง
        p_timezone=0,         # timezone offset (0 หรือ 7)
        p_startdate='',       # range load start date
        p_enddate='',         # range load end date
        p_query_join="",      # custom JOIN SQL fragment
        p_tablename_join=""   # table name สำหรับ join
    ):
        """
        ดึงข้อมูลจาก MySQL แบบ incremental
        ข้อแตกต่างจาก PostgreSQL:
        - ใช้ IFNULL() แทน COALESCE()
        - ใช้ YEAR(), MONTH(), DAY() แทน EXTRACT()
        - ใช้ FROM_UNIXTIME() สำหรับ unix timestamp
        - ใช้ DATE_FORMAT() + DATE_ADD() สำหรับ date filter
        Returns:
            tuple: (df_data, df_datatype_int, df_datatype_bit)
        """
        logger = prefect.context.get("logger")
        conn = self.connectdb.fn_ConnectMySQL_Losaapp(p_database)
        p_backdate = int(p_backdate)

        # ──────────────────────────────────────────────────────
        # Step 1: ตรวจสอบ data type ของทุก column
        # MySQL ใช้ TABLE_SCHEMA และ DATA_TYPE (uppercase)
        # ──────────────────────────────────────────────────────
        sql_check_datatype = """
            SELECT COLUMN_NAME, DATA_TYPE
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_SCHEMA = '{database}'
              AND table_name = '{tablename}'
        """.format(database=p_database, tablename=p_tablename)

        df_check_datatype = pd.read_sql(sql_check_datatype, conn)
        df_datatype_int = df_check_datatype[df_check_datatype['DATA_TYPE'].isin(['int'])]
        df_datatype_bit = df_check_datatype[df_check_datatype['DATA_TYPE'].isin(['bit'])]

        # ──────────────────────────────────────────────────────
        # Step 2: สร้าง SELECT clause (MySQL syntax)
        # ──────────────────────────────────────────────────────
        if p_query_join != "":
            sql_select = """SELECT A.*,B.{createdate},B.{updatedate} """
            sql_from = p_query_join
        else:
            if p_createdate != "" and p_updatedate != "":
                sql_select = """SELECT * """
                sql_from = """FROM {tablename} AS B """
            else:
                # table ไม่มี date column → ใช้ DATE_ADD(NOW(), INTERVAL 7 HOUR) เป็น default
                sql_select = """SELECT *,
                    DATE_ADD(NOW(), INTERVAL 7 HOUR) AS ftCreateDate,
                    DATE_ADD(NOW(), INTERVAL 7 HOUR) AS ftUpdateDate,
                    YEAR(DATE_ADD(NOW(), INTERVAL 7 HOUR)) AS calendar_year,
                    MONTH(DATE_ADD(NOW(), INTERVAL 7 HOUR)) AS month_no,
                    DAY(DATE_ADD(NOW(), INTERVAL 7 HOUR)) AS day_of_month """
                sql_from = """FROM {tablename} AS B """

        sql_where = ''
        sql_daily = ''

        # ──────────────────────────────────────────────────────
        # Step 3: ตรวจสอบ data type ของ date column และสร้าง WHERE clause
        # ──────────────────────────────────────────────────────
        if p_createdate != "" and p_updatedate != "":
            if p_query_join != "":
                p_tablename = p_tablename_join
                sql_check_date = """
                    SELECT DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS
                    WHERE TABLE_SCHEMA = '{database}' AND table_name = '{tablename}'
                      AND COLUMN_NAME = '{createdate}'
                """.format(database=p_database, tablename=p_tablename, createdate=p_createdate)
                df_check_date = pd.read_sql(sql_check_date, conn)
                datetype = df_check_date.DATA_TYPE[0]
            else:
                df_check_date = df_check_datatype[df_check_datatype['COLUMN_NAME'] == p_createdate].reset_index(drop=True)
                datetype = df_check_date.DATA_TYPE[0]

            if datetype == 'datetime':
                # datetime column → ใช้ YEAR(), MONTH(), DAY(), DATE_FORMAT()
                sql_select += ',YEAR(IFNULL({updatedate},{createdate})) AS calendar_year '
                sql_select += ',MONTH(IFNULL({updatedate},{createdate})) AS month_no '
                sql_select += ',DAY(IFNULL({updatedate},{createdate})) AS day_of_month '
                sql_where_createdate = '{createdate}'
                sql_where_updatedate = '{updatedate}'

            elif datetype == 'int':
                # unix timestamp column → ใช้ FROM_UNIXTIME()
                sql_select += ',CAST(YEAR(FROM_UNIXTIME(IFNULL({updatedate},{createdate}))) AS UNSIGNED) AS calendar_year '
                sql_select += ',CAST(MONTH(FROM_UNIXTIME(IFNULL({updatedate},{createdate}))) AS UNSIGNED) AS month_no '
                sql_select += ',CAST(DAY(FROM_UNIXTIME(IFNULL({updatedate},{createdate}))) AS UNSIGNED) AS day_of_month '
                sql_where_createdate = 'FROM_UNIXTIME({createdate})'
                sql_where_updatedate = 'FROM_UNIXTIME({updatedate})'
            else:
                return 'Not datetype data!'

            # สร้าง WHERE date filter (MySQL syntax ใช้ %% เพื่อ escape % ใน .format())
            if p_startdate != '' and p_enddate != '':
                sql_where = 'WHERE '
                sql_daily = """(DATE_FORMAT(DATE_ADD(IFNULL(""" + sql_where_updatedate + """,""" + sql_where_createdate + """),INTERVAL {timezone} HOUR),"%%Y-%%m-%%d") BETWEEN "{startdate}" AND "{enddate}")"""
            else:
                if p_backdate < 0:
                    operator = " > " if p_backdate < -1 else " = "
                    sql_where = " WHERE "
                    sql_daily = """(DATE_FORMAT(DATE_ADD(IFNULL(""" + sql_where_updatedate + """,""" + sql_where_createdate + """),INTERVAL {timezone} HOUR),"%%Y-%%m-%%d") """ + operator + """ DATE_ADD(DATE_FORMAT(DATE_ADD(NOW(),INTERVAL 7 HOUR),"%%Y-%%m-%%d"),INTERVAL {backdate} DAY))"""

        # ──────────────────────────────────────────────────────
        # Step 4: รวม query และดึงข้อมูล
        # ──────────────────────────────────────────────────────
        sql_full = sql_select + sql_from + sql_where + sql_daily
        sql_full = sql_full.format(
            tablename=p_tablename, createdate=p_createdate, updatedate=p_updatedate,
            timezone=p_timezone, backdate=p_backdate, startdate=p_startdate, enddate=p_enddate
        )
        logger.info(sql_full)
        df = pd.read_sql(sql_full, conn)

        return df, df_datatype_int, df_datatype_bit

    def fn_Ingest_ALL_Mysql(self, p_database, p_tablename):
        """
        ดึงข้อมูลทั้ง table โดยไม่มี date filter (full load)
        ใช้ใน service_22, service_25 สำหรับ master/lookup tables
        """
        logger = prefect.context.get("logger")
        conn = self.connectdb.fn_ConnectMySQL_Losaapp(p_database)
        sql_full = f"SELECT * FROM {p_tablename}"
        logger.info(sql_full)
        df = pd.read_sql(sql_full, conn)
        df_check = pd.DataFrame(columns=['COLUMN_NAME'])
        return df, df_check, df_check


# [CLASS] TransformData: แปลง data types, จัดการ NULL values, lowercase column names
class TransformData:
    """แปลง DataFrame ให้อยู่ในรูปแบบ string"""

    def __init__(self):
        pass

    def fn_Transform_To_String(self, p_dataframe: pd.DataFrame):
        """
        แปลง DataFrame (รองรับทั้ง tuple จาก MySQL และ DataFrame โดยตรง)
        - MySQL pattern ใช้ COLUMN_NAME (uppercase) ต่างจาก PostgreSQL ที่ใช้ column_name
        """
        logger = prefect.context.get("logger")
        logger.info('Start: fn_Transform_To_String')

        df_source = p_dataframe[0]
        df_datatype_int = p_dataframe[1]
        df_datatype_bit = p_dataframe[2]

        # bit column: MySQL ส่งเป็น bytes → ใช้ ord() แปลงเป็น int ก่อน
        df_source[df_datatype_bit.COLUMN_NAME] = df_source[df_datatype_bit.COLUMN_NAME].applymap(ord)
        df_source[df_datatype_bit.COLUMN_NAME] = np.where(df_source[df_datatype_bit.COLUMN_NAME] == 0, 'false', 'true')

        # int column → Int64
        df_source[df_datatype_int.COLUMN_NAME] = df_source[df_datatype_int.COLUMN_NAME].astype("Int64")

        # แปลงทุก column เป็น string ยกเว้น partition columns
        df = df_source.astype({
            col: str for col in df_source.columns.difference(["calendar_year", "month_no", "day_of_month"])
        })

        # normalize null values
        df = df.replace('NaT', np.nan)
        df = df.replace('None', np.nan)
        df = df.replace('NaN', np.nan)
        df = df.replace('nan', np.nan)
        df = df.replace('<NA>', np.nan)

        df.columns = df.columns.str.lower()
        return df


# [CLASS] LoadSourceData: เขียน DataFrame ลง GCS เป็น Parquet แบบ partitioned
class LoadSourceData:
    """เขียน DataFrame ลง GCS"""

    def __init__(self):
        pass

    def fn_Load_To_Datalake_GCP(self, p_database, p_tablename, p_dataframe: pd.DataFrame):
        """
        เขียน DataFrame ลง GCS (standard application path)
        Path: gs://{GCP_BUCKET}/{GCP_BUCKET_PARQUET}/{GCP_BUCKET_APPLICATION}/{p_tablename}
        """
        logger = prefect.context.get("logger")
        logger.info('Start: fn_Load_To_Datalake_GCP')
        target_path = f"gs://{GCP_BUCKET}/{GCP_BUCKET_PARQUET}/{GCP_BUCKET_APPLICATION}/{p_tablename}"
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

    def fn_Load_GoogleSheet_To_Datalake(self, p_tablename, p_dataframe: pd.DataFrame):
        """
        เขียนข้อมูลจาก Google Sheets ลง GCS (ใช้ใน service_24 เท่านั้น)
        Path ต่างจาก application path — ใช้ GCP_BUCKET_GOOGLESHEET แทน GCP_BUCKET_APPLICATION
        Path: gs://{GCP_BUCKET}/{GCP_BUCKET_PARQUET}/{GCP_BUCKET_GOOGLESHEET}/{p_tablename}
        """
        if not p_dataframe.empty:
            logger = prefect.context.get("logger")
            logger.info('Start: fn_Load_GoogleSheet_To_Datalake')
            target_path = f"gs://{GCP_BUCKET}/{GCP_BUCKET_PARQUET}/{GCP_BUCKET_GOOGLESHEET}/{p_tablename}"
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


# [TASK CLASS] Extract: Prefect Task สำหรับ extract ข้อมูลจาก MySQL
class Extract(Task):
    """Prefect Task — wraps ExtractSourceData.fn_Ingest_Mysql_GCP"""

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
        p_schema='dbo',        # ไม่ได้ใช้ใน MySQL แต่คง signature ไว้เพื่อ compatibility
        p_query_join='',
        p_tablename_join='',
        **kwargs
    ):
        """ดึงข้อมูลจาก MySQL และ return (df, df_datatype_int, df_datatype_bit)"""
        extracted = ExtractSourceData()
        logger = prefect.context.get("logger")

        try:
            df, df_datatype_int, df_datatype_bit = extracted.fn_Ingest_Mysql_GCP(
                p_database, p_tablename, p_createdate, p_updatedate,
                p_backdate, p_timezone, p_startdate, p_enddate,
                p_query_join, p_tablename_join
            )
            logger.info(f"Extract data source database {p_database} table {p_tablename}")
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


# ============================================================
# [SECTION C] Google Sheets Sub-Pattern (service_24 only)
# ============================================================
# service_24 มี task files แยกสำหรับ Google Sheets:
#   - tasks_service_24_sheet_sourcesummaryactiveuser.py
#   - tasks_service_24_sheet_sourcesummarytotaldeletion.py
#   - tasks_service_24_sheet_sourcesummarytotaldownload.py
#
# แต่ละไฟล์มี Extract task ที่:
#   1. ใช้ google-svc_02_db + googleapiclient.discovery สร้าง Sheets service
#   2. อ่านข้อมูลจาก SAMPLE_SPREADSHEET_ID และ RANGE ที่ระบุ
#   3. ตรวจ modifiedTime จาก Drive API เพื่อ skip ถ้าไม่มีการเปลี่ยนแปลง
#   4. แปลง sheet values เป็น DataFrame พร้อม partition columns
#   5. เรียก fn_Load_GoogleSheet_To_Datalake แทน fn_Load_To_Datalake_GCP
#
# Canonical skeleton:
# ──────────────────────────────────────────────────────────
# class Extract_<SheetName>(Task):
#     def run(self):
#         bi_scopes = ['https://www.googleapis.com/svc_02_db/drive.metadata.readonly',
#                      'https://www.googleapis.com/svc_02_db/spreadsheets']
#         bi_creds = service_account.Credentials.from_service_account_file(
#                         BI_SERVICE_ACCOUNT, scopes=bi_scopes)
#         SAMPLE_SPREADSHEET_ID = '<SPREADSHEET_ID>'
#         service = build('drive', 'v3', credentials=bi_creds)
#         results_drive = service.files().get(fileId=SAMPLE_SPREADSHEET_ID,
#                             fields="id,name,modifiedTime").execute()
#         ModifiedTime = results_drive['modifiedTime']  # ตรวจสอบว่ามีการแก้ไขหรือไม่
#         RANGE = '<SheetName>!A:G'
#         service_sheet = build('sheets', 'v4', credentials=bi_creds)
#         result = service_sheet.spreadsheets().values().get(
#                     spreadsheetId=SAMPLE_SPREADSHEET_ID, range=RANGE).execute()
#         values = result.get('values', [])
#         df = pd.DataFrame(values[1:], columns=values[0])
#         # เพิ่ม partition columns จาก ModifiedTime
#         df['calendar_year'] = ModifiedTime.year
#         df['month_no'] = ModifiedTime.month
#         df['day_of_month'] = ModifiedTime.day
#         return df
# ──────────────────────────────────────────────────────────
