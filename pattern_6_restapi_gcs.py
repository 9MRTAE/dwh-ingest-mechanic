# ============================================================
# PATTERN 6: REST API (Bearer / Jira OAuth) → GCS
# ============================================================
# REPOS USING THIS PATTERN (2 repos):
#   service_37, service_38
#
# WHAT MAKES THIS PATTERN DISTINCT:
#   - Source: REST API (HTTP GET with Bearer token)
#   - No database connection — uses requests library
#   - Authentication: OAuth2 Bearer token (service_37) or Jira API token (service_38)
#   - Pagination: both APIs require pagination (p_offset/p_limit or Jira startAt)
#   - Transform: includes fn_Decode_Json for handling malformed JSON
#   - Load: fn_Load_To_Datalake_GCP with clean_partition_path (delete before write)
#
# VARYING PARAMETERS PER REPO:
# +---------------+----------------------+----------------+---------------------------+
# | Repo          | Auth method          | API base URL   | Pagination style          |
# +---------------+----------------------+----------------+---------------------------+
# | service_37   | OAuth2 client_creds  | API_ENDPOINT   | ?offset=N&limit=100       |
# |               | (POST /token)        |                | p_total_name field        |
# | service_38| Jira API token      | JIRA server    | startAt + maxResults      |
# |               | (Basic svc_02_db via SDK) |                | (Jira JIRA() SDK)         |
# +---------------+----------------------+----------------+---------------------------+
#
# GCS PATH FORMAT:
#   service_37:     gs://{GCP_BUCKET}/{GCP_BUCKET_PARQUET}/{GCP_BUCKET_APPLICATION}/
#                         {p_source_type}/{p_module}/
#   service_38: gs://{GCP_BUCKET}/{GCP_BUCKET_PARQUET}/{GCP_BUCKET_APPLICATION}/
#                         {p_source_type}/{p_project}/
# ============================================================

import prefect
from prefect import Task

import pandas as pd
import numpy as np
import requests
import json
from datetime import timedelta, date, datetime

import pyarrow as pa
import pyarrow.dataset as ds

import uuid
import sys
import re

sys.path.append('./')
from config import *


# ============================================================
# [SECTION A] main_components — คลาสหลักสำหรับ ETL logic (REST API)
# ============================================================

# [CLASS] SendAPI: จัดการ service_02 token สำหรับ REST API
class SendAPI:
    """จัดการ API authentication และ data retrieval"""

    def __init__(self):
        pass

    # ──────────────────────────────────────────────────────
    # service_37: OAuth2 client_credentials grant
    # ──────────────────────────────────────────────────────
    def fn_Get_Token(self):
        """
        ดึง Bearer token จาก OAuth2 endpoint (service_37 pattern)
        Config variables:
          API_ENDPOINT, API_FLOWACCOUNT_CLIENT_ID, FLOWACCOUNT_SECRET,
          API_FLOWACCOUNT_GRANT_TYPE, API_FLOWACCOUNT_SCOPE
        Returns:
            str: access_token
        """
        logger = prefect.context.get("logger")
        endpoint = API_ENDPOINT + 'token?Content-Type=application/x-www-form-urlencoded'
        data = {
            'client_id': API_FLOWACCOUNT_CLIENT_ID,
            'client_secret': FLOWACCOUNT_SECRET,
            'grant_type': API_FLOWACCOUNT_GRANT_TYPE,
            'scope': API_FLOWACCOUNT_SCOPE
        }
        response = requests.post(url=endpoint, data=data)
        response_json = response.json()
        return response_json['access_token']

    def fn_Get_Data(self, p_module, p_parameters, p_token):
        """
        ดึงข้อมูลจาก REST API endpoint (service_37 pattern)
        Args:
            p_module (str): API module path เช่น 'billing-notes/'
            p_parameters (str): query string เช่น '?offset=0&limit=100'
            p_token (str): Bearer token
        Returns:
            dict: parsed JSON response
        """
        logger = prefect.context.get("logger")
        endpoint = API_ENDPOINT + p_module + p_parameters
        headers = {"Authorization": "Bearer {token}".format(token=p_token)}
        response = requests.get(endpoint, headers=headers).text
        # clean escape characters ใน JSON response
        response = response.replace("\\", "\\\\").replace("\\\\\"", "")
        data = json.loads(response, strict=False)
        return data


# [CLASS] ExtractSourceData: ดึงข้อมูลจาก API (pagination, date filtering)
class ExtractSourceData:
    """ดึงข้อมูลจาก REST API พร้อม pagination"""

    def __init__(self):
        self.connectdb = None  # REST API ไม่ใช้ DB connection

    # ──────────────────────────────────────────────────────
    # service_38: Jira API extraction
    # ──────────────────────────────────────────────────────
    def fn_Extract_From_Source(v_project, p_backdate, p_startdate, p_enddate):
        """
        ดึงข้อมูล Jira issues ด้วย JQL query (service_38 pattern)
        Args:
            v_project (str): Jira project key เช่น 'bug', 'cs'
            p_backdate (int): จำนวนวันย้อนหลัง
            p_startdate (str): start date 'YYYY-MM-DD'
            p_enddate (str): end date 'YYYY-MM-DD'
        Returns:
            pd.DataFrame: ข้อมูล Jira issues
        """
        from jira import JIRA
        logger = prefect.context.get("logger")
        p_backdate = int(p_backdate)
        p_maxresults = 100
        date_now = str(datetime.now())[:10]

        # สร้าง JQL query ตาม date filter
        auth_token = SendAPI().fn_Get_Token()
        if p_startdate != '' and p_enddate != '':
            jql = f'project={v_project} AND updated >= "{p_startdate}" AND updated <= "{p_enddate}" ORDER BY updated ASC'
        elif p_backdate < 0:
            jql = f'project={v_project} AND updated >= "-{abs(p_backdate)}d" ORDER BY updated ASC'
        else:
            jql = f'project={v_project} ORDER BY updated ASC'

        # Jira SDK pagination
        jira = JIRA(server=JIRA_SERVER, token_auth=auth_token)
        frame = []
        i = 0
        while True:
            issues = jira.search_issues(jql, startAt=i * p_maxresults, maxResults=p_maxresults)
            if not issues:
                break
            for issue in issues:
                fields = issue.fields
                frame.append({
                    'key': issue.key,
                    'id': issue.id,
                    'summary': fields.summary,
                    'status': str(fields.status),
                    'priority': str(fields.priority),
                    'issue_type': str(fields.issuetype),
                    'created': str(fields.created)[:10],
                    'updated': str(fields.updated)[:10],
                    'assignee': str(fields.assignee),
                    'reporter': str(fields.reporter),
                })
            if len(issues) < p_maxresults:
                break
            i += 1

        df = pd.DataFrame(frame)
        if not df.empty:
            df['calendar_year'] = pd.to_datetime(df['updated']).dt.year
            df['month_no'] = pd.to_datetime(df['updated']).dt.month
            df['day_of_month'] = pd.to_datetime(df['updated']).dt.day

        return df


# [CLASS] TransformData: แปลง data types, decode JSON, lowercase columns
class TransformData:
    """แปลง DataFrame จาก REST API"""

    def __init__(self):
        pass

    def fn_Decode_Json(self, s, **kwargs):
        """
        Decode JSON string ที่มี escape characters ผิดปกติ (service_37 pattern)
        ใช้ regex แก้ escape characters ก่อน parse
        """
        regex_replacements = [
            (re.compile(r'([^\\])\\([^\\])'), r'\1\\\\\2'),
            (re.compile(r',(\s*])'), r'\1'),
        ]
        for regex, replacement in regex_replacements:
            s = regex.sub(replacement, s)
        return super().decode(s, **kwargs)

    def fn_Transform_To_String(self, p_dataframe: pd.DataFrame):
        """
        แปลง DataFrame จาก REST API
        service_37: p_dataframe เป็น tuple (df, df_datatype) ที่มี int columns ระบุไว้
        service_38: p_dataframe เป็น DataFrame โดยตรง
        """
        logger = prefect.context.get("logger")
        logger.info('Start: fn_Transform_To_String')

        # service_37 pattern: tuple input
        if isinstance(p_dataframe, tuple):
            df_source = p_dataframe[0]
            df_datatype = p_dataframe[1]

            # round float ก่อน cast เป็น Int64 เพื่อ handle 1.5 → 2
            for col in df_datatype.COLUMN_NAME:
                df_source[col] = pd.to_numeric(df_source[col], errors='coerce')
                df_source[col] = df_source[col].round(0).astype("Int64")
        else:
            # service_38/direct DataFrame pattern
            df_source = p_dataframe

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


# [CLASS] LoadSourceData: เขียน DataFrame ลง GCS (พร้อม clean partition before write)
class LoadSourceData:
    """เขียน DataFrame ลง GCS — ลบ partition เก่าก่อนเขียนใหม่"""

    def __init__(self):
        self.format_type = 'parquet'
        self.partitioning_type = 'hive'
        self.existing_data = 'overwrite_or_ignore'

    def clean_partition_path(fs, path):
        """ลบไฟล์ทั้งหมดใน GCS path ก่อน write ใหม่ (delete before insert)"""
        if fs.exists(path):
            files = fs.ls(path, detail=False)
            for f in files:
                fs.rm(f, recursive=True)
            print(f"Deleted: {path}")
        else:
            print(f"Path not found: {path}")

    def fn_Load_To_Datalake_GCP(self, p_source_type, p_module, p_dataframe: pd.DataFrame):
        """
        เขียน DataFrame ลง GCS (service_37/service_38 pattern)
        ลบ partition เก่าก่อนเขียนใหม่ (clean_partition_path)
        Path: gs://{GCP_BUCKET}/{GCP_BUCKET_PARQUET}/{GCP_BUCKET_APPLICATION}/{p_source_type}/{p_module}/

        Args:
            p_source_type (str): เช่น 'service_37', 'service_38'
            p_module (str): เช่น 'billingnotes', 'bug_project'
        """
        logger = prefect.context.get("logger")
        logger.info('Start: fn_Load_To_Datalake_GCP')

        target_path = f"gs://{GCP_BUCKET}/{GCP_BUCKET_PARQUET}/{GCP_BUCKET_APPLICATION}/{p_source_type}/{p_module}/"
        logger.info(f"Load to: {target_path}")

        try:
            # ลบ partition เก่าก่อน (ต่างจาก Pattern 1/2/3 ที่ใช้ overwrite_or_ignore โดยตรง)
            LoadSourceData.clean_partition_path(GCSFS, target_path)

            ds.write_dataset(
                pa.Table.from_pandas(p_dataframe),
                target_path,
                format='parquet',
                filesystem=GCSFS,
                partitioning_flavor='hive',
                basename_template=str(uuid.uuid4()) + "{i}" + ".parquet",
                partitioning=['calendar_year', 'month_no', 'day_of_month'],
                existing_data_behavior='overwrite_or_ignore',
                max_partitions=100000
            )
        except Exception as e:
            logger.info(f"Error: {e}")


# [CLASS] FlowLog: บันทึก log การรัน flow (optional — ส่วนใหญ่ถูก comment ออก)
class FlowLog:
    def __init__(self):
        pass

    def fn_insert_log(self, p_projectname, p_containername, p_flowname,
                      p_load_row, p_s3_row, p_status, p_error,
                      p_createdate, p_updatedate):
        df = pd.DataFrame({
            'project_nm': [p_projectname], 'container_nm': [p_containername],
            'flow_nm': [p_flowname], 'load_row': [p_load_row], 's3_row': [p_s3_row],
            'activity_sts': [p_status], 'error_desc': [p_error],
            'crtd_dttm': [p_createdate], 'updt_dttm': [p_updatedate]
        })
        df.to_sql('sys_activity_flow', self.conn, schema='los',
                  method=None, index=False, if_exists='append')


# ============================================================
# [SECTION B] tasks_gcp — Prefect Task classes
# ============================================================

datetime_start = str(datetime.today())[0:23]


# [TASK CLASS] Authorization: ดึง Bearer token (service_37 pattern)
class Authorization(Task):
    """Prefect Task — ดึง OAuth2 Bearer token จาก API"""

    def run(self):
        logger = prefect.context.get("logger")
        sendapi = SendAPI()
        auth_token = sendapi.fn_Get_Token()
        return auth_token


# [TASK CLASS] Extract: Prefect Task สำหรับ extract ข้อมูลจาก REST API (pagination)
class Extract(Task):
    """Prefect Task — service_37: paginated REST API; service_38: Jira JQL"""

    def run(self, p_module, p_parameters, p_total_name, p_token):
        """
        service_37 pattern: ดึงข้อมูล paginated REST API
        Args:
            p_module (str): API endpoint path เช่น 'billing-notes/'
            p_parameters (str): query params template เช่น '?status=0&offset={offset}&limit=100'
            p_total_name (str): JSON key สำหรับ total record count เช่น 'total'
            p_token (str): Bearer token จาก Authorization task
        Returns:
            tuple: (df_all_data, df_datatype)
        """
        logger = prefect.context.get("logger")
        sendapi = SendAPI()
        df_final = pd.DataFrame()
        df_datatype = pd.DataFrame(columns=['COLUMN_NAME'])

        try:
            # ดึง total count ก่อน
            data = sendapi.fn_Get_Data(p_module, p_parameters.format(offset=0), p_token)
            total = data.get(p_total_name, 0)
            logger.info(f"Total records: {total}")

            # paginate: 100 records per call
            page_size = 100
            import math
            total_pages = math.ceil(total / page_size)

            for page in range(total_pages):
                offset = page * page_size
                params = p_parameters.format(offset=offset)
                data = sendapi.fn_Get_Data(p_module, params, p_token)

                # แปลง response เป็น DataFrame (key ต่างกันตาม endpoint)
                records = data.get('data', data.get('items', []))
                df_page = pd.DataFrame(records)
                df_final = pd.concat([df_final, df_page], ignore_index=True)

            # เพิ่ม partition columns
            if not df_final.empty:
                df_final['calendar_year'] = datetime.today().year
                df_final['month_no'] = datetime.today().month
                df_final['day_of_month'] = datetime.today().day

            logger.info(f"Total extracted: {len(df_final)}")

        except Exception as e:
            logger.error("Error: " + str(e))

        return df_final, df_datatype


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
        """
        Args:
            p_source_type (str): เช่น 'service_37', 'service_38'
            p_module (str): เช่น 'billingnotes', 'project_name'
        """
        logger = prefect.context.get("logger")
        loaded = LoadSourceData()
        try:
            if not p_dataframe.empty:
                logger.info('Rows: ' + str(len(p_dataframe)) + ' , Columns: ' + str(p_dataframe.shape[1]))
            message = loaded.fn_Load_To_Datalake_GCP(p_source_type, p_module, p_dataframe)
        except Exception as e:
            logger.error("Error: " + str(e))
        return message
