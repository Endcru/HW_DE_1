"""ETL новостей: файл выборки -> MinIO -> stg.news -> ods.news -> проверки."""

import csv
import io
import logging
import re
import sys
from datetime import datetime, timedelta
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.python import get_current_context

S3_CONN_ID = "minio_s3"
POSTGRES_CONN_ID = "news_postgres"
SAMPLE_DIR = Path("/opt/airflow/sample_data")
SQL_DIR = Path("/opt/airflow/sql")
FILES = {
    "news_2023_12": "news_2023-12.csv",
    "news_2023_11": "news_2023-11.csv",
}
FIELDS = [
    "Date", "Article_title", "Stock_symbol", "Url", "Publisher", "Author",
    "Article", "Lsa_summary", "Luhn_summary", "Textrank_summary", "Lexrank_summary",
]
RAW_FIELDS = ["Unnamed: 0", *FIELDS]


def read_sql(name):
    return (SQL_DIR / name).read_text()


def object_key(batch_id):
    if batch_id not in FILES:
        raise ValueError(f"Неизвестный batch_id: {batch_id}")
    return f"news/incoming/{batch_id}.csv"


def parse_csv(body):
    csv.field_size_limit(sys.maxsize)
    reader = csv.DictReader(io.StringIO(body.decode("utf-8-sig")))
    if list(reader.fieldnames or []) != RAW_FIELDS:
        raise ValueError(f"Неверные колонки CSV: {reader.fieldnames}")
    rows = []
    for line_number, row in enumerate(reader, start=2):
        if not row["Date"].strip() or not row["Article_title"].strip():
            raise ValueError(f"Пустые Date или Article_title в строке {line_number}")
        rows.append(tuple(row[name] for name in RAW_FIELDS))
    if not rows:
        raise ValueError("Пустая пачка")
    return rows


@dag(
    dag_id="news_etl",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={
        "batch_id": Param("news_2023_12", type="string", enum=list(FILES)),
    },
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=30),
        "execution_timeout": timedelta(minutes=10),
    },
    tags=["de", "hw2"],
)
def news_etl():
    @task
    def upload_to_minio():
        from airflow.models import Variable
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook

        batch_id = get_current_context()["params"]["batch_id"]
        if not isinstance(batch_id, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", batch_id):
            raise ValueError("Некорректный batch_id")
        key = object_key(batch_id)
        csv_bytes = (SAMPLE_DIR / FILES[batch_id]).read_bytes()

        bucket = Variable.get("news_bucket", default_var="landing-zone")
        s3 = S3Hook(aws_conn_id=S3_CONN_ID)
        s3.load_bytes(csv_bytes, key=key, bucket_name=bucket, replace=True)
        logging.info("Uploaded key=%s", key)
        return key

    @task
    def load_stg(key):
        from airflow.models import Variable
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        from psycopg2.extras import execute_values

        bucket = Variable.get("news_bucket", default_var="landing-zone")
        s3 = S3Hook(aws_conn_id=S3_CONN_ID).get_conn()
        body = s3.get_object(Bucket=bucket, Key=key)["Body"]
        try:
            rows = parse_csv(body.read())
        finally:
            body.close()

        conn = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID).get_conn()
        try:
            with conn, conn.cursor() as cur:
                date_index = RAW_FIELDS.index("Date")
                title_index = RAW_FIELDS.index("Article_title")
                execute_values(
                    cur,
                    read_sql("delete_stg.sql"),
                    [(row[date_index], row[title_index]) for row in rows],
                )
                execute_values(cur, read_sql("insert_stg.sql"), rows)
            logging.info("Stg rows=%s key=%s", len(rows), key)
        finally:
            conn.close()
        return len(rows)

    @task
    def load_ods(key, expected):
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        conn = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID).get_conn()
        try:
            with conn, conn.cursor() as cur:
                cur.execute(read_sql("load_ods.sql"))
                inserted = cur.rowcount
            logging.info("Ods inserted=%s expected_file_rows=%s key=%s", inserted, expected, key)
        finally:
            conn.close()
        return expected

    @task
    def check_quality(key, expected):
        from airflow.models import Variable
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        bucket = Variable.get("news_bucket", default_var="landing-zone")
        s3 = S3Hook(aws_conn_id=S3_CONN_ID).get_conn()
        body = s3.get_object(Bucket=bucket, Key=key)["Body"]
        try:
            rows = parse_csv(body.read())
        finally:
            body.close()

        conn = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID).get_conn()
        try:
            with conn, conn.cursor() as cur:
                cur.execute(read_sql("check_not_null.sql"))
                empty_required = cur.fetchall()
                cur.execute(read_sql("check_unique.sql"))
                duplicates = cur.fetchall()
        finally:
            conn.close()

        if len(rows) != expected or empty_required or duplicates:
            raise ValueError(
                f"Проверка не прошла: file={len(rows)} expected={expected} "
                f"empty_required={len(empty_required)} duplicates={len(duplicates)}"
            )
        logging.info("Verified file=%s key=%s", len(rows), key)

    key = upload_to_minio()
    count_stg = load_stg(key)
    count_ods = load_ods(key, count_stg)
    check_quality(key, count_ods)


news_etl()