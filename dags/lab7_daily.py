import os
import shutil
import subprocess
from pathlib import Path
from datetime import datetime, timedelta, timezone

from airflow.sdk import dag, task


def env(name, default):
    return os.environ.get(name, default)


def duckdb_clean(day):
    import duckdb

    con = duckdb.connect()
    con.execute("LOAD httpfs")
    con.execute(
        "CREATE SECRET s3sec (TYPE s3, KEY_ID "
        f"'{env('S3_ACCESS_KEY', 'studentaccess')}', SECRET "
        f"'{env('S3_SECRET_KEY', 'studentsecretkey')}', ENDPOINT 's3:9000', "
        f"URL_STYLE 'path', USE_SSL false, REGION '{env('S3_REGION', 'stand')}')"
    )
    con.execute(f"SET VARIABLE day = DATE '{day}'")
    con.execute(Path("/opt/jobs/clean.sql").read_text())
    con.close()


def duckdb_load(day):
    import duckdb

    con = duckdb.connect()
    con.execute("LOAD httpfs; LOAD iceberg")
    con.execute(
        "CREATE SECRET s3sec (TYPE s3, KEY_ID "
        f"'{env('S3_ACCESS_KEY', 'studentaccess')}', SECRET "
        f"'{env('S3_SECRET_KEY', 'studentsecretkey')}', ENDPOINT 's3:9000', "
        f"URL_STYLE 'path', USE_SSL false, REGION '{env('S3_REGION', 'stand')}')"
    )
    con.execute("CREATE SECRET ic (TYPE iceberg, TOKEN '', ENDPOINT 'http://catalog:8181/catalog')")
    con.execute("ATTACH 'lake' AS lake (TYPE iceberg, SECRET ic, ACCESS_DELEGATION_MODE 'none')")
    con.execute(f"SET VARIABLE day = DATE '{day}'")
    con.execute("SET VARIABLE hour = -1")
    con.execute(Path("/opt/jobs/iceberg_load.sql").read_text())
    con.close()


def spark_submit(day):
    import pyspark
    spark_home = os.path.dirname(pyspark.__file__)
    binary = os.environ.get("SPARK_SUBMIT") or shutil.which("spark-submit") or os.path.join(spark_home, "bin", "spark-submit")
    env = os.environ.copy()
    env.setdefault("SPARK_HOME", spark_home)
    subprocess.run([binary, "/opt/jobs/aggregate.py", day], check=True, env=env)


def clickhouse_client():
    import clickhouse_connect
    return clickhouse_connect.get_client(
        host=os.environ.get("WAREHOUSE_HOST", "warehouse"),
        port=8123,
        username=os.environ.get("WAREHOUSE_USER", "student"),
        password=os.environ.get("WAREHOUSE_PASSWORD", "student"),
    )


def clickhouse_insert(day):
    client = clickhouse_client()
    sql = Path("/opt/jobs/mart_hourly_load.sql").read_text().replace("{day:Date}", f"'{day}'")
    for statement in sql.split(";"):
        statement = statement.strip()
        if statement:
            client.command(statement)
    client.close()


def clickhouse_value(day, query):
    client = clickhouse_client()
    result = client.query(query.replace("{day:Date}", f"'{day}'"))
    client.close()
    return int(result.result_rows[0][0])


def quality(day):
    required = clickhouse_value(
        day,
        "SELECT count() FROM lake_ice.`clean.events` "
        "WHERE toDate(event_time) = {day:Date} "
        "AND (event_key = '' OR sensor_id = 0)",
    )
    values = clickhouse_value(
        day,
        "SELECT count() FROM lake_ice.`clean.events` "
        "WHERE toDate(event_time) = {day:Date} "
        "AND indoor NOT IN (0, 1)",
    )
    fresh = clickhouse_value(
        day,
        "SELECT if(max(hour) >= toDateTime({day:Date}) + INTERVAL 23 HOUR, 0, 1) "
        "FROM mart.events_hourly WHERE toDate(hour) = {day:Date}",
    )
    print(f"quality day={day} required={required} range={values} stale={fresh}")
    if required or values or fresh:
        raise RuntimeError(
            f"quality failed: required={required} range={values} stale={fresh}"
        )


@dag(
    schedule="30 1 * * *",
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["lab7"],
)
def lab7_daily():
    @task
    def day_of(**context):
        logical = context.get("logical_date") or context["data_interval_start"]
        return (logical - timedelta(days=1)).date().isoformat()

    @task
    def clean(day: str):
        duckdb_clean(day)
        return day

    @task
    def load(day: str):
        duckdb_load(day)
        return day

    @task
    def aggregate(day: str):
        spark_submit(day)
        return day

    @task
    def mart(day: str):
        clickhouse_insert(day)
        return day

    @task
    def check(day: str):
        quality(day)
        return day

    check(mart(aggregate(load(clean(day_of())))))


lab7_daily()
