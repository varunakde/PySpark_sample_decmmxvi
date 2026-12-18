from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": True,
    "email": ["data-alerts@example.com"],
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="daily_s3_to_raw_ingestion",
    default_args=default_args,
    description="Daily ingestion of CSV, JSON, and Iceberg Parquet files from S3 into Raw tables",
    schedule="0 2 * * *",  # Runs daily at 02:00 UTC
    start_date=datetime(2026, 12, 1),
    catchup=False,
    tags=["ingestion", "s3", "iceberg", "raw"],
) as dag:

    # 1. Verify raw target tables exist
    ensure_raw_tables = SQLExecuteQueryOperator(
        task_id="ensure_raw_tables",
        conn_id="spark_sql_default",
        sql="src/sql/create_raw_tables.sql",
    )

    # 2. Wait for CSV, JSON, and Iceberg metadata files to arrive in S3
    wait_for_csv = S3KeySensor(
        task_id="wait_for_customers_csv",
        bucket_name="my-data-lake-bucket",
        bucket_key="landing/customers/dt={{ ds }}/customers.csv",
        aws_conn_id="aws_default",
        timeout=3600,
        poke_interval=60,
    )

    wait_for_json = S3KeySensor(
        task_id="wait_for_events_json",
        bucket_name="my-data-lake-bucket",
        bucket_key="landing/events/dt={{ ds }}/events.json",
        aws_conn_id="aws_default",
        timeout=3600,
        poke_interval=60,
    )

    wait_for_iceberg_metadata = S3KeySensor(
        task_id="wait_for_orders_iceberg",
        bucket_name="my-data-lake-bucket",
        bucket_key="source/iceberg_warehouse/sales/orders/metadata/version-hint.text",
        aws_conn_id="aws_default",
        timeout=3600,
        poke_interval=60,
    )

    # 3. Execute PySpark job to load all 3 sources into raw tables
    run_spark_ingestion = SparkSubmitOperator(
        task_id="run_spark_raw_ingestion",
        application="src/jobs/ingest_raw_sources.py",
        conn_id="spark_default",
        packages="org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2,org.apache.hadoop:hadoop-aws:3.3.4",
        application_args=["--batch_date", "{{ ds }}"],
    )

    # 4. Data Quality row-count validation
    validate_raw_counts = SQLExecuteQueryOperator(
        task_id="validate_raw_counts",
        conn_id="spark_sql_default",
        sql="""
        SELECT
            (SELECT COUNT(*) FROM raw_db.raw_customers WHERE _batch_date = '{{ ds }}') AS cust_cnt,
            (SELECT COUNT(*) FROM raw_db.raw_events WHERE _batch_date = '{{ ds }}') AS evt_cnt,
            (SELECT COUNT(*) FROM raw_db.raw_orders WHERE _batch_date = '{{ ds }}') AS ord_cnt;
        """,
    )

    ensure_raw_tables >> [wait_for_csv, wait_for_json, wait_for_iceberg_metadata] >> run_spark_ingestion >> validate_raw_counts
