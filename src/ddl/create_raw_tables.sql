CREATE DATABASE IF NOT EXISTS raw_db;

CREATE TABLE IF NOT EXISTS raw_db.raw_customers (
    customer_id INT,
    first_name STRING,
    last_name STRING,
    email STRING,
    country STRING,
    signup_date DATE,
    _ingestion_ts TIMESTAMP,
    _batch_date DATE,
    _source_file STRING
)
USING iceberg
PARTITIONED BY (_batch_date);

CREATE TABLE IF NOT EXISTS raw_db.raw_events (
    event_id STRING,
    customer_id INT,
    event_type STRING,
    device STRING,
    event_ts TIMESTAMP,
    _ingestion_ts TIMESTAMP,
    _batch_date DATE,
    _source_file STRING
)
USING iceberg
PARTITIONED BY (_batch_date);

CREATE TABLE IF NOT EXISTS raw_db.raw_orders (
    order_id STRING,
    customer_id INT,
    order_amount DOUBLE,
    currency STRING,
    order_status STRING,
    order_date DATE,
    _ingestion_ts TIMESTAMP,
    _batch_date DATE,
    _source_file STRING
)
USING iceberg
PARTITIONED BY (_batch_date);
