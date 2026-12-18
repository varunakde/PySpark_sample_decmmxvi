import argparse
import yaml
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def get_spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("DailyS3ToRawIngestion")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.spark_catalog", "org.apache.iceberg.spark.SparkSessionCatalog")
        .config("spark.sql.catalog.spark_catalog.type", "hive")
        .config("spark.sql.catalog.source_cat", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.source_cat.type", "hadoop")
        .config("spark.sql.catalog.source_cat.warehouse", "s3a://my-data-lake-bucket/source/iceberg_warehouse")
        .getOrCreate()
    )


def add_audit_columns(df, batch_date: str, source_name: str):
    return (
        df.withColumn("_ingestion_ts", F.current_timestamp())
        .withColumn("_batch_date", F.to_date(F.lit(batch_date)))
        .withColumn("_source_file", F.lit(source_name))
    )


def ingest_csv(spark: SparkSession, path: str, target_table: str, batch_date: str):
    df = (
        spark.read.option("header", "true")
        .option("inferSchema", "true")
        .csv(path)
    )
    df_raw = add_audit_columns(df, batch_date, path)
    df_raw.writeTo(target_table).overwritePartitions()


def ingest_json(spark: SparkSession, path: str, target_table: str, batch_date: str):
    df = spark.read.json(path)
    df = df.withColumn("event_ts", F.to_timestamp("event_ts"))
    df_raw = add_audit_columns(df, batch_date, path)
    df_raw.writeTo(target_table).overwritePartitions()


def ingest_iceberg(spark: SparkSession, source_table: str, target_table: str, batch_date: str):
    # Read daily slice from source Iceberg table backed by Parquet on S3
    df = spark.table(source_table).filter(F.col("order_date") == batch_date)
    df = df.withColumn("order_date", F.to_date("order_date"))
    df_raw = add_audit_columns(df, batch_date, source_table)
    df_raw.writeTo(target_table).overwritePartitions()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch_date", required=True, help="Execution date YYYY-MM-DD")
    parser.add_argument("--config", default="src/config/pipeline_config.yaml")
    args = parser.parse_args()

    with open(args.config, "r") as f:
        cfg = yaml.safe_load(f)

    spark = get_spark_session()

    csv_path = cfg["s3_sources"]["customers_csv"].replace("{{ ds }}", args.batch_date)
    json_path = cfg["s3_sources"]["events_json"].replace("{{ ds }}", args.batch_date)
    iceberg_src = cfg["s3_sources"]["orders_iceberg_table"]

    ingest_csv(spark, csv_path, cfg["target_raw_tables"]["customers"], args.batch_date)
    ingest_json(spark, json_path, cfg["target_raw_tables"]["events"], args.batch_date)
    ingest_iceberg(spark, iceberg_src, cfg["target_raw_tables"]["orders"], args.batch_date)

    spark.stop()


if __name__ == "__main__":
    main()
