from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType

spark = (
    SparkSession.builder.appName("GenerateIcebergSample")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.source_cat", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.source_cat.type", "hadoop")
    .config("spark.sql.catalog.source_cat.warehouse", "s3a://my-data-lake-bucket/source/iceberg_warehouse")
    .getOrCreate()
)

schema = StructType([
    StructField("order_id", StringType(), False),
    StructField("customer_id", IntegerType(), False),
    StructField("order_amount", DoubleType(), False),
    StructField("currency", StringType(), False),
    StructField("order_status", StringType(), False),
    StructField("order_date", StringType(), False),
])

data = [
    ("ORD-5001", 1001, 120.50, "USD", "COMPLETED", "2026-12-18"),
    ("ORD-5002", 1002, 45.00, "CAD", "COMPLETED", "2026-12-18"),
    ("ORD-5003", 1003, 210.75, "GBP", "PENDING", "2026-12-18"),
    ("ORD-5004", 1004, 89.99, "USD", "COMPLETED", "2026-12-18"),
    ("ORD-5005", 1005, 310.00, "AUD", "SHIPPED", "2026-12-18"),
    ("ORD-5006", 1006, 64.20, "EUR", "CANCELLED", "2026-12-18"),
    ("ORD-5007", 1007, 150.00, "USD", "COMPLETED", "2026-12-18"),
    ("ORD-5008", 1008, 72.30, "CAD", "SHIPPED", "2026-12-18"),
    ("ORD-5009", 1009, 99.95, "GBP", "COMPLETED", "2026-12-18"),
    ("ORD-5010", 1010, 420.00, "USD", "COMPLETED", "2026-12-18"),
]

df = spark.createDataFrame(data, schema)

spark.sql("CREATE NAMESPACE IF NOT EXISTS source_cat.sales")

df.writeTo("source_cat.sales.orders").using("iceberg").tableProperty("write.format.default", "parquet").createOrReplace()

print("Successfully created 10-record Iceberg table: source_cat.sales.orders")
