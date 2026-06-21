from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    TimestampType,
)

transactions_schema = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("account_id", StringType(), False),
    StructField("amount", DoubleType(), True),
    StructField("transaction_type", StringType(), True),
    StructField("transaction_time", TimestampType(), True),
    StructField("merchant", StringType(), True),
])

customers_schema = StructType([
    StructField("customer_id", StringType(), False),
    StructField("customer_name", StringType(), True),
    StructField("region", StringType(), True),
    StructField("customer_status", StringType(), True),
])

clickstream_schema = StructType([
    StructField("event_id", StringType(), False),
    StructField("customer_id", StringType(), True),
    StructField("page", StringType(), True),
    StructField("event_time", TimestampType(), True),
])
