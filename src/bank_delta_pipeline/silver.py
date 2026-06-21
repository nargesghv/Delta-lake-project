from pyspark.sql import SparkSession
from pyspark.sql.functions import col, row_number
from pyspark.sql.window import Window

from bank_delta_pipeline.config import PipelineConfig


def build_silver_transactions(spark: SparkSession, config: PipelineConfig) -> None:
    bronze_df = spark.read.format("delta").load(config.bronze_transactions)

    dedup_window = Window.partitionBy("transaction_id").orderBy(col("ingestion_time").desc())

    silver_df = (
        bronze_df
        .filter(col("transaction_id").isNotNull())
        .filter(col("customer_id").isNotNull())
        .filter(col("account_id").isNotNull())
        .filter(col("amount").isNotNull())
        .filter(col("amount") >= 0)
        .withColumn("rn", row_number().over(dedup_window))
        .filter(col("rn") == 1)
        .drop("rn")
    )

    silver_df.write.format("delta").mode("overwrite").save(config.silver_transactions)


def build_silver_customers(spark: SparkSession, config: PipelineConfig) -> None:
    bronze_df = spark.read.format("delta").load(config.bronze_customers)

    silver_df = (
        bronze_df
        .filter(col("customer_id").isNotNull())
        .dropDuplicates(["customer_id"])
    )

    silver_df.write.format("delta").mode("overwrite").save(config.silver_customers)
