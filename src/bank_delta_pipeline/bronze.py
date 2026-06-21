from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, input_file_name

from bank_delta_pipeline.config import PipelineConfig
from bank_delta_pipeline.schemas import transactions_schema, customers_schema


def ingest_transactions_to_bronze(spark: SparkSession, config: PipelineConfig) -> None:
    df = (
        spark.read
        .option("header", "true")
        .schema(transactions_schema)
        .csv(config.raw_transactions)
        .withColumn("ingestion_time", current_timestamp())
        .withColumn("source_file", input_file_name())
    )

    df.write.format("delta").mode("append").save(config.bronze_transactions)


def ingest_customers_to_bronze(spark: SparkSession, config: PipelineConfig) -> None:
    df = (
        spark.read
        .option("header", "true")
        .schema(customers_schema)
        .csv(config.raw_customers)
        .withColumn("ingestion_time", current_timestamp())
        .withColumn("source_file", input_file_name())
    )

    df.write.format("delta").mode("overwrite").save(config.bronze_customers)
