from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, input_file_name

from bank_delta_pipeline.config import PipelineConfig
from bank_delta_pipeline.schemas import transactions_schema


def merge_transaction_updates(spark: SparkSession, config: PipelineConfig) -> None:
    updates_df = (
        spark.read
        .option("header", "true")
        .schema(transactions_schema)
        .csv(config.raw_transaction_updates)
        .withColumn("ingestion_time", current_timestamp())
        .withColumn("source_file", input_file_name())
    )

    target = DeltaTable.forPath(spark, config.silver_transactions)

    (
        target.alias("t")
        .merge(updates_df.alias("s"), "t.transaction_id = s.transaction_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
