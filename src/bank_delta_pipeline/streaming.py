from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp

from bank_delta_pipeline.config import PipelineConfig
from bank_delta_pipeline.schemas import clickstream_schema


def start_clickstream_to_bronze(spark: SparkSession, config: PipelineConfig):
    stream_df = (
        spark.readStream
        .schema(clickstream_schema)
        .json(config.raw_clickstream)
        .withColumn("ingestion_time", current_timestamp())
    )

    return (
        stream_df.writeStream
        .format("delta")
        .option("checkpointLocation", config.checkpoint_clickstream)
        .outputMode("append")
        .start(config.bronze_clickstream)
    )
