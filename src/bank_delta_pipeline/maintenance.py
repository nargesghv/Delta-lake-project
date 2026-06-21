from pyspark.sql import SparkSession

from bank_delta_pipeline.config import PipelineConfig


def describe_history(spark: SparkSession, delta_path: str):
    return spark.sql(f"DESCRIBE HISTORY delta.`{delta_path}`")


def read_version(spark: SparkSession, delta_path: str, version: int):
    return spark.read.format("delta").option("versionAsOf", version).load(delta_path)


def optimize_table(spark: SparkSession, delta_path: str) -> None:
    spark.sql(f"OPTIMIZE delta.`{delta_path}`")


def vacuum_dry_run(spark: SparkSession, delta_path: str):
    return spark.sql(f"VACUUM delta.`{delta_path}` DRY RUN")


def vacuum_default(spark: SparkSession, delta_path: str) -> None:
    spark.sql(f"VACUUM delta.`{delta_path}`")
