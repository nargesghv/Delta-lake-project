from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, sum, to_date

from bank_delta_pipeline.config import PipelineConfig


def build_gold_customer_daily_spend(spark: SparkSession, config: PipelineConfig) -> None:
    transactions = spark.read.format("delta").load(config.silver_transactions)
    customers = spark.read.format("delta").load(config.silver_customers)

    gold_df = (
        transactions.alias("t")
        .join(customers.alias("c"), col("t.customer_id") == col("c.customer_id"), "left")
        .groupBy(
            col("t.customer_id").alias("customer_id"),
            col("c.customer_name").alias("customer_name"),
            col("c.region").alias("region"),
            to_date(col("t.transaction_time")).alias("transaction_date"),
        )
        .agg(
            sum("amount").alias("daily_total_amount"),
            count("transaction_id").alias("transaction_count"),
        )
    )

    gold_df.write.format("delta").mode("overwrite").save(config.gold_customer_daily_spend)
