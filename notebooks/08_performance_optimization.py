# Databricks notebook source
# COMMAND ----------
# 08_performance_optimization.py
# Purpose:
# Demonstrate Spark + Delta Lake performance techniques that are useful in real projects:
# 1. AQE enablement
# 2. Partitioned writes
# 3. Partition pruning
# 4. Broadcast join
# 5. Execution plan analysis with explain(True)
# 6. Small file inspection
# 7. OPTIMIZE and VACUUM DRY RUN

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    broadcast,
    col,
    count,
    current_timestamp,
    sum as spark_sum,
    to_date,
)

try:
    from bank_delta_pipeline import config
except ImportError:
    # Fallback paths for Databricks notebook use if package is not installed.
    class config:
        base_path = "/tmp/bank-delta-lake-project"
        bronze_transactions = f"{base_path}/delta/bronze/transactions"
        bronze_customers = f"{base_path}/delta/bronze/customers"
        silver_transactions = f"{base_path}/delta/silver/transactions"
        gold_customer_daily_summary = f"{base_path}/delta/gold/customer_daily_summary"

spark = SparkSession.builder.getOrCreate()

# COMMAND ----------
# 1. Enable Adaptive Query Execution (AQE)
# AQE lets Spark adjust query plans at runtime using real execution statistics.
# It can coalesce shuffle partitions, handle skew, and switch join strategies.

spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")

print("AQE enabled:", spark.conf.get("spark.sql.adaptive.enabled"))

# COMMAND ----------
# 2. Read Silver transactions and Bronze customers
# In this project, transactions are large/fact-like and customers are small/dimension-like.

transactions_df = spark.read.format("delta").load(config.silver_transactions)
customers_df = spark.read.format("delta").load(config.bronze_customers)

print("Transactions partitions:", transactions_df.rdd.getNumPartitions())
print("Customers partitions:", customers_df.rdd.getNumPartitions())

# COMMAND ----------
# 3. Partition management before writing Gold
# We create transaction_date and write Gold partitioned by date.
# Why? Most reporting queries filter by date, so partition pruning can skip irrelevant folders.

transactions_with_date_df = transactions_df.withColumn(
    "transaction_date",
    to_date(col("transaction_time"))
)

customer_daily_df = (
    transactions_with_date_df
    .groupBy("customer_id", "transaction_date")
    .agg(
        spark_sum("amount").alias("daily_total_amount"),
        count("transaction_id").alias("transaction_count")
    )
    .withColumn("processed_at", current_timestamp())
)

# Repartition by transaction_date before writing to help organize output files by partition.
# Do not blindly repartition. Use it when it matches your query/filter strategy.
customer_daily_df = customer_daily_df.repartition("transaction_date")

customer_daily_df.write \
    .format("delta") \
    .mode("overwrite") \
    .partitionBy("transaction_date") \
    .save(config.gold_customer_daily_summary)

print("Gold table written partitioned by transaction_date")

# COMMAND ----------
# 4. Partition pruning example
# This query filters directly on the partition column.
# Good: Spark can skip other transaction_date partitions.

filtered_gold_df = (
    spark.read.format("delta")
    .load(config.gold_customer_daily_summary)
    .filter(col("transaction_date") == "2026-06-20")
)

filtered_gold_df.explain(True)
filtered_gold_df.show(truncate=False)

# COMMAND ----------
# 5. Broadcast join example
# Customers is a small dimension table.
# Broadcasting it avoids shuffling the large transactions table.

joined_df = (
    transactions_df.alias("t")
    .join(
        broadcast(customers_df).alias("c"),
        col("t.customer_id") == col("c.customer_id"),
        "left"
    )
    .select(
        col("t.transaction_id"),
        col("t.customer_id"),
        col("c.customer_name"),
        col("c.segment"),
        col("t.amount"),
        col("t.transaction_time")
    )
)

# If broadcast is used, the physical plan should include BroadcastHashJoin or BroadcastExchange.
joined_df.explain(True)
joined_df.show(truncate=False)

# COMMAND ----------
# 6. Execution plan analysis helper
# Look for these keywords in the Physical Plan:
# - BroadcastHashJoin: small table copied to executors
# - SortMergeJoin: likely large shuffle join
# - Exchange: shuffle / data movement
# - FileScan: reading files
# - PushedFilters / PartitionFilters: pruning and pushdown
# - AdaptiveSparkPlan: AQE is active

print("If the plan contains BroadcastHashJoin, Spark used the broadcast optimization.")
print("If the plan contains Exchange, Spark is moving data across executors.")
print("If the plan contains PartitionFilters, partition pruning is working.")

# COMMAND ----------
# 7. Small file inspection
# In Databricks, dbutils.fs.ls helps inspect file layout before deciding whether OPTIMIZE is needed.

try:
    files = dbutils.fs.ls(config.gold_customer_daily_summary)  # noqa: F821 - Databricks global
    data_files = [f for f in files if f.name.endswith(".parquet") or f.isDir()]
    display(data_files)  # noqa: F821 - Databricks global
except NameError:
    print("dbutils is only available in Databricks. Skipping file listing.")

# COMMAND ----------
# 8. OPTIMIZE
# Use when a Delta table has many small files and read queries are slow.
# This compacts small Parquet files into fewer larger Parquet files.
# In Unity Catalog managed tables, Databricks predictive optimization may run this automatically.

spark.sql(f"OPTIMIZE delta.`{config.gold_customer_daily_summary}`")

# COMMAND ----------
# 9. VACUUM DRY RUN
# DRY RUN does not delete anything. It only shows files eligible for deletion.
# Always use DRY RUN first in learning and production review.

vacuum_preview_df = spark.sql(f"VACUUM delta.`{config.gold_customer_daily_summary}` DRY RUN")
vacuum_preview_df.show(truncate=False)

# COMMAND ----------
# 10. Real VACUUM is intentionally not run here.
# Why? VACUUM can remove old files required for time travel.
# In production, run it only after confirming retention, audit, and rollback requirements.

print("Performance optimization notebook completed.")
