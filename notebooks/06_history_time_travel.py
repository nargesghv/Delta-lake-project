# Databricks notebook source
# 06 - Delta history and time travel

from bank_delta_pipeline.config import PipelineConfig
from bank_delta_pipeline.maintenance import describe_history, read_version

config = PipelineConfig(base_path="/mnt/bank_delta_lake")

history_df = describe_history(spark, config.silver_transactions)
display(history_df)

version_0_df = read_version(spark, config.silver_transactions, 0)
display(version_0_df)
