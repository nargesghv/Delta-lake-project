# Databricks notebook source
# 05 - Structured Streaming clickstream to Bronze Delta

from bank_delta_pipeline.config import PipelineConfig
from bank_delta_pipeline.streaming import start_clickstream_to_bronze

config = PipelineConfig(base_path="/mnt/bank_delta_lake")

query = start_clickstream_to_bronze(spark, config)

print("Streaming query started.")
print("Stop it with: query.stop()")
