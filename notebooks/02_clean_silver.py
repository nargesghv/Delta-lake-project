# Databricks notebook source
# 02 - Clean Bronze Delta into Silver Delta

from bank_delta_pipeline.config import PipelineConfig
from bank_delta_pipeline.silver import build_silver_transactions, build_silver_customers

config = PipelineConfig(base_path="/mnt/bank_delta_lake")

build_silver_transactions(spark, config)
build_silver_customers(spark, config)

print("Silver tables created.")
