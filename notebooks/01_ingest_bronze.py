# Databricks notebook source
# 01 - Ingest raw bank files into Bronze Delta

from bank_delta_pipeline.config import PipelineConfig
from bank_delta_pipeline.bronze import ingest_transactions_to_bronze, ingest_customers_to_bronze

config = PipelineConfig(base_path="/mnt/bank_delta_lake")

ingest_transactions_to_bronze(spark, config)
ingest_customers_to_bronze(spark, config)

print("Bronze tables created.")
