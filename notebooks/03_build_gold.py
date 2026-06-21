# Databricks notebook source
# 03 - Build Gold business table

from bank_delta_pipeline.config import PipelineConfig
from bank_delta_pipeline.gold import build_gold_customer_daily_spend

config = PipelineConfig(base_path="/mnt/bank_delta_lake")

build_gold_customer_daily_spend(spark, config)

print("Gold customer daily spend table created.")
