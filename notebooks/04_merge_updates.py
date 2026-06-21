# Databricks notebook source
# 04 - MERGE transaction updates into Silver Delta

from bank_delta_pipeline.config import PipelineConfig
from bank_delta_pipeline.merge import merge_transaction_updates

config = PipelineConfig(base_path="/mnt/bank_delta_lake")

merge_transaction_updates(spark, config)

print("Transaction updates merged into Silver.")
