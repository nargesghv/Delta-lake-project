# Databricks notebook source
# 07 - OPTIMIZE and VACUUM

from bank_delta_pipeline.config import PipelineConfig
from bank_delta_pipeline.maintenance import optimize_table, vacuum_dry_run

config = PipelineConfig(base_path="/mnt/bank_delta_lake")

optimize_table(spark, config.silver_transactions)

files_to_delete = vacuum_dry_run(spark, config.silver_transactions)
display(files_to_delete)

print("Only run actual VACUUM after checking retention requirements.")
