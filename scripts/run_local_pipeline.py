from bank_delta_pipeline.config import PipelineConfig, ensure_local_dirs
from bank_delta_pipeline.spark import create_spark
from bank_delta_pipeline.bronze import ingest_transactions_to_bronze, ingest_customers_to_bronze
from bank_delta_pipeline.silver import build_silver_transactions, build_silver_customers
from bank_delta_pipeline.gold import build_gold_customer_daily_spend
from bank_delta_pipeline.merge import merge_transaction_updates


def main():
    config = PipelineConfig()
    ensure_local_dirs(config)
    spark = create_spark()

    ingest_transactions_to_bronze(spark, config)
    ingest_customers_to_bronze(spark, config)

    build_silver_transactions(spark, config)
    build_silver_customers(spark, config)

    build_gold_customer_daily_spend(spark, config)

    merge_transaction_updates(spark, config)
    build_gold_customer_daily_spend(spark, config)

    print("Pipeline completed.")
    print("Gold table path:", config.gold_customer_daily_spend)

    spark.stop()


if __name__ == "__main__":
    main()
