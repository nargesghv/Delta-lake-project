from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class PipelineConfig:
    base_path: str = "./warehouse/bank_delta_lake"

    @property
    def raw_transactions(self) -> str:
        return "data/raw/transactions"

    @property
    def raw_transaction_updates(self) -> str:
        return "data/raw/transaction_updates"

    @property
    def raw_customers(self) -> str:
        return "data/raw/customers"

    @property
    def raw_clickstream(self) -> str:
        return "data/raw/clickstream"

    @property
    def bronze_transactions(self) -> str:
        return f"{self.base_path}/delta/bronze/transactions"

    @property
    def bronze_customers(self) -> str:
        return f"{self.base_path}/delta/bronze/customers"

    @property
    def bronze_clickstream(self) -> str:
        return f"{self.base_path}/delta/bronze/clickstream"

    @property
    def silver_transactions(self) -> str:
        return f"{self.base_path}/delta/silver/transactions"

    @property
    def silver_customers(self) -> str:
        return f"{self.base_path}/delta/silver/customers"

    @property
    def gold_customer_daily_spend(self) -> str:
        return f"{self.base_path}/delta/gold/customer_daily_spend"

    @property
    def checkpoint_clickstream(self) -> str:
        return f"{self.base_path}/checkpoints/clickstream"


def ensure_local_dirs(config: PipelineConfig) -> None:
    Path(config.base_path).mkdir(parents=True, exist_ok=True)
