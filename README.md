# Bank Delta Lake Pipeline

A professional beginner-friendly Spark + Delta Lake project that simulates a banking data lake pipeline.

The project is recieving the raw bank files and build reliable Delta tables using Bronze, Silver, and Gold layers.

## What this project teaches

- Read raw CSV and JSON files with explicit Spark schemas
- Write Bronze Delta tables
- Clean and deduplicate data into Silver Delta tables
- Build Gold business aggregates
- Use Delta `MERGE` for updates and upserts
- Use Structured Streaming with `checkpointLocation`
- Query Delta table history and time travel
- Run `OPTIMIZE` for small-file compaction
- Run `VACUUM DRY RUN` and understand retention risk
- Organize Spark code like a real project

## Architecture

```text
raw files
  ↓
Bronze Delta tables
  ↓
Silver Delta tables
  ↓
Gold Delta tables
  ↓
BI / ML / reporting
```

## Project structure

```text
bank-delta-lake-project/
├── conf/
│   └── local.conf
├── data/
│   └── raw/
│       ├── transactions/
│       ├── transaction_updates/
│       ├── customers/
│       └── clickstream/
├── docs/
│   ├── architecture.md
│   ├── beginner_guide.md
│   ├── delta_concepts.md
│   └── runbook.md
├── notebooks/
│   ├── 01_ingest_bronze.py
│   ├── 02_clean_silver.py
│   ├── 03_build_gold.py
│   ├── 04_merge_updates.py
│   ├── 05_stream_clickstream.py
│   ├── 06_history_time_travel.py
│   └── 07_optimize_vacuum.py
├── scripts/
│   └── run_local_pipeline.py
├── src/
│   └── bank_delta_pipeline/
│       ├── config.py
│       ├── spark.py
│       ├── schemas.py
│       ├── bronze.py
│       ├── silver.py
│       ├── gold.py
│       ├── merge.py
│       ├── streaming.py
│       └── maintenance.py
├── tests/
│   └── test_schemas.py
├── requirements.txt
└── README.md
```

## Local setup

This project is designed for Databricks, but the code is written so you can also run it locally if your environment supports PySpark with Delta Lake.

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Run the local pipeline:

```bash
python scripts/run_local_pipeline.py
```

## Databricks usage

Upload the project to Databricks Repos or copy the notebooks into a Databricks workspace.

Run notebooks in this order:

1. `01_ingest_bronze.py`
2. `02_clean_silver.py`
3. `03_build_gold.py`
4. `04_merge_updates.py`
5. `05_stream_clickstream.py`
6. `06_history_time_travel.py`
7. `07_optimize_vacuum.py`

## Important mental model

```text
Delta table = Parquet files + _delta_log
```

It is created `_delta_log`automatically :

```python
df.write.format("delta").save(path)
```
