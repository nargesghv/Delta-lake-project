# Architecture

## Logical architecture

```text
Raw zone
  - original CSV and JSON files

Bronze Delta
  - raw data saved as Delta
  - ingestion metadata added

Silver Delta
  - cleaned data
  - deduplicated data
  - invalid records removed

Gold Delta
  - analytics-ready tables
  - daily customer spend summary
```

## Physical layout

```text
warehouse/bank_delta_lake/
  delta/
    bronze/
      transactions/
      customers/
      clickstream/
    silver/
      transactions/
      customers/
    gold/
      customer_daily_spend/
  checkpoints/
    clickstream/
```

## Data flow

```text
CSV/JSON files
  ↓ Spark read with explicit schema
Bronze Delta
  ↓ Spark cleaning rules
Silver Delta
  ↓ aggregations and joins
Gold Delta
```

## Why Delta Lake

Delta Lake is used because banking data needs:

- reliable writes
- audit history
- schema control
- upserts
- rollback/time travel
- streaming support
