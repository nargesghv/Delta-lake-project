# How To Start This Project In A Bank with real data

> We have raw data files. Use Spark and the data lake to build reliable tables.

Do not start with advanced commands. Start with the workflow.

## Step 1: Find the data

Ask:

- Where are the files?
- Are they CSV, JSON, Parquet, or database extracts?
- How often do new files arrive?
- What columns exist?
- Which columns are required?
- What is the business output?

Example files:

```text
raw/transactions/
raw/customers/
raw/clickstream/
```

## Step 2: Decide the layers

Use the medallion architecture:

```text
Raw files
  ↓
Bronze Delta
  ↓
Silver Delta
  ↓
Gold Delta
```

## Step 3: Bronze

Bronze is raw data saved safely as Delta.

You add only technical columns:

- ingestion_time
- source_file

You do not do heavy business logic here.

## Step 4: Silver

Silver is cleaned and trusted.

Typical rules:

- remove invalid IDs
- remove negative amounts
- deduplicate by transaction_id
- standardize types

## Step 5: Gold

Gold is business-ready.

Example:

- daily spend by customer
- fraud features
- reporting tables

## Step 6: Updates

If corrections arrive, use Delta MERGE.

MERGE means:

```text
If the transaction exists, update it.
If it does not exist, insert it.
```

## Step 7: Streaming

If files/events arrive continuously, use Structured Streaming.

The checkpoint folder remembers stream progress.

## Step 8: Maintenance

- `DESCRIBE HISTORY` shows table versions.
- Time travel reads older versions.
- `OPTIMIZE` compacts small files.
- `VACUUM DRY RUN` shows old files that could be deleted.

## The one sentence to remember

```text
Delta table = Parquet data files + _delta_log transaction history.
```
