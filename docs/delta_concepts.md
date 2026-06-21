# Delta Lake Concepts

## Delta table

A Delta table is a folder containing Parquet files and a `_delta_log` folder.

```text
silver/transactions/
  part-0001.parquet
  part-0002.parquet
  _delta_log/
    00000000000000000000.json
```

## Parquet files

Parquet files store the actual rows.

## _delta_log

The `_delta_log` stores the transaction history and table metadata.

It records:

- added files
- removed files
- schema
- operation type
- table version

It is created automatically when you write:

```python
df.write.format("delta").save(path)
```

## Schema enforcement

Delta checks that new data matches the table schema.

This prevents accidental corruption.

## Schema evolution

Schema evolution intentionally allows new columns.

```python
df.write.format("delta").option("mergeSchema", "true").mode("append").save(path)
```

## MERGE

MERGE is used for upserts.

```text
matched row -> update
unmatched row -> insert
```

## Time travel

Delta can read old versions:

```python
spark.read.format("delta").option("versionAsOf", 0).load(path)
```

## OPTIMIZE

OPTIMIZE combines many small Parquet files into fewer larger files.

It improves read performance.

## VACUUM

VACUUM removes old files that are no longer referenced by the current table.

Be careful: old time travel versions may stop working after VACUUM.
