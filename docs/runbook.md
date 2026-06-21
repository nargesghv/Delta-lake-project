# Runbook

## Daily pipeline order

1. Ingest raw transactions to Bronze
2. Ingest raw customers to Bronze
3. Build Silver transactions
4. Build Silver customers
5. Build Gold customer daily spend
6. Merge transaction corrections if available
7. Rebuild affected Gold tables

## Failure checklist

If Bronze ingestion fails:

- Check raw file path
- Check file format
- Check schema mismatch
- Check corrupt rows

If Silver fails:

- Check null required IDs
- Check duplicate keys
- Check invalid amount values

If MERGE fails:

- Check duplicate transaction_id in updates
- Check schema mismatch
- Check Delta table path

If streaming fails:

- Check checkpoint path
- Check source path
- Do not delete checkpoint unless resetting stream intentionally

## Maintenance

Run periodically:

```sql
OPTIMIZE delta.`path_to_table`;
```

Before deleting old files:

```sql
VACUUM delta.`path_to_table` DRY RUN;
```

Only run actual VACUUM after confirming retention and audit requirements.
