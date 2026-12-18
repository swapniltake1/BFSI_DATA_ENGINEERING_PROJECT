# BFSI Data Engineering — PostgreSQL to ADLS Gen2

A metadata-driven Azure Data Factory ingestion framework for an on-premises PostgreSQL BFSI practice database. The project separates initial ingestion, new-row ingestion, and update/delete change capture, landing immutable Parquet files in the ADLS Gen2 Bronze layer.

## Architecture

```mermaid
flowchart LR
    PG[(On-prem PostgreSQL)]
    subgraph ADF[Azure Data Factory]
      FULL[PL_Full_Load]
      INC[PL_Incremental_Load]
      CDC[PL_Change_Load]
    end
    PG --> FULL
    PG --> INC
    PG --> CDC
    PG -. row triggers .-> LOG[(public.etl_change_log)]
    LOG --> CDC
    FULL --> BR[(ADLS Gen2 Bronze)]
    INC --> BR
    CDC --> BR
    BR --> SILVER[Databricks Silver]
    SILVER --> GOLD[Gold]
```

## Pipelines

| Pipeline | Responsibility | Source selection / state |
|---|---|---|
| `PL_Full_Load_PostgreSQL_to_Bronze` | Initial snapshot of configured tables | Active `FULL_LOAD` rows in `public.etl_control_table` |
| `PL_Incremental_Load_PostgreSQL_to_Bronze` | Ingest new rows for configured tables | Timestamp watermark configured per active `INCREMENTAL` row |
| `PL_Change_Load_PostgreSQL_to_Bronze` | Ingest updates and deletes, including tables without `updated_at` | PostgreSQL trigger log and `public.etl_change_control.last_change_id` |

The third pipeline is trigger-based change tracking, not WAL/logical-replication CDC. INSERTs are intentionally not recorded by the trigger log; they remain the responsibility of the full/incremental ingestion paths. UPDATE and DELETE events are captured with the primary key, old row image, new row image (for updates), source table, operation, and timestamp.

## Repository layout

| Path | Purpose |
|---|---|
| `pipeline/PL_Full_Load_PostgreSQL_to_Bronze.json` | Full-load ADF pipeline |
| `pipeline/PL_Incremental_Load_PostgreSQL_to_Bronze.json` | Timestamp-watermark incremental pipeline |
| `pipeline/PL_Change_Load_PostgreSQL_to_Bronze.json` | Trigger change-log ingestion pipeline |
| `sql/enable_postgresql_change_tracking.sql` | Creates change log/control tables, trigger function, watermark function, and table triggers |
| `dataset/PostgreSqlTable1.json` | PostgreSQL source/control dataset |
| `dataset/Parquet01.json` | Parameterized ADLS Gen2 Parquet sink |
| `linkedService/ls_PostgreSql.json` | PostgreSQL linked service using self-hosted IR |
| `linkedService/AzureDataLakeStorage1.json` | ADLS Gen2 linked service |

## PostgreSQL change-tracking deployment

1. Back up the database and review `sql/enable_postgresql_change_tracking.sql`.
2. Run the script in the source database using a role with permission to create tables/functions/triggers in `public` and `bfsi_practice`.
3. The script validates that every ordinary or partitioned source table in `bfsi_practice` has a primary key. It fails rather than silently enabling incomplete tracking. Add a stable primary key to any table reported by the script, then rerun it.
4. The script creates `public.etl_change_log`, `public.etl_change_control`, and triggers on all eligible tables in `bfsi_practice`. It is safe to rerun: existing per-table triggers are replaced and the control watermark is preserved.
5. Test with a transaction that updates one row and another that deletes a test row. Confirm the expected events in `public.etl_change_log`. Roll back test transactions if they should not become source data changes.
6. Publish/import the ADF pipeline JSON and verify that the PostgreSQL linked service and ADLS linked service work in the target factory.
7. Run `PL_Change_Load_PostgreSQL_to_Bronze`. It reads a fixed upper `change_id`, copies the bounded range, and advances the watermark only after Copy succeeds.

The ADF pipeline is configured with concurrency 1 to prevent overlapping runs from racing the single change watermark. Do not manually reset `last_change_id` unless you intend to replay or skip events.

## Bronze layout

The existing full and timestamp-incremental pipelines use run-scoped paths under:

```text
bronze/
└── source_system=postgresql/
    └── schema=<source_schema>/
        └── table=<source_table>/
            └── ingestion_date=<yyyy-MM-dd>/
                └── run_id=<pipeline_run_id>/
                    └── part-*.snappy.parquet
```

The change pipeline writes the event stream under:

```text
bronze/
└── source_system=postgresql/
    └── table=etl_change_log/
        └── ingestion_date=<yyyy-MM-dd>/
            └── run_id=<pipeline_run_id>/
                └── part-*.snappy.parquet
```

Bronze is append-oriented: each run writes to a unique folder. Do not overwrite earlier change-log files. In Silver, apply events in `change_id` order using `primary_key`; UPDATE events carry before/after images and DELETE events carry the deleted row image. Preserve the operation and change ID so downstream processing can be replayed and audited.

## Important operational considerations

- Trigger-based capture records changes only after the trigger is installed. It does not backfill historical updates/deletes.
- The trigger log is written in the same transaction as the source UPDATE/DELETE. If the source transaction rolls back, its change-log row rolls back too.
- Every tracked table must have a primary key. Composite primary keys are stored as a JSON object.
- The source database role used by applications must not be able to disable or bypass triggers if complete capture is a requirement. Restrict DDL privileges and monitor trigger state.
- Monitor the size and retention of `public.etl_change_log`; do not purge rows until they have been safely ingested and downstream replay/retention requirements are met.
- The single watermark assumes one serialized ADF pipeline. For higher throughput, use partitioned checkpoints or a dedicated CDC platform.
- This trigger design captures UPDATE and DELETE, while inserts remain handled by the other pipelines. If a table is not covered by a reliable insert watermark, configure it for periodic full/incremental reconciliation as appropriate.
- The existing timestamp incremental pipeline depends on a reliable timestamp column. A timestamp column that does not change on every relevant write can miss updates; it is not a replacement for the trigger pipeline.
- Run-scoped Bronze files are not a current-state table. Deduplication and upsert/delete application belong in Silver.

## ADF configuration checklist

- Self-hosted Integration Runtime is online and can reach the PostgreSQL host/port.
- `ls_PostgreSql` has valid credentials and points to the intended database.
- `AzureDataLakeStorage1` uses managed identity or a securely managed credential and has write/create permissions on the `bronze` filesystem.
- `PostgreSqlTable1` references the PostgreSQL linked service; `Parquet01` references ADLS and accepts `p_folder_path`.
- The three pipeline JSON resources are imported/published into the intended factory.
- Validate each pipeline with a small, controlled table set before enabling schedules.

## Security

Do not commit passwords, access keys, tokens, or portable encrypted credentials. Prefer managed identity for ADLS and Key Vault-backed secrets for database credentials. Review environment-specific hostnames, storage account names, and Integration Runtime references before deployment.
