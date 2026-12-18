# BFSI Data Engineering – On-Premises PostgreSQL to ADLS Gen2

A metadata-driven Azure Data Factory (ADF) ingestion framework that supports both full and watermark-based incremental extraction from on-premises PostgreSQL and lands Parquet files in the ADLS Gen2 Bronze layer.

## Architecture

```mermaid
flowchart LR
    PG[(On-prem PostgreSQL)] -->|Self-hosted IR| ADF[Azure Data Factory]
    ADF --> L[Lookup active metadata]
    L --> F[ForEach table]
    F --> R{load_type}
    R -->|FULL_LOAD| FC[Copy full table]
    R -->|INCREMENTAL| U[Capture upper watermark]
    U --> IC[Copy bounded watermark window]
    IC --> W[Commit captured watermark]
    FC --> B[Run-scoped Bronze folder]
    IC --> B
    W --> CT[(ETL control table)]
```

## Repository structure

| Path | Purpose |
|---|---|
| `pipeline/ingest_from_onprem.json` | Metadata-driven FULL_LOAD and INCREMENTAL ingestion |
| `dataset/PostgreSqlTable1.json` | PostgreSQL source/control-table dataset |
| `dataset/Parquet01.json` | Parameterized Parquet sink |
| `linkedService/ls_PostgreSql.json` | PostgreSQL via self-hosted IR |
| `linkedService/AzureDataLakeStorage1.json` | ADLS Gen2 connectivity |
| `integrationRuntime/integrationRuntime1.json` | Self-hosted IR definition |
| `factory/swap-datafactory01.json` | Data Factory resource metadata |

## Pipeline execution

1. `Get_Active_Tables` reads enabled metadata rows from `public.etl_control_table`. It rejects invalid schema/table identifiers and incremental rows with blank or invalid watermark-column names or blank watermarks.
2. `Loop_BFSI_Tables` processes one table at a time (`batchCount: 1`) to simplify initial validation and avoid unnecessary source-system load.
3. `Route_By_Load_Type` sends `FULL_LOAD` rows to `Copy_Full_Load_to_Bronze`; `INCREMENTAL` rows follow the watermark path. `Capture_Upper_Watermark` reads the source table's maximum eligible watermark before the copy begins. The value is fixed for that table's run.
4. `Copy_Table_to_Bronze` extracts only rows in the bounded interval `last_watermark < watermark_column <= captured_upper_watermark`.
5. Data is written to a standardized run-specific folder under the `bronze` filesystem: `source_system=postgresql/schema=<schema>/table=<table>/ingestion_date=<yyyy-MM-dd>/run_id=<pipeline_run_id>/`. This separates source systems, schemas, tables, ingestion dates, and individual pipeline runs.
6. `Update_Watermark` commits the same captured upper bound only after Copy succeeds. It does not re-query MAX after the copy.

This avoids the race in which a post-copy MAX query could see rows that were not included in the copy. If no eligible rows exist, the captured upper bound equals the previous watermark and the update is a no-op.

## PostgreSQL metadata contract

The pipeline expects `public.etl_control_table` to contain:

| Column | Expected purpose |
|---|---|
| `table_id` | Unique numeric ID |
| `source_schema` | Source schema |
| `source_table` | Source table |
| `watermark_column` | Timestamp-compatible column |
| `last_watermark` | Last successfully committed timestamp |
| `target_folder` | Relative folder inside the `bronze` filesystem |
| `is_active` | Enables/disables ingestion |

It also expects a PostgreSQL function:

```sql
SELECT update_watermark(table_id, watermark_timestamp);
```

The function must update only the matching metadata row. Keep the function transactional and ensure `table_id` is unique.

**Metadata identifier rules:** schema, table, and watermark column names must match `^[A-Za-z_][A-Za-z0-9_]*$`. The pipeline filters out metadata rows that do not meet this rule because SQL identifiers cannot be safely passed as ordinary query parameters. It also filters unsupported load types and incomplete incremental metadata. Review skipped rows in the control table rather than silently leaving them inactive.

## Configure in Azure Data Factory

1. Import/publish the ADF JSON resources from this repository's `adf-dev` branch.
2. Register and start the self-hosted Integration Runtime on a machine that can reach PostgreSQL.
3. Configure and test `ls_PostgreSql`. Set the actual PostgreSQL host, port, database, username, SSL mode, and credential. `localhost` works only when PostgreSQL runs on the IR machine.
4. Configure and test `AzureDataLakeStorage1` using the preferred managed identity or Key Vault-backed authentication.
5. Confirm the ADLS Gen2 account has hierarchical namespace enabled and a filesystem named `bronze`.
6. Grant the Data Factory managed identity (or configured storage identity) write/create permissions on the filesystem and required directory ACLs.
7. Create/verify the control table and `update_watermark` function in PostgreSQL.
8. Add one or two active metadata rows first. Use `FULL_LOAD` for tables without a reliable change timestamp. For `INCREMENTAL`, confirm the watermark column is timestamp-compatible, reliably changes for new/updated rows, and is indexed.
9. Debug the pipeline, inspect each activity's input/output, verify Parquet files and row counts, and confirm the watermark equals the captured upper bound.
10. Increase the active table set and tune ForEach `batchCount` only after the initial test succeeds.

## Bronze folder and file conventions

Use the following layout for every source table:

```text
bronze/
└── source_system=postgresql/
    └── schema=bfsi_practice/
        └── table=customers/
            └── ingestion_date=2026-12-18/
                └── run_id=<pipeline_run_id>/
                    └── part-*.snappy.parquet
```

- **Format:** Parquet with Snappy compression.
- **Isolation:** Every pipeline execution writes to a unique `run_id` directory; do not overwrite prior runs.
- **Partitioning:** Keep ingestion date and run ID in the directory path. Do not partition by high-cardinality customer or transaction identifiers.
- **Naming:** Preserve source column names and types in Bronze; apply business transformations in Silver.
- **Metadata:** The pipeline derives source-system, schema, table, date, and run folders from the current ForEach item and pipeline run context.

## Required ADF configuration checklist

- **Self-hosted IR:** Online status; PostgreSQL host/port reachable from its machine; outbound connectivity to Azure services.
- **PostgreSQL linked service:** Connection test succeeds; credentials configured in ADF, not committed in Git.
- **ADLS linked service:** Connection test succeeds; identity has Storage Blob Data Contributor (or appropriately scoped ACLs).
- **Datasets:** PostgreSQL dataset references `ls_PostgreSql`; Parquet dataset references `AzureDataLakeStorage1` and uses the `p_folder_path` parameter.
- **Control table:** Correct columns, valid identifiers, unique `table_id`, `load_type` set to `FULL_LOAD` or `INCREMENTAL`; incremental rows require a valid watermark column, last watermark, and working update function.
- **Pipeline:** `Get_Active_Tables.firstRowOnly = false`; ForEach batch count initially kept low; Copy and watermark activities publish successfully.
- **Git mode:** Work on `adf-dev`; validate and publish through ADF collaboration/publish workflow appropriate to your factory.

## Important correctness limitations

- This implementation captures the upper timestamp before copying, so rows committed later with a timestamp greater than that captured value are picked up on a later run.
- A plain timestamp watermark can still miss late-arriving rows whose timestamp is less than or equal to an already committed watermark, and it cannot reliably capture updates that do not change the watermark column. For those workloads, use a lookback/overlap window with downstream deduplication, a composite key such as (updated_at, primary_key), or PostgreSQL CDC/logical replication.
- A timestamp-only watermark is not a substitute for a consistent database snapshot. If source rows can be updated/deleted during extraction, define the required consistency semantics and consider CDC.
- Run-specific folders reduce cross-run file collisions, but a downstream promotion/deduplication strategy is still required before treating Bronze as a curated, exactly-once dataset.
- The Parquet sink dataset schema is left empty so Copy can derive the source columns for different tables. Validate the output schema and data types for each source table; introduce explicit mappings or separate sink datasets if individual tables require special type handling.

## Security and deployment notes

- Do not commit passwords, access keys, tokens, or portable assumptions about exported `encryptedCredential` values. Configure credentials in the target factory and prefer managed identity/Key Vault.
- Review the linked-service exports before publishing. Values such as storage account URL, database host, and Integration Runtime reference are environment-specific.
- The current PostgreSQL linked service uses `localhost`; update it if PostgreSQL is hosted elsewhere from the self-hosted IR machine.

## Troubleshooting

| Symptom | Check |
|---|---|
| Lookup returns one row | Set `firstRowOnly` to `false` |
| No table is processed | Check `is_active`, supported `load_type`, required incremental metadata, and identifier validation rules |
| Capture lookup fails | Check the generated query and metadata; blank watermark identifiers are filtered by the Lookup query. Confirm the source watermark column is timestamp-compatible and permissions are granted |
| Copy fails | Inspect generated query, source connectivity, schema and Parquet type compatibility |
| ADLS authorization failure | Storage identity, RBAC role, filesystem and directory ACLs |
| Watermark does not advance | Copy must succeed; verify `update_watermark` function and captured upper-bound output |
| Rows appear late | Use an overlap/deduplication or CDC strategy |
