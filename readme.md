# BFSI Data Engineering – On-Premises PostgreSQL to ADLS Gen2

A metadata-driven Azure Data Factory (ADF) ingestion framework that incrementally extracts data from an on-premises PostgreSQL database and lands it in the Bronze layer of Azure Data Lake Storage Gen2 in Parquet format.

## Architecture

```mermaid
flowchart LR
    A[On-premises PostgreSQL] -->|Self-hosted Integration Runtime| B[Azure Data Factory]
    B --> C[Lookup active tables<br/>etl_control_table]
    C --> D[ForEach: parallel table processing]
    D --> E[Incremental PostgreSQL query]
    E --> F[Copy Data activity]
    F --> G[ADLS Gen2 Bronze<br/>Parquet / date partitions]
    F -->|On success only| H[Update table watermark]
    H --> C
```

## Repository structure

| Path | Purpose |
|---|---|
| `pipeline/ingest_from_onprem.json` | Metadata-driven ingestion and watermark orchestration |
| `dataset/PostgreSqlTable1.json` | PostgreSQL source/control-table dataset |
| `dataset/Parquet01.json` | Parameterized Parquet sink dataset |
| `linkedService/ls_PostgreSql.json` | PostgreSQL connectivity through the self-hosted IR |
| `linkedService/AzureDataLakeStorage1.json` | ADLS Gen2 connectivity |
| `integrationRuntime/integrationRuntime1.json` | Self-hosted Integration Runtime definition |
| `factory/swap-datafactory01.json` | Data Factory resource metadata |

## Processing flow

1. **Discover active tables** – the Lookup activity reads active metadata rows from `etl_control_table`.
2. **Process tables concurrently** – the ForEach activity processes up to four tables at a time.
3. **Extract incrementally** – each table is filtered using its configured watermark column, previous watermark, and the pipeline trigger time.
4. **Land Bronze data** – Copy Data writes Parquet files under the configured target folder, partitioned by trigger year, month, and day.
5. **Advance the watermark** – only after a successful copy, the pipeline calls `update_watermark` with the maximum watermark value observed in that extraction window. This avoids advancing a table's watermark to the trigger timestamp when no rows were copied.

## Control-table contract

The pipeline expects an `etl_control_table` table in the PostgreSQL database with the following fields:

| Column | Purpose |
|---|---|
| `table_id` | Unique numeric identifier passed to the watermark update function |
| `source_schema` | PostgreSQL source schema |
| `source_table` | PostgreSQL source table |
| `watermark_column` | Timestamp-compatible incremental column |
| `last_watermark` | Previously committed watermark |
| `target_folder` | Relative destination folder inside the ADLS `bronze` filesystem |
| `is_active` | Enables or disables ingestion for a table |

The database must also provide an `update_watermark(table_id, watermark_timestamp)` function compatible with the pipeline's final Lookup query. Keep the control table and function definitions version-controlled alongside your database deployment scripts.

## Prerequisites and configuration

- Azure Data Factory in the target Azure region.
- A running **self-hosted Integration Runtime** with network access to PostgreSQL.
- PostgreSQL reachable from the machine hosting the self-hosted IR.
- An ADLS Gen2 storage account with hierarchical namespace enabled and a `bronze` filesystem.
- ADF managed identity or the configured linked-service identity granted the required ADLS data-plane permissions.
- PostgreSQL credentials and storage credentials configured securely in ADF. Do not commit passwords, access keys, tokens, or exported credentials to source control.

### Environment-specific settings

Review these before deployment:

- PostgreSQL server, port, database, authentication, and SSL mode in `linkedService/ls_PostgreSql.json`.
- Storage account URL and authentication in `linkedService/AzureDataLakeStorage1.json`.
- Self-hosted IR registration and machine availability.
- Control-table metadata and the `update_watermark` database function.

The current PostgreSQL linked service uses `localhost`. This is valid only when PostgreSQL is reachable as localhost **from the self-hosted IR host**; otherwise, replace it with the database host name or private IP.

ADF-exported `encryptedCredential` values are factory/environment-specific. Reconfigure linked-service credentials in the target Data Factory rather than assuming exported encrypted values are portable.

## Operational safeguards

- Active-table discovery explicitly returns the full Lookup result set.
- Table copies run with a bounded concurrency of four; tune this against PostgreSQL and IR capacity.
- Copy and lookup activities have retry policies for transient failures.
- Watermarks advance only after a successful copy.
- Watermark advancement uses the maximum timestamp extracted, not simply the pipeline trigger time.
- Type conversion disallows silent data truncation.

> **Important:** A timestamp watermark is appropriate only when the source column reliably represents inserts/updates. Late-arriving rows with timestamps older than an already committed watermark can still be missed. For production CDC or mutable source tables, consider a source-side change sequence, overlap window plus deduplication, or a CDC-based design.

## Deploy and validate

1. Configure and start the self-hosted Integration Runtime.
2. Configure both linked services in ADF and test their connections.
3. Create the PostgreSQL control table and `update_watermark` function using your database deployment scripts.
4. Confirm that active metadata rows contain valid schemas, table names, watermark columns, timestamps, and target folders.
5. Confirm the ADF identity can write to the ADLS `bronze` filesystem.
6. Import or publish the ADF resources from this branch.
7. Run the pipeline with a small active-table set first.
8. Verify Parquet output, row counts, pipeline activity status, and watermark values before enabling the full workload.

## Failure handling and troubleshooting

| Symptom | What to check |
|---|---|
| PostgreSQL connection failure | Self-hosted IR status, network route, firewall, host name, port, credentials, SSL mode |
| Lookup returns only one table | Ensure `firstRowOnly` is `false` on `Get_Active_Tables` |
| Copy query fails | Validate metadata identifiers and the watermark column data type |
| ADLS authorization failure | Storage URL, filesystem name, managed identity/RBAC or ACL permissions |
| Watermark does not advance | Confirm Copy succeeded and the PostgreSQL update function is valid |
| No files are written | Check whether rows exist inside the configured watermark window and inspect the dynamic target folder |

## Security note

This repository contains ADF resource definitions. Treat linked-service exports as environment-specific configuration. Store secrets in Azure Key Vault or supported secure linked-service authentication, restrict repository access, and never add plaintext credentials or live connection strings to commits.
