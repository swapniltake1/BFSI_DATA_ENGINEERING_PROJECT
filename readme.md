# BFSI Data Engineering Platform

An end-to-end Banking, Financial Services and Insurance (BFSI) data engineering project built with **PostgreSQL, Azure Data Factory, Azure Data Lake Storage Gen2, Azure Event Hubs, Azure Databricks and Power BI**.

The platform demonstrates batch ingestion, trigger-based change capture, event streaming, a Medallion architecture, data quality controls, dimensional modelling and BI-ready data products.

> **Data note:** The source generator creates synthetic Indian BFSI practice data. It is intended for engineering development and demonstration, not production banking workloads or real customer data.

---

## Architecture Overview

### End-to-end data flow

```mermaid
flowchart TB
    subgraph SRC["Source Systems"]
        PG[("PostgreSQL<br/>bfsi_practice schema")]
        EHGEN["Python transaction<br/>event generator"]
    end

    subgraph ING["Ingestion & Orchestration"]
        ADF["Azure Data Factory"]
        FULL["Full-load pipeline"]
        INC["Watermark incremental pipeline"]
        CDC["Trigger-based UPDATE / DELETE pipeline"]
        EH["Azure Event Hubs"]
        SHIR["Self-hosted Integration Runtime"]
        ADF --> FULL
        ADF --> INC
        ADF --> CDC
        SHIR --- ADF
        PG --> SHIR
        EHGEN --> EH
    end

    subgraph LAKE["ADLS Gen2 — Medallion Storage"]
        RAW[("Raw streams<br/>Event payload landing")]
        BRONZE[("Bronze<br/>Parquet source files")]
        BDELTA[("Bronze Delta tables<br/>Databricks")]
        SILVER[("Silver<br/>Cleansed Delta tables")]
        GOLD[("Gold<br/>Dimensions, facts & OBT")]
    end

    subgraph DBX["Azure Databricks"]
        AUTO["Auto Loader<br/>batch-file discovery"]
        STREAM["Event stream ingestion"]
        DLT["Lakeflow Spark Declarative Pipelines<br/>(DLT)"]
        TRANS["Silver transformations"]
        MODEL["Gold dimensional modelling"]
    end

    BI["Power BI"]

    FULL --> BRONZE
    INC --> BRONZE
    CDC --> BRONZE
    EH --> RAW
    EH --> STREAM
    BRONZE --> AUTO --> BDELTA
    RAW --> STREAM --> BDELTA
    BDELTA --> DLT --> SILVER
    SILVER --> TRANS --> MODEL --> GOLD
    GOLD --> BI
```

### Medallion layers

| Layer | Storage / format | Purpose |
|---|---|---|
| Raw streams | ADLS Gen2 files | Landing area for event payloads from the streaming path. |
| Bronze | ADLS Gen2 Parquet and managed Delta tables | Retain source-oriented data, ingest metadata and replayable inputs. |
| Silver | Delta tables in Unity Catalog | Standardise, cleanse, validate and maintain curated entity-level datasets. |
| Gold | Delta tables in Unity Catalog | Publish business-ready dimensions, facts and a transaction-oriented wide table for analytics. |

The ADF batch pipelines write Parquet files to the ADLS Gen2 **bronze** filesystem. Databricks Auto Loader discovers those files and registers Bronze Delta tables. The streaming path publishes transaction events to Event Hubs and processes them separately into the streaming Bronze target.

---

## Key Capabilities

- **Metadata-driven ingestion:** ADF reads active table configuration from PostgreSQL control metadata instead of requiring a separately hard-coded pipeline for every table.
- **Initial full load:** Loads configured source tables into Bronze.
- **Watermark-based incremental load:** Captures rows inside a bounded watermark interval and updates the checkpoint only after a successful copy.
- **Update and delete capture:** PostgreSQL triggers write row changes and before/after images to a central change log, including tables that do not have an `updated_at` column.
- **Event streaming:** A Python producer generates transaction events and publishes them to Azure Event Hubs.
- **Auto Loader ingestion:** Discovers existing and newly arriving Parquet files and creates Bronze Delta tables for the configured source tables.
- **Silver data quality:** Applies reusable standardisation, key-based deduplication/merge logic, row-level validation and table-specific quality rules.
- **Historical tracking:** Uses SCD Type 2 handling for configured entities such as customers and accounts.
- **Gold modelling:** Builds conformed dimensions, business fact tables and a transaction OBT (One Big Table).
- **Referential integrity checks:** Validates configured fact-to-dimension relationships and supports an Unknown dimension member.
- **BI consumption:** Publishes Gold data products for Power BI reporting.

---

## Ingestion Design

### 1. PostgreSQL to ADLS Gen2 — Azure Data Factory

Three independent ADF pipelines handle distinct ingestion responsibilities.

| Pipeline | What it does | State / control |
|---|---|---|
| `PL_Full_Load_PostgreSQL_to_Bronze` | Reads active `FULL_LOAD` entries and copies complete tables. | `public.etl_control_table` |
| `PL_Incremental_Load_PostgreSQL_to_Bronze` | Reads active `INCREMENTAL` entries, captures an upper watermark, copies the bounded range and advances the watermark after success. | Per-table `watermark_column` and `last_watermark` |
| `PL_Change_Load_PostgreSQL_to_Bronze` | Reads trigger-captured UPDATE and DELETE events from the central change log and advances the change ID after successful copy. | `public.etl_change_control` |

**Why three pipelines?** Full snapshots, new-row incremental ingestion and update/delete change capture have different selection and checkpoint semantics. Keeping them separate makes operational behaviour easier to monitor, troubleshoot and rerun.

#### Watermark processing

```mermaid
sequenceDiagram
    participant ADF as ADF Incremental Pipeline
    participant PG as PostgreSQL
    participant ADLS as ADLS Gen2

    ADF->>PG: Read active table configuration and last watermark
    ADF->>PG: Capture upper watermark bounded by pipeline trigger time
    ADF->>PG: Select rows (last watermark, upper watermark]
    PG-->>ADF: Return incremental rows
    ADF->>ADLS: Write Parquet to unique run folder
    ADLS-->>ADF: Copy succeeds
    ADF->>PG: Update table watermark to captured upper bound
```

If the copy fails, the watermark update does not execute. This allows the next run to retry the uncommitted range. The pipeline currently processes the configured table loop sequentially (`batchCount = 1`).

#### Trigger-based change capture

The SQL deployment script creates:

- `public.etl_change_log` — append-oriented change events with `change_id`, source table, operation, primary key, old row, new row and change timestamp.
- `public.etl_change_control` — persisted high-water mark for the change stream.
- `public.capture_bfsi_row_change()` — trigger function that records UPDATE and DELETE operations.
- `public.update_bfsi_change_watermark()` — monotonic checkpoint update function.

The deployment installs row-level triggers on tables in `bfsi_practice` and fails if a source table lacks a primary key. Composite keys are represented as JSON.

**Important CDC scope:** This is PostgreSQL trigger-based change capture, not WAL/logical-replication CDC. It captures UPDATE and DELETE only; INSERTs are handled by the full/incremental ingestion path. Changes made before trigger installation are not backfilled. The ADF change pipeline uses concurrency 1 to protect its single shared checkpoint.

### 2. Event Hubs streaming

The streaming producer in `data loading/load_for_stream.py`:

1. Reads database and Event Hubs configuration from environment variables.
2. Selects active account and reference data from PostgreSQL.
3. Generates transaction events with unique transaction IDs and reference codes.
4. Publishes JSON event payloads in Event Hubs batches.

Databricks streaming notebooks process the event stream into the streaming Bronze Delta target. This is a separate ingestion path from the ADF Parquet batch pipelines.

---

## Databricks Medallion Processing

The Databricks implementation is organised under `adb-pipeline/`.

### Bronze — source-aligned ingestion

- `utilities/ingest_all_tables_to_bronze.py` registers the configured PostgreSQL tables using Auto Loader.
- Reads Parquet from the ADLS Gen2 source paths, including existing files.
- Adds operational metadata such as source system, source table, ingestion timestamp and source file path.
- Bronze tables are registered under the `bfsi_data.bronze` catalog namespace.
- Streaming transaction ingestion is implemented separately in `transformations/bronze/`.

The current table registry contains **22 BFSI tables**:

`accounts`, `audit_logs`, `beneficiaries`, `branches`, `card_transactions`, `cards`, `channels`, `complaints`, `credit_scores`, `customers`, `employees`, `fixed_deposits`, `insurance_claims`, `insurance_policies`, `investments`, `kyc_records`, `loan_payments`, `loans`, `merchants`, `payment_orders`, `products`, `transactions`.

### Silver — quality and standardisation

Implemented in `transformations/silver/silver_tables.py`, supported by `utilities/common.py` and `config/pipeline_config.json`.

- Trims string values and converts blank strings to NULL.
- Standardises selected text casing, identifiers and decimal precision.
- Uses configured primary/business keys for table processing.
- Applies table-specific drop rules and warning-level quality rules.
- Retains technical metadata where needed for traceability.
- Configures SCD Type 2 behaviour for selected entities, including customers and accounts.
- Publishes curated tables under `bfsi_data.silver`.

Examples of configured checks include positive transaction amounts, valid customer/account references, PAN format, IFSC format, credit-score range and non-negative account balance. The configuration distinguishes records to drop from conditions that should be flagged as warnings.

### Gold — analytics-ready model

Implemented in `transformations/gold/`.

| Asset | Purpose |
|---|---|
| Dimensions | Conformed business dimensions, including customer, account, branch, product, channel, merchant and employee. |
| Facts | Business facts for transactions, loans, loan payments and insurance claims. |
| Date dimension | Reusable calendar dimension with integer date keys. |
| Unknown member | Standard surrogate key `-1` for unresolved dimension references. |
| Quality checks | Configured fact-to-dimension relationship checks. |
| Transaction OBT | Wide transaction-oriented dataset for simplified reporting and analysis. |

Gold objects are published under `bfsi_data.gold` and are designed for downstream BI consumption.

---

## Synthetic BFSI Data Generator

The project includes Python utilities to create a realistic practice workload with Indian-context synthetic data.

| Script | Purpose |
|---|---|
| `data loading/load_data_into_postgres.py` | Creates the `bfsi_practice` schema and loads 50,000 synthetic rows into each of 22 tables (1.1 million rows total). This is a destructive reset of that dedicated schema. |
| `data loading/load_all_tables.py` | Appends a daily synthetic business-activity batch (10,000 rows) without recreating business tables; includes a daily-run guard to avoid duplicate daily batches. |
| `data loading/load_for_stream.py` | Generates transaction events and publishes them to Azure Event Hubs. |

The generated domain covers customers, branches, accounts, transactions, cards, loans, insurance, KYC, payments, investments, merchants and operational audit activity.

---

## Repository Structure

```text
BFSI_DATA_ENGINEERING_PROJECT/
│
├── pipeline/                         # Azure Data Factory pipelines
│   ├── PL_Full_Load_PostgreSQL_to_Bronze.json
│   ├── PL_Incremental_Load_PostgreSQL_to_Bronze.json
│   └── PL_Change_Load_PostgreSQL_to_Bronze.json
│
├── linkedService/                    # PostgreSQL and ADLS linked services
├── dataset/                          # PostgreSQL and parameterised Parquet datasets
├── factory/                          # ADF factory configuration
├── integrationRuntime/               # Integration Runtime configuration
│
├── sql/
│   └── enable_postgresql_change_tracking.sql
│
├── data loading/
│   ├── load_data_into_postgres.py
│   ├── load_all_tables.py
│   └── load_for_stream.py
│
├── adb-pipeline/
│   ├── config/
│   │   └── pipeline_config.json
│   ├── utilities/
│   │   ├── common.py
│   │   └── ingest_all_tables_to_bronze.py
│   └── transformations/
│       ├── bronze/
│       ├── silver/
│       └── gold/
│
├── notebooks/                        # Databricks SQL / exploration notebook
├── BI/                               # Power BI report
├── dataset/
├── .env.example
└── requirements.txt
```

---

## Getting Started

### Prerequisites

- PostgreSQL instance reachable from the machine hosting the Self-hosted Integration Runtime.
- Azure Data Factory and a configured Self-hosted Integration Runtime.
- Azure Data Lake Storage Gen2 account with the required filesystems and permissions.
- Azure Databricks workspace with Unity Catalog access and pipeline/compute permissions.
- Azure Event Hubs namespace and Event Hub for the streaming path.
- Python 3.10+ (or a version compatible with the pinned/runtime dependencies).
- Power BI Desktop for report exploration.

### 1. Configure environment variables

Create a local `.env` file using `.env.example` as a template. Set PostgreSQL and Event Hubs values for your environment.

```bash
pip install -r requirements.txt
```

Do not commit the populated `.env` file.

### 2. Generate the source dataset

Run the initial generator only against a dedicated practice database/schema. **It drops and recreates `bfsi_practice`.**

```bash
python "data loading/load_data_into_postgres.py"
```

To append a daily synthetic workload later:

```bash
python "data loading/load_all_tables.py"
```

### 3. Enable PostgreSQL UPDATE / DELETE capture

Review and execute:

```text
sql/enable_postgresql_change_tracking.sql
```

Run it using a database role with the required table, function and trigger privileges. Verify that every source table has a primary key and validate change-log events using the SQL comments at the end of the script.

### 4. Configure and publish ADF

1. Import the factory, linked services, datasets and three pipeline JSON resources into your Data Factory.
2. Configure the Self-hosted Integration Runtime and verify PostgreSQL connectivity.
3. Configure secure PostgreSQL credentials and ADLS authentication for your environment.
4. Create and populate `public.etl_control_table` with the intended source tables, load type, watermark column, initial watermark and active flag.
5. Validate the full-load pipeline on a small table set.
6. Validate incremental ingestion and confirm the watermark advances only after successful copy.
7. Validate trigger-based update/delete ingestion and checkpoint progression.

The ADLS Parquet dataset writes to the `bronze` filesystem. The linked service and dataset configurations in source control are environment-specific templates; update endpoints and authentication before deployment.

### 5. Configure Databricks

1. Set the storage account, source schema, catalog and target schemas in `adb-pipeline/config/pipeline_config.json`.
2. Ensure Databricks has access to the ADLS Gen2 Bronze filesystem through the workspace's approved Unity Catalog storage credential/external location configuration.
3. Deploy the Bronze ingestion code and register the 22 configured tables.
4. Deploy the Silver and Gold transformation files as a Lakeflow Spark Declarative Pipelines (DLT) pipeline using the required source root/import configuration.
5. Validate row counts, data-quality outcomes, SCD2 history and Gold relationships.

### 6. Configure streaming

Set `EVENTHUB_CONNECTION_STRING`, `EVENTHUB_NAME` and the PostgreSQL variables in the local environment. Run the producer when you want to publish a finite transaction batch:

```bash
python "data loading/load_for_stream.py"
```

Deploy and configure the Databricks streaming ingestion code in `adb-pipeline/transformations/bronze/` with the Event Hubs connection details managed securely.

### 7. Consume Gold data

Connect Power BI to the published Gold tables or use the supplied report in `BI/fin_bi_report.pbix`. Configure the appropriate Databricks SQL endpoint/warehouse and authentication for your environment.

---

## Operational and Data Governance Notes

- **Checkpoint safety:** Incremental and change watermarks should advance only after the corresponding data copy succeeds. Avoid overlapping executions against a shared checkpoint.
- **Replayability:** ADF writes run-scoped folders using ingestion date and pipeline run ID. Preserve these folders according to your retention and replay policy.
- **Late-arriving data:** Timestamp watermark ingestion can miss records whose watermark value is backdated or does not change on updates. Use the trigger-based change path for UPDATE/DELETE coverage.
- **CDC retention:** Retain change-log rows until ingestion and downstream replay requirements are satisfied. Monitor table growth and define a controlled archival/purge policy.
- **Schema evolution:** Validate source schema changes against Parquet, Auto Loader and downstream Delta table expectations before promoting them.
- **Security:** Use managed identity or approved service principals for ADLS, Key Vault-backed secrets for credentials, and least-privilege database roles. Never commit real passwords, access keys, tokens or Event Hubs connection strings.
- **Data quality:** Review rejected rows and warning metrics; do not treat warning-level rules as automatic record rejection.
- **Synthetic data only:** The generator uses fabricated data. Do not load real personal, account or payment data into this practice environment.

---

## Technology Stack

| Area | Technology |
|---|---|
| Source database | PostgreSQL |
| Batch orchestration | Azure Data Factory |
| Hybrid connectivity | Self-hosted Integration Runtime |
| Data lake | Azure Data Lake Storage Gen2 |
| Event streaming | Azure Event Hubs |
| Distributed processing | Azure Databricks / Apache Spark |
| File ingestion | Databricks Auto Loader |
| Lakehouse format | Delta Lake |
| Pipeline framework | Lakeflow Spark Declarative Pipelines (DLT) |
| Data modelling | PySpark, SQL, dimensional modelling |
| BI | Power BI |
| Synthetic data | Python, Faker, psycopg2 |

---

## Project Status

The repository contains the source assets for the batch ingestion pipelines, trigger-based change capture, synthetic data generation, Event Hubs producer, Databricks Bronze/Silver/Gold transformations and Power BI report. Deployment still requires environment-specific configuration, credentials, Unity Catalog storage access and validation in the target Azure services.

## License

No license is currently specified. Add a license file before redistributing or reusing this project.
