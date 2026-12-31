# Retail Customer History Pipeline

An end-to-end portfolio project for ingesting retail customer and order changes, applying data quality rules, keeping customer history with SCD Type 2, and serving a star schema to Power BI.

## What this project demonstrates

- Bronze and Silver processing in Databricks with Delta tables.
- Batch-aware and repeatable ingestion of customer changes and order lines.
- A Snowflake `DIM_CUSTOMER` with Type 2 history (`VALID_FROM`, `VALID_TO`, `IS_CURRENT`).
- Snowflake product and date dimensions plus an order-line fact table.
- Point-in-time fact-to-dimension joins, so each order uses the customer version valid on its order timestamp.
- Pipeline failure notifications and a documented ADF orchestration design.

## Architecture

```mermaid
flowchart LR
    A[CSV source batches] --> B[Unity Catalog Volume]
    B --> C[Databricks notebook]
    C --> D[Bronze Delta]
    D --> E[Silver Delta + quarantine]
    E --> F[CSV export]
    F --> G[Snowflake staging tables]
    G --> H[DIM_CUSTOMER SCD Type 2]
    G --> I[DIM_PRODUCT + DIM_DATE]
    H --> FACT[FACT_ORDER_LINE]
    I --> FACT
    FACT --> K[Power BI]
    JOB[Databricks Job: runnable orchestration] --> C
    ADF[ADF: overview design only] -. could orchestrate .-> C
```

The demo uses a manual CSV handoff from Databricks to Snowflake so it can be followed with separate free accounts. A production design could replace that handoff with a governed connector or cloud-storage stage. Azure Data Factory is described as a target orchestration option; it is not required to run this project.

## Repository map

| Path | Purpose |
| --- | --- |
| `data/customer_changes.csv` | Three chronological customer batches, including two updates |
| `data/order_lines.csv` | Sample order-line fact input |
| `databricks/01_bronze_silver.py` | Databricks notebook source for ingestion, validation, and export |
| `snowflake/00_setup.sql` | Snowflake database, staging, and dimensional table DDL |
| `snowflake/01_apply_customer_scd2.sql` | Incremental SCD Type 2 logic, executed one batch at a time |
| `snowflake/02_build_dimensions_and_fact.sql` | Product/date dimensions and point-in-time order facts |
| `snowflake/03_quality_checks.sql` | Review queries for history and fact integrity |
| `docs/architecture-and-orchestration.md` | Medallion design, ADF overview, and alert flow |
| `docs/demo-runbook.md` | Setup and demo sequence |
| `docs/linkedin-post.md` | Draft project announcement |
| `docs/references.md` | Public project and learning references |

## Free-account notes

- Databricks Free Edition is no-cost and uses serverless compute. It has fair-use quotas and feature limits; the notebook avoids Auto Loader, external cloud storage, and classic clusters. Upload the small CSV files to a Unity Catalog volume.
- Snowflake currently offers trial accounts with free usage credits. It is not a permanent free tier; suspend the warehouse after the demo and monitor the trial balance.
- Azure free accounts have time-limited credits and selected free service quotas. This project does not need Azure resources to run. The ADF design is an overview only.
- Power BI Desktop can connect to Snowflake. If a live connection is inconvenient for the portfolio demo, export the Snowflake fact view to CSV and build the report from that file.
- Availability of Databricks job email notifications depends on the workspace and account settings. If the option is absent, keep the failed run visible and include the alert design in the walkthrough.

## Quick start

1. In Databricks, create a schema such as `main.scd2_demo` and a managed volume named `project_files`.
2. Upload both files from `data/` to `/Volumes/main/scd2_demo/project_files/`.
3. Import `databricks/01_bronze_silver.py` as a notebook, edit the three settings at the top (`catalog`, `schema`, and `volume`), then run it.
4. Download the generated CSV part files under the notebook's `exports/` folders. Upload them to the matching Snowflake staging tables using Snowsight.
5. In Snowflake, run `snowflake/00_setup.sql`, then run `snowflake/01_apply_customer_scd2.sql` for `B001`, `B002`, and `B003` in order.
6. Run `snowflake/02_build_dimensions_and_fact.sql`, then use the queries in `snowflake/03_quality_checks.sql` to inspect the model.
7. Connect Power BI to Snowflake and build the report from `FACT_ORDER_LINE` joined to the dimensions.

Detailed steps and expected results are in [`docs/demo-runbook.md`](docs/demo-runbook.md).

## SCD Type 2 behavior

`DIM_CUSTOMER` stores one row per customer version. A changed customer event closes the current row at the event timestamp and inserts a new current row. An unchanged event creates no new version. The sample contains only actual changes; apply batches in chronological order, with at most one change per customer in each batch. Re-running the latest batch does not create another version.

The order fact resolves `CUSTOMER_SK` with `VALID_FROM <= ORDER_TS < VALID_TO`. This is the key historical join that preserves the customer attributes as they were when the order happened.

## Alerting

Use a Databricks Job for the runnable demo. Configure a failure email under the job's notifications if the Free Edition workspace exposes that setting. The design document also shows the ADF failure branch to an email or webhook destination. No notification is sent by this repository itself.

## Inspiration and references

The project format follows common portfolio patterns: a clear business use case, Medallion layers, SCD2 history, fact/dimension modeling, dashboarding, and an architecture walkthrough. See [`docs/references.md`](docs/references.md). The references are for learning and format only; this project uses its own sample data and implementation.

## Next improvements

- Replace CSV handoff with a secured automated Snowflake load.
- Add schema contracts and a richer quarantine report.
- Add incremental watermarking and late-arriving event handling.
- Add CI checks and a deployment bundle after the free-account version is working.
