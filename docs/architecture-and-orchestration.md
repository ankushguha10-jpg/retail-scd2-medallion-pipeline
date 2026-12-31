# Architecture and orchestration

## Medallion and warehouse responsibilities

| Stage | Platform | What happens | Main assets |
| --- | --- | --- | --- |
| Source | CSV files | Small, repeatable customer-change batches and order lines | `customer_changes.csv`, `order_lines.csv` |
| Bronze | Databricks Delta | Preserve source columns and add ingest timestamp | `bronze_customer_changes`, `bronze_order_lines` |
| Silver | Databricks Delta | Parse types, normalize strings, deduplicate, separate invalid rows | `silver_customer_changes`, `silver_order_lines`, quarantine tables |
| Warehouse stage | Snowflake | Receive curated CSV files from Databricks | `STG_CUSTOMER_CHANGES`, `STG_ORDER_LINES` |
| Gold / serving | Snowflake | Apply SCD2, build dimensions and facts, support BI | `DIM_CUSTOMER`, `DIM_PRODUCT`, `DIM_DATE`, `FACT_ORDER_LINE` |
| BI | Power BI | Report sales and customer history | Snowflake model or exported CSV |

Databricks owns file ingestion and the Bronze/Silver transformations. Snowflake is the SQL warehouse database and owns the serving model. The notebook overwrites the tiny Bronze/Silver sample tables on each run to keep the demo easy to follow. For this free-account exercise, the transfer from Databricks to Snowflake is a manual CSV export/upload.

## SCD Type 2 rules

`CUSTOMER_ID` is the natural key. A row's tracked attributes are name, city, and segment. The attribute hash detects changes. A changed event expires the current row at its effective timestamp and inserts a new row with an open-ended `VALID_TO`. `SOURCE_EVENT_ID` prevents duplicate inserts, and `CUSTOMER_SK` is deterministic. The sample contains change events only and is applied in chronological order.

The sample has three chronological batches. B001 inserts four customers. B002 changes 1001 and 1003. B003 changes 1002. Apply each batch once in that order. A batch is intentionally limited to at most one event per customer; handling multiple ordered changes for one customer in a single batch is a follow-up enhancement.

The fact table grain is one order line. For every order line, the dimension join checks `ORDER_TS >= VALID_FROM AND ORDER_TS < VALID_TO`. The report therefore shows customer attributes as they stood when the sale happened.

## Runnable orchestration in Databricks

Create a Databricks Job with one notebook task for `01_bronze_silver.py`. The notebook reads the two files from the volume, overwrites Bronze and Silver tables, writes invalid rows to quarantine tables, then writes Snowflake-ready CSV exports. For the demo, run the notebook manually and inspect the row counts it prints.

For a job run, configure a failure notification on the job if the notification control is available in the workspace. Use a personal email that is allowed by the workspace. To show the alert, intentionally point a test run to a missing input path, inspect the failed task, and then restore the path before the successful run. Do not leave the job on a recurring schedule; the demo uses manual runs.

## ADF orchestration overview (design only)

If Azure Data Factory is added later, the target orchestration can look like this:

```mermaid
flowchart TD
    T[Schedule or file-arrival trigger] --> V[Validate batch and parameters]
    V --> C[Copy source files to lake landing]
    C --> D[Run Databricks Bronze/Silver notebook]
    D --> Q{Quality gates passed?}
    Q -- No --> X[Stop run and write failure details]
    Q -- Yes --> S[Load Snowflake staging tables]
    S --> M[Run Snowflake SCD2 and fact SQL]
    M --> R[Refresh Power BI semantic model]
    X --> A[Email or webhook alert]
    M -- Failure --> A
```

ADF's activity dependencies and failure branch are an architecture explanation, not a deployed resource in this repository. The current no-ADF demo uses Databricks Jobs for the notebook step, then a manual Snowflake load and SQL run.

## Monitoring and alert content

Useful run context for an alert includes pipeline/job name, run ID, batch IDs seen, source and Silver row counts, quarantine counts, failed task, and a link to the run. The starter notebook prints the core counts. A production version would persist those values in a run-audit table and include the audit key in the alert.

## Power BI report ideas

- Sales by month, category, and customer segment.
- Order count, gross sales, average order value, and distinct customers.
- Customer segment mix using the historical version attached to each order.
- A customer history drill-through table with `VALID_FROM`, `VALID_TO`, and `IS_CURRENT`.
- A data quality page with source counts, quarantine counts, and missing dimension matches.
