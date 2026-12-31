# Demo runbook

## 1. Prepare the free workspaces

1. Create or open Databricks Free Edition. This demo uses Python/Spark, Delta tables, Unity Catalog, and a volume; it does not need Azure Data Factory or an Azure storage account.
2. In Catalog Explorer, open the `workspace` catalog, `scd2_demo` schema, then the managed volume named `project_files` (these have been created in the connected workspace).
3. Upload the files in this repository's `data/` folder to that volume. The notebook expects:
   - `/Volumes/workspace/scd2_demo/project_files/customer_changes.csv`
   - `/Volumes/workspace/scd2_demo/project_files/order_lines.csv`
4. Create a Snowflake trial account if you do not already have a Snowflake workspace. Snowflake's current free use is trial-credit based, so keep the warehouse small and shut it down after the demo.
5. Install Power BI Desktop if you want a live report. The warehouse is small and only needs the tiny sample data.

If your Databricks catalog, schema, or volume differs, edit the three settings at the top of the notebook.

## 2. Run Databricks Bronze/Silver

1. Import `databricks/01_bronze_silver.py` as a notebook.
2. Set the catalog, schema, and volume values at the top of the notebook.
3. Run all cells.
4. Confirm the notebook reports 7 valid customer changes, 6 valid order lines, and zero quarantined rows.
5. In the volume, open `exports/customer_changes/` and `exports/order_lines/`. Download the `part-*.csv` file from each folder. Rename local copies to `silver_customer_changes.csv` and `silver_order_lines.csv` if useful.

The notebook overwrites Bronze and Silver from the small sample files each time. This keeps the demo simple and repeatable; it is a full refresh, not an incremental Bronze load.

## 3. Load Snowflake staging tables

1. Open a Snowflake worksheet and run `snowflake/00_setup.sql`.
2. Use Snowsight's table load flow to load the Databricks `customer_changes` CSV export into `RETAIL_DEMO.CURATED.STG_CUSTOMER_CHANGES` and the `order_lines` export into `STG_ORDER_LINES`.
3. Map file fields to the columns in order. The CSV export contains a header row. Keep the complete customer file in staging; the SQL script selects a batch.
4. If you reload the exported file, clear the staging table first to avoid duplicate source rows. Do not clear `DIM_CUSTOMER` when demonstrating an incremental rerun.

## 4. Apply SCD2 and build the star schema

1. In `snowflake/01_apply_customer_scd2.sql`, set `BATCH_ID` to `B001` and run the file.
2. Repeat with `B002`, then `B003`.
3. Run `snowflake/02_build_dimensions_and_fact.sql`.
4. Run the checks in `snowflake/03_quality_checks.sql`.

Expected results after all three batches:

- `DIM_CUSTOMER`: 7 versions, 4 current rows.
- Customers 1001, 1002, and 1003 each have two versions; 1004 has one.
- `FACT_ORDER_LINE`: 6 rows, 4 distinct orders, gross sales of 214.50.
- Each fact line resolves to one customer version and one product.

Try executing B003 a second time to see that the current values do not create a duplicate version. Keep batches in chronological order. Then compare a January order for customer 1001 with a February order: their `CUSTOMER_SK` values should point to different customer versions.

## 5. Alerts and Power BI

1. If Databricks Jobs are available, create a job around the notebook task and set a failure email notification in the job settings. If Free Edition does not show the option, capture the failed-run page and explain the ADF failure branch from the architecture document.
2. In Power BI Desktop, choose the Snowflake connector and connect to `RETAIL_DEMO.CURATED`. Load the fact and dimension tables, then relate their keys.
3. Suggested measures:

```DAX
Gross Sales = SUM(FACT_ORDER_LINE[GROSS_SALES])
Order Count = DISTINCTCOUNT(FACT_ORDER_LINE[ORDER_ID])
Average Order Value = DIVIDE([Gross Sales], [Order Count])
Customer Versions = DISTINCTCOUNT(FACT_ORDER_LINE[CUSTOMER_SK])
```

4. Make one overview page for sales trends and one drill-through page for customer version history.

## 6. Walkthrough outline

1. State the business need: historical customer attributes should not be overwritten when the customer moves or changes segment.
2. Show the architecture and describe which parts run in Databricks and Snowflake.
3. Inspect source batches, including the two changed customers in B002 and the later 1002 update in B003.
4. Show Bronze/Silver counts and the quarantine tables.
5. Run the SCD2 SQL and query the version history.
6. Show the point-in-time fact join and Power BI report.
7. Show the Databricks failure notification setting or the ADF alert design, and name the manual CSV handoff as a free-account constraint.

## 7. Cost and cleanup

Do not create a scheduled recurring job for this demo. Suspend the Snowflake warehouse when you finish. Review Snowflake trial-credit usage and Azure account usage separately; this walkthrough does not require Azure resources.
