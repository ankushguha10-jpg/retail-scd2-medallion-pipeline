# LinkedIn project post draft

🚀 I built a hands-on SCD Type 2 data pipeline using Databricks, Snowflake, SQL, and Power BI.

The project follows a Medallion flow:

• Databricks Bronze: land customer-change and order-line files in Delta tables.
• Databricks Silver: validate, parse, deduplicate, and quarantine invalid records.
• Snowflake: maintain customer history with SCD Type 2 and build product/date dimensions plus an order-line fact table.
• Power BI: report sales using the customer version that was valid when each order happened.

I also documented a Databricks Jobs failure alert and an Azure Data Factory orchestration design. I used free-account-friendly components and a manual CSV handoff into Snowflake, so the demo is clear about what is running and what is an architecture overview.

Key learning: the fact table must join to a Type 2 dimension by effective time (`VALID_FROM <= ORDER_TS < VALID_TO`), otherwise history in the dimension does not carry through to analytics.

GitHub: [add repository link]

Next, I’m adding a Power BI report and a short walkthrough of the SCD2 merge.

#DataEngineering #Databricks #Snowflake #SQL #PowerBI #SCDType2 #MedallionArchitecture #DataWarehouse

## Suggested post assets

1. Architecture diagram from `docs/architecture-and-orchestration.md`.
2. Screenshot of customer 1001's two dimension versions.
3. Screenshot of the Power BI sales page.
4. Optional 60–90 second screen recording: show a batch, run SQL, then query the new version.
