# Databricks notebook source
# MAGIC %md
# MAGIC # Retail pipeline: Bronze and Silver
# MAGIC
# MAGIC Read the two CSV files from a Unity Catalog volume, save Bronze and Silver Delta tables, and export clean files for Snowflake.

# COMMAND ----------

# Change these three values if your catalog, schema, or volume has a different name.
catalog = "workspace"
schema = "scd2_demo"
volume = "project_files"

base_path = f"/Volumes/{catalog}/{schema}/{volume}"
customer_file = f"{base_path}/customer_changes.csv"
orders_file = f"{base_path}/order_lines.csv"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")

# COMMAND ----------

# Read the customer changes into Bronze.
from pyspark.sql.functions import current_timestamp, col, trim, to_timestamp

customers_bronze = (
    spark.read.option("header", True).csv(customer_file)
    .withColumn("ingested_at", current_timestamp())
)

customers_bronze.write.format("delta").mode("overwrite").saveAsTable(
    f"{catalog}.{schema}.bronze_customer_changes"
)

display(customers_bronze)

# COMMAND ----------

# Read the order lines into Bronze.
orders_bronze = (
    spark.read.option("header", True).csv(orders_file)
    .withColumn("ingested_at", current_timestamp())
)

orders_bronze.write.format("delta").mode("overwrite").saveAsTable(
    f"{catalog}.{schema}.bronze_order_lines"
)

display(orders_bronze)

# COMMAND ----------

# Clean customer changes and separate invalid rows.
customers = (
    customers_bronze
    .withColumn("event_id", trim(col("event_id")))
    .withColumn("customer_id", trim(col("customer_id")))
    .withColumn("customer_name", trim(col("customer_name")))
    .withColumn("city", trim(col("city")))
    .withColumn("segment", trim(col("segment")))
    .withColumn("effective_ts", to_timestamp(col("effective_ts"), "yyyy-MM-dd HH:mm:ss"))
)

bad_customers = customers.filter(
    col("event_id").isNull() | (col("event_id") == "") |
    col("customer_id").isNull() | (col("customer_id") == "") |
    col("customer_name").isNull() | col("effective_ts").isNull()
)

good_customers = customers.filter(
    col("event_id").isNotNull() & (col("event_id") != "") &
    col("customer_id").isNotNull() & (col("customer_id") != "") &
    col("customer_name").isNotNull() & col("effective_ts").isNotNull()
).dropDuplicates(["event_id"])

good_customers.write.format("delta").mode("overwrite").saveAsTable(
    f"{catalog}.{schema}.silver_customer_changes"
)
bad_customers.write.format("delta").mode("overwrite").saveAsTable(
    f"{catalog}.{schema}.quarantine_customer_changes"
)

display(good_customers)

# COMMAND ----------

# Clean order lines and separate invalid rows.
orders = (
    orders_bronze
    .withColumn("order_ts", to_timestamp(col("order_ts"), "yyyy-MM-dd HH:mm:ss"))
    .withColumn("quantity", col("quantity").cast("int"))
    .withColumn("unit_price", col("unit_price").cast("decimal(12,2)"))
)

bad_orders = orders.filter(
    col("order_line_id").isNull() | col("order_ts").isNull() |
    col("customer_id").isNull() | col("product_id").isNull() |
    col("quantity").isNull() | (col("quantity") <= 0) |
    col("unit_price").isNull() | (col("unit_price") < 0)
)

good_orders = orders.filter(
    col("order_line_id").isNotNull() & col("order_ts").isNotNull() &
    col("customer_id").isNotNull() & col("product_id").isNotNull() &
    col("quantity").isNotNull() & (col("quantity") > 0) &
    col("unit_price").isNotNull() & (col("unit_price") >= 0)
).dropDuplicates(["order_line_id"])

good_orders.write.format("delta").mode("overwrite").saveAsTable(
    f"{catalog}.{schema}.silver_order_lines"
)
bad_orders.write.format("delta").mode("overwrite").saveAsTable(
    f"{catalog}.{schema}.quarantine_order_lines"
)

display(good_orders)

# COMMAND ----------

# Export Silver data as CSV files for Snowflake.
customer_export = f"{base_path}/exports/customer_changes"
orders_export = f"{base_path}/exports/order_lines"

(good_customers
 .select("event_id", "batch_id", "customer_id", "customer_name", "city", "segment", "effective_ts")
 .coalesce(1).write.mode("overwrite").option("header", True).csv(customer_export))

(good_orders
 .select("order_line_id", "order_id", "order_ts", "customer_id", "product_id", "product_name", "category", "quantity", "unit_price")
 .coalesce(1).write.mode("overwrite").option("header", True).csv(orders_export))

print("Customer rows:", good_customers.count())
print("Order rows:", good_orders.count())
print("Bad customer rows:", bad_customers.count())
print("Bad order rows:", bad_orders.count())
print("Download each part-*.csv file from:", customer_export, "and", orders_export)
