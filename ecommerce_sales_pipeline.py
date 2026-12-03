# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # E-commerce sales batch pipeline
# MAGIC
# MAGIC Upload the three source files to the paths configured in the widgets below.
# MAGIC The transformations and Delta writes use PySpark; the final requested
# MAGIC business summaries are queried with Spark SQL.

# COMMAND ----------

import re

import pandas as pd
from pyspark.sql import types as T

from ecommerce_pipeline import (
    build_customer_dimension,
    build_product_dimension,
    build_profit_by_product,
    enrich_order_lines,
    prepare_order_lines,
    write_delta_table,
)

# COMMAND ----------

# MAGIC %sh
# MAGIC pwd

# COMMAND ----------

# DBTITLE 1,Configure pipeline parameters
dbutils.widgets.text("catalog", "workspace", "Unity Catalog")
dbutils.widgets.text("schema", "ecommerce", "Schema")
dbutils.widgets.text(
    "products_path",
    "/Workspace/Users/nuthanbm51@gmail.com/PEI_Assesment/Products.csv",
    "Products CSV path",
)
dbutils.widgets.text(
    "orders_path",
    "/Workspace/Users/nuthanbm51@gmail.com/PEI_Assesment/Orders.json",
    "Orders JSON path",
)
dbutils.widgets.text(
    "customers_path",
    "/Workspace/Users/nuthanbm51@gmail.com/PEI_Assesment/Customer.xlsx",
    "Customer Excel path",
)

catalog = dbutils.widgets.get("catalog").strip()
schema = dbutils.widgets.get("schema").strip()
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog) or not re.fullmatch(
    r"[A-Za-z_][A-Za-z0-9_]*", schema
):
    raise ValueError("Catalog and schema must be simple SQL identifiers.")

products_path = dbutils.widgets.get("products_path").strip()
orders_path = dbutils.widgets.get("orders_path").strip()
customers_path = dbutils.widgets.get("customers_path").strip()
database_name = f"`{catalog}`.`{schema}`"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {database_name}")

# COMMAND ----------

# MAGIC %sh
# MAGIC #pip install openpyxl

# COMMAND ----------

# DBTITLE 1,Ingest raw source tables
# Read the Excel source on the driver, then immediately move it into Spark.
excel_path = customers_path
if excel_path.startswith("dbfs:/"):
    excel_path = "/dbfs/" + excel_path[len("dbfs:/") :]
customer_pdf = pd.read_excel(excel_path, dtype=str, engine="openpyxl")
customer_pdf = customer_pdf.astype(object).where(pd.notna(customer_pdf), None)
customer_schema = T.StructType(
    [T.StructField(name, T.StringType(), True) for name in customer_pdf.columns]
)
raw_customers = spark.createDataFrame(
    customer_pdf.to_dict(orient="records"), schema=customer_schema
)

raw_products = (
    spark.read.option("header", True)
    .option("mode", "PERMISSIVE")
    .option("quote", '"')
    .option("escape", '"')
    .csv(products_path)
)
raw_orders = (
    spark.read.option("multiLine", True)
    .option("mode", "PERMISSIVE")
    .json(orders_path)
)

# Keep source-shaped tables for traceability and reprocessing. Source headers
# contain spaces (e.g. "Customer ID"), so raw tables need Delta column mapping.
for table_name, source_data in [
    ("raw_customers", raw_customers),
    ("raw_products", raw_products),
    ("raw_orders", raw_orders),
]:
    (
        source_data.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .option("delta.columnMapping.mode", "name")
        .saveAsTable(f"{catalog}.{schema}.{table_name}")
    )

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC select * from workspace.ecommerce.raw_customers

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC select * from workspace.ecommerce.raw_orders

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC select * from workspace.ecommerce.raw_products

# COMMAND ----------

customer_dimension = build_customer_dimension(raw_customers)
product_dimension = build_product_dimension(raw_products)
accepted_orders, rejected_orders = prepare_order_lines(raw_orders)

write_delta_table(customer_dimension, f"{catalog}.{schema}.dim_customers")
write_delta_table(product_dimension, f"{catalog}.{schema}.dim_products")
write_delta_table(rejected_orders, f"{catalog}.{schema}.rejected_order_lines")

sales_master = enrich_order_lines(
    accepted_orders, customer_dimension, product_dimension
)
write_delta_table(sales_master, f"{catalog}.{schema}.fact_sales")

profit_by_product = build_profit_by_product(sales_master)
write_delta_table(
    profit_by_product, f"{catalog}.{schema}.agg_profit_by_product"
)

# Check that dimension joins did not drop or multiply valid order lines.
accepted_count = accepted_orders.count()
master_count = sales_master.count()
rejected_count = rejected_orders.count()
if accepted_count != master_count:
    raise RuntimeError(
        f"Fact row count changed during enrichment: {accepted_count} -> {master_count}"
    )

print(
    {
        "accepted_order_lines": accepted_count,
        "rejected_order_lines": rejected_count,
        "unmatched_customers": sales_master.where("customer_name IS NULL").count(),
        "unmatched_products": sales_master.where("product_name IS NULL").count(),
    }
)

# COMMAND ----------

# Business aggregates requested in SQL. These are result sets, not source-of-truth
# transformations; the reusable pipeline logic above is PySpark.
sales_master.createOrReplaceTempView("sales_master")

display(
    spark.sql(
        """
        SELECT
            category,
            SUM(line_sales_amount) AS total_sales,
            SUM(profit) AS total_profit,
            SUM(quantity) AS total_quantity,
            COUNT(DISTINCT order_id) AS order_count
        FROM sales_master
        GROUP BY category
        ORDER BY total_profit DESC
        """
    )
)

# COMMAND ----------

display(
    spark.sql(
        """
        SELECT
            date_format(order_date, 'yyyy-MM') AS order_month,
            SUM(line_sales_amount) AS total_sales,
            SUM(profit) AS total_profit,
            COUNT(DISTINCT order_id) AS order_count
        FROM sales_master
        GROUP BY date_format(order_date, 'yyyy-MM')
        ORDER BY order_month
        """
    )
)

# COMMAND ----------

display(
    spark.sql(
        """
        SELECT
            region,
            segment,
            SUM(line_sales_amount) AS total_sales,
            SUM(profit) AS total_profit,
            COUNT(DISTINCT customer_id) AS customer_count
        FROM sales_master
        GROUP BY region, segment
        ORDER BY total_profit DESC
        """
    )
)

# COMMAND ----------

# Run the focused PySpark unit tests in the same workspace folder.
from test_ecommerce_pipeline import run_tests

run_tests()