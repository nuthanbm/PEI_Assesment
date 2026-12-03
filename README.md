# Databricks e-commerce sales pipeline

## Deliverables

- `ecommerce_sales_pipeline.py` — Databricks source notebook: ingest, transform,
  persist Delta tables, run SQL summaries, and invoke tests.
- `ecommerce_pipeline.py` — reusable PySpark transformations.
- `test_ecommerce_pipeline.py` — focused `unittest` cases for validation,
  product deduplication, and join cardinality.

## Run

1. Import all three Python files into the same Databricks Repo or workspace folder.
2. Upload `Products.csv`, `Orders.json`, and `Customer.xlsx` to Databricks-accessible
   storage. The notebook defaults to
   `dbfs:/FileStore/tables/ecommerce/`; change its path widgets to your Unity
   Catalog Volume paths if DBFS FileStore is unavailable.
3. Use a cluster with PySpark, pandas, and `openpyxl` available. The Excel source
   is read on the driver and converted to a Spark DataFrame; the larger CSV and
   JSON sources are read with Spark.
4. Set the catalog/schema widgets and run `ecommerce_sales_pipeline.py`.

The notebook creates these managed Delta tables in the selected schema:

| Table | Grain |
|---|---|
| `raw_customers`, `raw_products`, `raw_orders` | Source rows |
| `dim_customers` | One row per customer ID |
| `dim_products` | One row per product ID |
| `rejected_order_lines` | Invalid order lines with rejection reasons |
| `fact_sales` | One enriched valid order line |
| `agg_profit_by_product` | Category, sub-category, product |

The run replaces each table with the current input snapshot. Re-run safely after
correcting source data; for incremental production ingestion, add a watermark
and Delta `MERGE` policy rather than appending these snapshots.

## Assumptions for the incomplete task bullets

- The enriched master is an order-line fact joined to customer and product
  dimensions, retaining unmatched dimension keys with null descriptive values.
- Product source rows repeat a product across states. The product dimension is
  keyed by `Product ID`; descriptive attributes use a deterministic minimum,
  catalog price is averaged across source rows, and source-state/row counts are
  retained to expose the collapse.
- `Orders.Price` is the line sales amount (not unit price); profit is taken from
  the order source. Catalog unit price is kept as a separate product attribute.
- Profit is aggregated by category, sub-category, and product. The SQL result
  sets show sales/profit/quantity by category, sales/profit by month, and
  sales/profit by customer region and segment.
- Dates are parsed as day/month/year. Invalid required fields, non-positive
  quantities, negative sales amounts, and discounts outside `[0, 1]` go to the
  rejected-lines table; unmatched customer/product IDs do not reject a valid
  order line.

The task description did not specify the exact SQL dimensions or measures, so
the summary selections above are practical defaults and can be adapted.
