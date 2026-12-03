from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_customer_dimension(customers: DataFrame) -> DataFrame:
    """Create one deterministic customer dimension row per customer ID."""
    required = [
        "Customer ID",
        "Customer Name",
        "email",
        "phone",
        "address",
        "Segment",
        "Country",
        "City",
        "State",
        "Postal Code",
        "Region",
    ]
    _require_columns(customers, required, "customer")

    cleaned = customers.select(
        *[
            F.trim(F.col(column).cast("string")).alias(column)
            for column in required
        ]
    ).where(F.col("Customer ID").isNotNull() & (F.col("Customer ID") != ""))

    return cleaned.groupBy(F.col("Customer ID").alias("customer_id")).agg(
        F.min("Customer Name").alias("customer_name"),
        F.min(F.lower("email")).alias("email"),
        F.min("phone").alias("phone"),
        F.min("address").alias("address"),
        F.min("Segment").alias("segment"),
        F.min("Country").alias("country"),
        F.min("City").alias("city"),
        F.min("State").alias("state"),
        F.min("Postal Code").alias("postal_code"),
        F.min("Region").alias("region"),
        F.count(F.lit(1)).alias("source_record_count"),
    )


def build_product_dimension(products: DataFrame) -> DataFrame:
    """Collapse state-level product records to a unique product-ID dimension."""
    required = [
        "Product ID",
        "Category",
        "Sub-Category",
        "Product Name",
        "State",
        "Price per product",
    ]
    _require_columns(products, required, "product")

    cleaned = products.select(
        F.trim(F.col("Product ID").cast("string")).alias("product_id"),
        F.trim(F.col("Category").cast("string")).alias("category"),
        F.trim(F.col("Sub-Category").cast("string")).alias("sub_category"),
        F.trim(F.col("Product Name").cast("string")).alias("product_name"),
        F.trim(F.col("State").cast("string")).alias("source_state"),
        F.col("Price per product").cast("decimal(18,4)").alias("catalog_unit_price"),
    ).where(F.col("product_id").isNotNull() & (F.col("product_id") != ""))

    return cleaned.groupBy("product_id").agg(
        F.min("category").alias("category"),
        F.min("sub_category").alias("sub_category"),
        F.min("product_name").alias("product_name"),
        F.avg("catalog_unit_price").cast("decimal(18,4)").alias(
            "catalog_unit_price"
        ),
        F.countDistinct("source_state").alias("source_state_count"),
        F.count(F.lit(1)).alias("source_record_count"),
    )


def prepare_order_lines(orders: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Type and validate order lines; return (accepted, rejected) dataframes."""
    required = [
        "Row ID",
        "Order ID",
        "Order Date",
        "Ship Date",
        "Ship Mode",
        "Customer ID",
        "Product ID",
        "Quantity",
        "Price",
        "Discount",
        "Profit",
    ]
    _require_columns(orders, required, "order")

    typed = orders.select(
        F.col("Row ID").cast("long").alias("order_line_id"),
        F.trim(F.col("Order ID").cast("string")).alias("order_id"),
        F.to_date(F.col("Order Date"), "d/M/yyyy").alias("order_date"),
        F.to_date(F.col("Ship Date"), "d/M/yyyy").alias("ship_date"),
        F.trim(F.col("Ship Mode").cast("string")).alias("ship_mode"),
        F.trim(F.col("Customer ID").cast("string")).alias("customer_id"),
        F.trim(F.col("Product ID").cast("string")).alias("product_id"),
        F.col("Quantity").cast("integer").alias("quantity"),
        F.col("Price").cast("decimal(18,4)").alias("line_sales_amount"),
        F.col("Discount").cast("decimal(8,4)").alias("discount"),
        F.col("Profit").cast("decimal(18,4)").alias("profit"),
    )

    checks = [
        (F.col("order_line_id").isNull(), "invalid_row_id"),
        (
            F.col("order_id").isNull() | (F.col("order_id") == ""),
            "missing_order_id",
        ),
        (F.col("order_date").isNull(), "invalid_order_date"),
        (F.col("ship_date").isNull(), "invalid_ship_date"),
        (
            F.col("ship_mode").isNull() | (F.col("ship_mode") == ""),
            "missing_ship_mode",
        ),
        (
            F.col("customer_id").isNull() | (F.col("customer_id") == ""),
            "missing_customer_id",
        ),
        (
            F.col("product_id").isNull() | (F.col("product_id") == ""),
            "missing_product_id",
        ),
        (F.col("quantity").isNull() | (F.col("quantity") <= 0), "invalid_quantity"),
        (
            F.col("line_sales_amount").isNull() | (F.col("line_sales_amount") < 0),
            "invalid_price",
        ),
        (
            F.col("discount").isNull()
            | (F.col("discount") < 0)
            | (F.col("discount") > 1),
            "invalid_discount",
        ),
        (F.col("profit").isNull(), "invalid_profit"),
    ]
    reason = F.concat_ws(
        "; ",
        *[F.when(condition, F.lit(message)) for condition, message in checks],
    )
    classified = typed.withColumn("_reject_reason", reason)

    accepted = classified.where(F.col("_reject_reason") == "").drop("_reject_reason")
    rejected = classified.where(F.col("_reject_reason") != "")
    return accepted, rejected


def build_sales_master(
    orders: DataFrame, customers: DataFrame, products: DataFrame
) -> DataFrame:
    """Enrich valid order lines without losing or multiplying source lines."""
    customer_dimension = build_customer_dimension(customers)
    product_dimension = build_product_dimension(products)
    accepted, _ = prepare_order_lines(orders)
    return enrich_order_lines(accepted, customer_dimension, product_dimension)


def enrich_order_lines(
    accepted_orders: DataFrame,
    customer_dimension: DataFrame,
    product_dimension: DataFrame,
) -> DataFrame:
    """Join validated orders to already-built dimensions."""
    enriched = (
        accepted_orders.join(
            customer_dimension.drop("source_record_count"), "customer_id", "left"
        )
        .join(product_dimension.drop("source_record_count"), "product_id", "left")
        .withColumn(
            "profit_margin",
            F.when(
                F.col("line_sales_amount") != 0,
                F.col("profit") / F.col("line_sales_amount"),
            ),
        )
    )

    return enriched


def build_profit_by_product(sales_master: DataFrame) -> DataFrame:
    """Aggregate sales and profit at category, sub-category, and product grain."""
    return sales_master.groupBy(
        "category", "sub_category", "product_id", "product_name"
    ).agg(
        F.sum("line_sales_amount").alias("total_sales"),
        F.sum("profit").alias("total_profit"),
        F.sum("quantity").alias("total_quantity"),
        F.countDistinct("order_id").alias("order_count"),
        F.avg("discount").alias("average_discount"),
    )


def write_delta_table(data: DataFrame, table_name: str) -> None:
    """Replace a managed Delta table with the current batch snapshot."""
    data.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(table_name)


def _require_columns(data: DataFrame, required: list[str], dataset: str) -> None:
    missing = sorted(set(required) - set(data.columns))
    if missing:
        raise ValueError(
            f"{dataset} input is missing required columns: {', '.join(missing)}"
        )
