import unittest

from pyspark.sql import SparkSession, types as T
from pyspark.sql import functions as F

from ecommerce_pipeline import (
    build_customer_dimension,
    build_product_dimension,
    build_profit_by_product,
    build_sales_master,
    prepare_order_lines,
)


CUSTOMER_SCHEMA = T.StructType(
    [
        T.StructField("Customer ID", T.StringType(), True),
        T.StructField("Customer Name", T.StringType(), True),
        T.StructField("email", T.StringType(), True),
        T.StructField("phone", T.StringType(), True),
        T.StructField("address", T.StringType(), True),
        T.StructField("Segment", T.StringType(), True),
        T.StructField("Country", T.StringType(), True),
        T.StructField("City", T.StringType(), True),
        T.StructField("State", T.StringType(), True),
        T.StructField("Postal Code", T.StringType(), True),
        T.StructField("Region", T.StringType(), True),
    ]
)

PRODUCT_SCHEMA = T.StructType(
    [
        T.StructField("Product ID", T.StringType(), True),
        T.StructField("Category", T.StringType(), True),
        T.StructField("Sub-Category", T.StringType(), True),
        T.StructField("Product Name", T.StringType(), True),
        T.StructField("State", T.StringType(), True),
        T.StructField("Price per product", T.StringType(), True),
    ]
)

ORDER_SCHEMA = T.StructType(
    [
        T.StructField(name, T.StringType(), True)
        for name in [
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
    ]
)


class EcommercePipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.getOrCreate()

    def customer_data(self):
        return self.spark.createDataFrame(
            [
                (
                    "C-1",
                    "A Customer",
                    "USER@example.com",
                    "555-0100",
                    "1 Main St",
                    "Consumer",
                    "United States",
                    "Boston",
                    "MA",
                    "02108",
                    "East",
                )
            ],
            CUSTOMER_SCHEMA,
        )

    def product_data(self):
        return self.spark.createDataFrame(
            [
                ("P-1", "Office", "Paper", "Paper A", "New York", "2.00"),
                ("P-1", "Office", "Paper", "Paper A", "Ohio", "4.00"),
            ],
            PRODUCT_SCHEMA,
        )

    def order_data(self):
        return self.spark.createDataFrame(
            [
                (
                    "1",
                    "O-1",
                    "21/8/2016",
                    "25/8/2016",
                    "Standard Class",
                    "C-1",
                    "P-1",
                    "2",
                    "10.00",
                    "0.10",
                    "3.00",
                ),
                (
                    "2",
                    "O-2",
                    "22/8/2016",
                    "26/8/2016",
                    "First Class",
                    "UNKNOWN",
                    "UNKNOWN",
                    "1",
                    "5.00",
                    "0.00",
                    "-1.00",
                ),
            ],
            ORDER_SCHEMA,
        )

    def test_product_dimension_deduplicates_state_rows_and_averages_price(self):
        dimension = build_product_dimension(self.product_data())

        self.assertEqual(dimension.count(), 1)
        product = dimension.first()
        self.assertEqual(product.product_id, "P-1")
        self.assertEqual(product.source_state_count, 2)
        self.assertEqual(str(product.catalog_unit_price), "3.0000")
        self.assertEqual(product.source_record_count, 2)

    def test_customer_dimension_normalizes_email_and_collapses_duplicate_ids(self):
        customers = self.customer_data().unionByName(self.customer_data())
        dimension = build_customer_dimension(customers)

        self.assertEqual(dimension.count(), 1)
        customer = dimension.first()
        self.assertEqual(customer.email, "user@example.com")
        self.assertEqual(customer.source_record_count, 2)

    def test_order_validation_separates_bad_rows_and_reports_reasons(self):
        invalid_quantity_orders = self.order_data().withColumn(
            "Quantity",
            F.when(F.col("`Row ID`") == "2", F.lit("0")).otherwise(
                F.col("Quantity")
            ),
        )
        accepted, rejected = prepare_order_lines(invalid_quantity_orders)

        self.assertEqual(accepted.count(), 1)
        self.assertEqual(rejected.count(), 1)
        self.assertIn("invalid_quantity", rejected.first()["_reject_reason"])
        self.assertEqual(accepted.first().order_date.strftime("%Y-%m-%d"), "2016-08-21")

    def test_enrichment_preserves_lines_and_left_joins_unmatched_dimensions(self):
        master = build_sales_master(
            self.order_data(), self.customer_data(), self.product_data()
        )

        self.assertEqual(master.count(), 2)
        matched = master.where("order_id = 'O-1'").first()
        unmatched = master.where("order_id = 'O-2'").first()
        self.assertEqual(matched.category, "Office")
        self.assertEqual(matched.customer_name, "A Customer")
        self.assertEqual(str(matched.line_sales_amount), "10.0000")
        self.assertIsNone(unmatched.category)
        self.assertIsNone(unmatched.customer_name)

    def test_profit_aggregate_sums_sales_profit_and_quantity(self):
        master = build_sales_master(
            self.order_data(), self.customer_data(), self.product_data()
        )
        aggregate = build_profit_by_product(master)

        self.assertEqual(aggregate.count(), 2)
        matched_product = aggregate.where("product_id = 'P-1'").first()
        self.assertEqual(str(matched_product.total_sales), "10.0000")
        self.assertEqual(str(matched_product.total_profit), "3.0000")
        self.assertEqual(matched_product.total_quantity, 2)


def run_tests():
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(EcommercePipelineTests)
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    if not result.wasSuccessful():
        raise AssertionError("E-commerce pipeline unit tests failed.")
    return result


if __name__ == "__main__":
    run_tests()
