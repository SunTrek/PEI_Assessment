"""Pytest unit tests for the e-commerce PySpark transformations."""

from datetime import date
from decimal import Decimal

import pytest
from pyspark.sql import SparkSession

from ecommerce_pipeline import (
    aggregate_profit,
    build_customer_product_enriched,
    build_enriched_orders,
    clean_customers,
    clean_products,
    prepare_orders,
    qualified_table_name,
    sanitize_delta_column_names,
)


@pytest.fixture(scope="session")
def spark():
    """Reuse Databricks' active Spark session or start a local test session."""
    session = SparkSession.getActiveSession()
    owns_session = session is None
    if owns_session:
        session = (
            SparkSession.builder.master("local[2]")
            .appName("ecommerce-pipeline-pytest")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .getOrCreate()
        )
    yield session
    if owns_session:
        session.stop()


def order_source(spark, rows):
    columns = [
        "Row ID", "Order ID", "Order Date", "Ship Date", "Ship Mode",
        "Customer ID", "Product ID", "Quantity", "Price", "Discount", "Profit",
    ]
    string_rows = [
        tuple(None if value is None else str(value) for value in row)
        for row in rows
    ]
    return spark.createDataFrame(string_rows, columns)


def customer_source(spark, rows):
    return spark.createDataFrame(rows, ["Customer ID", "Customer Name", "Country"])


def product_source(spark, rows):
    return spark.createDataFrame(rows, ["Product ID", "Category", "Sub-Category"])


def test_profit_rounding_and_year_extraction(spark):
    raw = sanitize_delta_column_names(order_source(spark, [
        (1, "O-1", "5/9/2016", "6/9/2016", "Standard", "C-1", "P-1", 2, 10, 0, 1.235),
        (2, "O-2", "6/9/2016", "7/9/2016", "Standard", "C-1", "P-1", 1, 4, 0, -1.236),
    ]))
    valid, rejected = prepare_orders(raw)
    assert rejected.count() == 0
    customers, _ = clean_customers(
        sanitize_delta_column_names(customer_source(spark, [("C-1", "A. Customer", "US")]))
    )
    products, _ = clean_products(
        sanitize_delta_column_names(product_source(spark, [("P-1", "Technology", "Accessories")]))
    )

    enriched = build_enriched_orders(valid, customers, products).orderBy("row_id").collect()
    assert enriched[0]["order_date"] == date(2016, 9, 5)
    assert enriched[0]["order_year"] == 2016
    assert enriched[0]["profit"] == Decimal("1.24")
    assert enriched[1]["profit"] == Decimal("-1.24")


def test_duplicate_order_row_ids_are_quarantined(spark):
    raw = order_source(spark, [
        (7, "O-1", "5/9/2016", "6/9/2016", "Standard", "C-1", "P-1", 1, 2, 0, 1),
        (7, "O-2", "6/9/2016", "7/9/2016", "Standard", "C-1", "P-1", 1, 2, 0, 2),
    ])
    valid, rejected = prepare_orders(raw)
    assert valid.count() == 0
    assert rejected.count() == 2
    reasons = {row["reject_reason"] for row in rejected.select("reject_reason").collect()}
    assert reasons == {"duplicate_row_id"}


def test_bad_date_or_profit_is_rejected_with_reason(spark):
    raw = order_source(spark, [
        (1, "O-1", "31/02/2016", "1/3/2016", "Standard", "C-1", "P-1", 1, 2, 0, 1),
        (2, "O-2", "1/3/2016", "2/3/2016", "Standard", "C-1", "P-1", 1, 2, 0, "not-money"),
    ])
    valid, rejected = prepare_orders(raw)
    assert valid.count() == 0
    reasons = {row["reject_reason"] for row in rejected.select("reject_reason").collect()}
    assert reasons == {"missing_or_invalid_order_date", "missing_or_invalid_profit"}


def test_conflicting_product_category_is_excluded(spark):
    raw = product_source(spark, [
        ("P-1", "Technology", "Accessories"),
        ("P-1", "Technology", "Phones"),
        ("P-2", "Furniture", "Chairs"),
        ("P-2", "Furniture", "Chairs"),
    ])
    products, issues = clean_products(raw)
    assert [row["product_id"] for row in products.collect()] == ["P-2"]
    assert issues.first()["reason"] == "conflicting_category_or_sub_category"


def test_unmapped_product_is_retained_and_customer_product_pairs_are_distinct(spark):
    raw = order_source(spark, [
        (1, "O-1", "5/9/2016", "6/9/2016", "Standard", "C-1", "P-MISSING", 1, 2, 0, 3.00),
        (2, "O-2", "6/9/2016", "7/9/2016", "Standard", "C-1", "P-MISSING", 1, 2, 0, 4.00),
    ])
    valid, _ = prepare_orders(raw)
    customers, _ = clean_customers(customer_source(spark, [("C-1", "A. Customer", "US")]))
    products, _ = clean_products(product_source(spark, [("P-1", "Technology", "Accessories")]))
    enriched = build_enriched_orders(valid, customers, products)

    assert enriched.count() == 2
    assert enriched.filter("category = 'Unmapped'").count() == 2
    pairs = build_customer_product_enriched(enriched)
    assert pairs.count() == 1
    assert aggregate_profit(enriched).first()["total_profit"] == Decimal("7.00")


def test_duplicate_dimensions_collapse_and_conflicting_customer_is_excluded(spark):
    customers, customer_issues = clean_customers(customer_source(spark, [
        ("C-1", "A. Customer", "US"),
        ("C-1", "A. Customer", "US"),
    ]))
    products, product_issues = clean_products(product_source(spark, [
        ("P-1", "Technology", "Accessories"),
        ("P-1", "Technology", "Accessories"),
    ]))
    assert customers.count() == 1
    assert products.count() == 1
    assert customer_issues.count() == 0
    assert product_issues.count() == 0

    ambiguous, issues = clean_customers(customer_source(spark, [
        ("C-2", "First Name", "US"),
        ("C-2", "Other Name", "US"),
    ]))
    assert ambiguous.count() == 0
    assert issues.first()["reason"] == "conflicting_customer_name_or_country"


def test_aggregate_keeps_year_category_and_customer_groups_separate(spark):
    raw = order_source(spark, [
        (1, "O-1", "5/9/2016", "6/9/2016", "Standard", "C-1", "P-1", 1, 2, 0, 3),
        (2, "O-2", "6/9/2016", "7/9/2016", "Standard", "C-1", "P-2", 1, 2, 0, 4),
        (3, "O-3", "5/9/2017", "6/9/2017", "Standard", "C-2", "P-1", 1, 2, 0, 2),
    ])
    valid, _ = prepare_orders(raw)
    customers, _ = clean_customers(customer_source(spark, [
        ("C-1", "A. Customer", "US"),
        ("C-2", "B. Customer", "CA"),
    ]))
    products, _ = clean_products(product_source(spark, [
        ("P-1", "Technology", "Accessories"),
        ("P-2", "Furniture", "Chairs"),
    ]))
    aggregated = aggregate_profit(build_enriched_orders(valid, customers, products))
    actual = {
        (row["order_year"], row["category"], row["customer_id"]): row["total_profit"]
        for row in aggregated.collect()
    }
    assert actual == {
        (2016, "Technology", "C-1"): Decimal("3.00"),
        (2016, "Furniture", "C-1"): Decimal("4.00"),
        (2017, "Technology", "C-2"): Decimal("2.00"),
    }


def test_missing_source_columns_fail_early(spark):
    raw = spark.createDataFrame([("C-1",)], ["Customer ID"])
    with pytest.raises(ValueError, match="missing required source columns"):
        clean_customers(raw)


def test_delta_column_names_are_sanitized_and_collisions_fail(spark):
    raw = customer_source(spark, [("C-1", "A. Customer", "US")])
    sanitized = sanitize_delta_column_names(raw)
    assert sanitized.columns == ["customer_id", "customer_name", "country"]
    assert clean_customers(sanitized)[0].count() == 1

    colliding = spark.createDataFrame([(1, 2)], ["Customer ID", "customer_id"])
    with pytest.raises(ValueError, match="collide after Delta-safe normalization"):
        sanitize_delta_column_names(colliding)


def test_qualified_table_name_validates_identifiers():
    assert qualified_table_name("main", "sales", "enriched_orders") == (
        "`main`.`sales`.`enriched_orders`"
    )
    with pytest.raises(ValueError):
        qualified_table_name("main; DROP SCHEMA x", "sales", "orders")
