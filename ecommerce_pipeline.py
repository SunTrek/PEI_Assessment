"""Reusable PySpark transformations for the e-commerce sales pipeline.

Input DataFrames use the source headers from Customer.csv, Orders.json, and
Products.csv. Import this file from its absolute Workspace folder path; it has
no table writes or other execution side effects.
"""

from __future__ import annotations

import re
from typing import Tuple

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.window import Window


CUSTOMER_FIELDS = {
    "Customer ID": "customer_id",
    "Customer Name": "customer_name",
    "Country": "country",
}

PRODUCT_FIELDS = {
    "Product ID": "product_id",
    "Category": "category",
    "Sub-Category": "sub_category",
}

ORDER_FIELDS = {
    "Row ID": "row_id_raw",
    "Order ID": "order_id",
    "Order Date": "order_date_raw",
    "Ship Date": "ship_date_raw",
    "Ship Mode": "ship_mode",
    "Customer ID": "customer_id",
    "Product ID": "product_id",
    "Quantity": "quantity_raw",
    "Price": "price_raw",
    "Discount": "discount_raw",
    "Profit": "profit_raw",
}


def _quoted_col(name: str):
    """Return a Spark column reference safe for source headers with spaces."""
    return F.col("`" + name.replace("`", "``") + "`")


def _delta_safe_name(name: str) -> str:
    """Normalize a source header to a Delta-safe snake_case name."""
    normalized = re.sub(r"[^A-Za-z0-9_]+", "_", name.strip()).lower()
    normalized = re.sub(r"_+", "_", normalized).strip("_") or "column"
    if normalized[0].isdigit():
        normalized = f"col_{normalized}"
    return normalized


def sanitize_delta_column_names(df: DataFrame) -> DataFrame:
    """Return the same source values with Delta-safe snake_case column names.

    Raise an error if two source headers normalize to the same name rather than
    silently renaming or dropping a column.
    """
    if len(df.columns) != len(set(df.columns)):
        raise ValueError("Source contains duplicate column headers; resolve them before writing Delta.")
    normalized = [_delta_safe_name(name) for name in df.columns]
    if len(normalized) != len(set(normalized)):
        collisions = sorted({name for name in normalized if normalized.count(name) > 1})
        raise ValueError(f"Source headers collide after Delta-safe normalization: {collisions}")
    return df.select(*[_quoted_col(old).alias(new) for old, new in zip(df.columns, normalized)])


def _resolve_source_name(available_columns: set, source_name: str):
    if source_name in available_columns:
        return source_name
    normalized_name = _delta_safe_name(source_name)
    if normalized_name in available_columns:
        return normalized_name
    return None


def _require_columns(df: DataFrame, fields: dict, dataset: str) -> None:
    available_columns = set(df.columns)
    missing = sorted(
        source
        for source in fields
        if _resolve_source_name(available_columns, source) is None
    )
    if missing:
        raise ValueError(f"{dataset} is missing required source columns: {missing}")


def _trimmed_string(source_name: str):
    value = F.trim(_quoted_col(source_name).cast("string"))
    return F.when(value.isNull() | (value == ""), F.lit(None).cast("string")).otherwise(value)


def _standardize(df: DataFrame, fields: dict, dataset: str) -> DataFrame:
    _require_columns(df, fields, dataset)
    available_columns = set(df.columns)
    return df.select(
        *[
            _trimmed_string(_resolve_source_name(available_columns, source)).alias(target)
            for source, target in fields.items()
        ]
    )


def clean_customers(raw_customers: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """Return a unique customer dimension and rejected customer-key records.

    Exact duplicates collapse. A customer ID with conflicting name/country
    values is excluded from the dimension so a join cannot choose arbitrarily.
    Rows without a customer ID are also reported in ``issues``.
    """
    customers = _standardize(raw_customers, CUSTOMER_FIELDS, "Customer.xlsx")
    missing_id = (
        customers.filter(F.col("customer_id").isNull())
        .select(F.col("customer_id"), F.lit("missing_customer_id").alias("reason"))
    )
    keyed = customers.filter(F.col("customer_id").isNotNull())
    relevant = keyed.select("customer_id", "customer_name", "country").dropDuplicates()
    conflicting = (
        relevant.groupBy("customer_id")
        .agg(F.countDistinct(F.struct("customer_name", "country")).alias("_value_count"))
        .filter(F.col("_value_count") > 1)
        .select("customer_id")
        .withColumn("reason", F.lit("conflicting_customer_name_or_country"))
    )
    dimension = (
        relevant.join(conflicting.select("customer_id"), "customer_id", "left_anti")
        .dropDuplicates(["customer_id"])
    )
    issues = missing_id.unionByName(conflicting)
    return dimension, issues


def clean_products(raw_products: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """Return a unique product category dimension and rejected product keys.

    Only product ID, category, and subcategory are used downstream. The input
    file repeats some IDs with conflicting product names/prices; those fields
    are intentionally not selected. Conflicting category mappings are excluded
    rather than chosen nondeterministically.
    """
    products = _standardize(raw_products, PRODUCT_FIELDS, "Products.csv")
    missing_id = (
        products.filter(F.col("product_id").isNull())
        .select(F.col("product_id"), F.lit("missing_product_id").alias("reason"))
    )
    keyed = products.filter(F.col("product_id").isNotNull())
    relevant = keyed.select("product_id", "category", "sub_category").dropDuplicates()
    conflicting = (
        relevant.groupBy("product_id")
        .agg(F.countDistinct(F.struct("category", "sub_category")).alias("_value_count"))
        .filter(F.col("_value_count") > 1)
        .select("product_id")
        .withColumn("reason", F.lit("conflicting_category_or_sub_category"))
    )
    dimension = (
        relevant.join(conflicting.select("product_id"), "product_id", "left_anti")
        .dropDuplicates(["product_id"])
    )
    issues = missing_id.unionByName(conflicting)
    return dimension, issues


def prepare_orders(raw_orders: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """Parse order fields, retain valid sales lines, and quarantine bad rows.

    ``Order Date`` and ``Ship Date`` use the source's day/month/year format.
    An order is rejected for a missing/invalid Row ID, duplicate Row ID,
    missing Order ID/date/customer/product key, or unparseable Profit. Optional
    amount fields remain null when malformed so a provided Profit is not lost.
    """
    orders = _standardize(raw_orders, ORDER_FIELDS, "Orders.json")
    parsed = (
        orders.withColumn("row_id", F.expr("try_cast(row_id_raw AS BIGINT)"))
        .withColumn(
            "order_date",
            F.to_date(F.try_to_timestamp(F.col("order_date_raw"), F.lit("d/M/yyyy"))),
        )
        .withColumn(
            "ship_date",
            F.to_date(F.try_to_timestamp(F.col("ship_date_raw"), F.lit("d/M/yyyy"))),
        )
        .withColumn("quantity", F.expr("try_cast(quantity_raw AS BIGINT)"))
        .withColumn("price", F.expr("try_cast(price_raw AS DECIMAL(18, 6))"))
        .withColumn("discount", F.expr("try_cast(discount_raw AS DECIMAL(8, 6))"))
        .withColumn("profit", F.expr("try_cast(profit_raw AS DECIMAL(18, 6))"))
        .withColumn("_row_id_count", F.count(F.lit(1)).over(Window.partitionBy("row_id")))
    )

    reason = (
        F.when(F.col("row_id").isNull(), F.lit("missing_or_invalid_row_id"))
        .when(F.col("_row_id_count") > 1, F.lit("duplicate_row_id"))
        .when(F.col("order_id").isNull(), F.lit("missing_order_id"))
        .when(F.col("order_date").isNull(), F.lit("missing_or_invalid_order_date"))
        .when(F.col("customer_id").isNull(), F.lit("missing_customer_id"))
        .when(F.col("product_id").isNull(), F.lit("missing_product_id"))
        .when(F.col("profit").isNull(), F.lit("missing_or_invalid_profit"))
    )
    tagged = parsed.withColumn("_reject_reason", reason)
    accepted_columns = [
        "row_id", "order_id", "order_date", "ship_date", "ship_mode",
        "customer_id", "product_id", "quantity", "price", "discount", "profit",
    ]
    accepted = tagged.filter(F.col("_reject_reason").isNull()).select(*accepted_columns)
    rejected = (
        tagged.filter(F.col("_reject_reason").isNotNull())
        .drop("_row_id_count")
        .withColumnRenamed("_reject_reason", "reject_reason")
    )
    return accepted, rejected


def build_enriched_orders(
    orders: DataFrame, customers: DataFrame, products: DataFrame
) -> DataFrame:
    """Join sales to dimensions without dropping unmatched sales lines."""
    o = orders.alias("o")
    c = customers.alias("c")
    p = products.alias("p")
    joined = (
        o.join(c, F.col("o.customer_id") == F.col("c.customer_id"), "left")
        .join(p, F.col("o.product_id") == F.col("p.product_id"), "left")
    )
    return joined.select(
        F.col("o.row_id").alias("row_id"),
        F.col("o.order_id").alias("order_id"),
        F.col("o.order_date").alias("order_date"),
        F.year(F.col("o.order_date")).alias("order_year"),
        F.col("o.ship_date").alias("ship_date"),
        F.col("o.ship_mode").alias("ship_mode"),
        F.col("o.customer_id").alias("customer_id"),
        F.coalesce(F.col("c.customer_name"), F.lit("Unknown Customer")).alias("customer_name"),
        F.coalesce(F.col("c.country"), F.lit("Unknown")).alias("country"),
        F.col("o.product_id").alias("product_id"),
        F.coalesce(F.col("p.category"), F.lit("Unmapped")).alias("category"),
        F.coalesce(F.col("p.sub_category"), F.lit("Unmapped")).alias("sub_category"),
        F.col("o.quantity").alias("quantity"),
        F.col("o.price").alias("price"),
        F.col("o.discount").alias("discount"),
        F.round(F.col("o.profit"), 2).cast("DECIMAL(18, 2)").alias("profit"),
    )


def build_customer_product_enriched(enriched_orders: DataFrame) -> DataFrame:
    """Return one customer/product mapping per pair observed in sales history."""
    return (
        enriched_orders.select(
            "customer_id", "customer_name", "country", "product_id", "category", "sub_category"
        )
        .dropDuplicates(["customer_id", "product_id"])
    )


def aggregate_profit(enriched_orders: DataFrame) -> DataFrame:
    """Aggregate rounded line profit by year, product hierarchy, and customer."""
    return (
        enriched_orders.groupBy(
            "order_year", "category", "sub_category", "customer_id", "customer_name"
        )
        .agg(F.sum("profit").cast("DECIMAL(38, 2)").alias("total_profit"))
    )


def validate_identifier(value: str, label: str) -> str:
    """Validate a Unity Catalog identifier before interpolating it into SQL."""
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value or ""):
        raise ValueError(f"Invalid {label} identifier {value!r}; use letters, digits, and underscores.")
    return value


def qualified_table_name(catalog: str, schema: str, table: str) -> str:
    """Build a quoted three-part Unity Catalog table name."""
    parts = [
        validate_identifier(catalog, "catalog"),
        validate_identifier(schema, "schema"),
        validate_identifier(table, "table"),
    ]
    return ".".join(f"`{part}`" for part in parts)
