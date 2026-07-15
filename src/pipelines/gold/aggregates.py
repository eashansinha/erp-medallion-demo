"""Gold aggregates: business-level tables built from silver.

Tables: daily_sales_by_material_group, ap_aging_by_vendor,
customer_revenue_summary.
"""

import datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def build_daily_sales_by_material_group(orders: DataFrame) -> DataFrame:
    return (
        orders.filter(
            F.col("order_date").isNotNull() & F.col("material_group").isNotNull()
        )
        .groupBy("order_date", "material_group")
        .agg(
            F.sum("net_value").alias("total_net_value"),
            F.sum("quantity").alias("total_quantity"),
            F.countDistinct("order_id").alias("order_count"),
            F.count("*").alias("line_count"),
        )
        .orderBy("order_date", "material_group")
    )


def build_ap_aging_by_vendor(
    invoices: DataFrame, as_of: datetime.date | None = None
) -> DataFrame:
    open_invoices = invoices.filter(F.col("status") != "CANCELLED")
    if as_of is None:
        as_of = open_invoices.agg(F.max("invoice_date")).collect()[0][0]
    days_past_due = F.datediff(F.lit(as_of), F.col("due_date"))
    bucket = (
        F.when(F.col("due_date").isNull(), "unknown")
        .when(days_past_due <= 0, "current")
        .when(days_past_due <= 30, "1-30")
        .when(days_past_due <= 60, "31-60")
        .when(days_past_due <= 90, "61-90")
        .otherwise("90+")
    )
    bucketed = open_invoices.withColumn("aging_bucket", bucket)
    return (
        bucketed.groupBy("vendor_id", "vendor_name")
        .pivot("aging_bucket", ["current", "1-30", "31-60", "61-90", "90+", "unknown"])
        .agg(F.sum("invoice_amount"))
        .na.fill(0)
        .withColumn("as_of_date", F.lit(as_of))
        .orderBy("vendor_id")
    )


def build_customer_revenue_summary(
    orders: DataFrame, customers: DataFrame
) -> DataFrame:
    revenue = (
        orders.filter(F.col("customer_id").isNotNull())
        .groupBy("customer_id")
        .agg(
            F.sum("net_value").alias("total_revenue"),
            F.countDistinct("order_id").alias("order_count"),
            F.min("order_date").alias("first_order_date"),
            F.max("order_date").alias("last_order_date"),
        )
    )
    return (
        customers.join(revenue, "customer_id", "left")
        .select(
            "customer_id",
            "company_name",
            "country",
            "is_inactive",
            F.coalesce(F.col("total_revenue"), F.lit(0)).alias("total_revenue"),
            F.coalesce(F.col("order_count"), F.lit(0)).alias("order_count"),
            "first_order_date",
            "last_order_date",
        )
        .orderBy("customer_id")
    )


def run_gold(
    spark: SparkSession, silver_dir: Path, gold_dir: Path
) -> dict[str, DataFrame]:
    read = lambda t: spark.read.format("delta").load(str(silver_dir / t))  # noqa: E731
    orders = read("orders")
    outputs = {
        "daily_sales_by_material_group": build_daily_sales_by_material_group(orders),
        "ap_aging_by_vendor": build_ap_aging_by_vendor(read("invoices")),
        "customer_revenue_summary": build_customer_revenue_summary(
            orders, read("customers")
        ),
    }
    result = {}
    for name, df in outputs.items():
        df.write.format("delta").mode("overwrite").save(str(gold_dir / name))
        result[name] = spark.read.format("delta").load(str(gold_dir / name))
    return result
