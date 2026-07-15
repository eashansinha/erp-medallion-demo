import datetime
import functools
import operator
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    TimestampType,
)

from src.pipelines.bronze import SOURCES, run_bronze
from src.pipelines.gold import run_gold
from src.pipelines.silver import run_silver

LANDING = Path(__file__).resolve().parents[1] / "data" / "landing"


@pytest.fixture(scope="session")
def warehouse(spark, tmp_path_factory):
    root = tmp_path_factory.mktemp("warehouse")
    bronze = run_bronze(spark, LANDING, root / "bronze")
    silver = run_silver(spark, root / "bronze", root / "silver")
    gold = run_gold(spark, root / "silver", root / "gold")
    return {"bronze": bronze, "silver": silver, "gold": gold}


# ---------------------------------------------------------------- bronze


def test_bronze_creates_all_tables(warehouse):
    assert set(warehouse["bronze"]) == set(SOURCES)


def test_bronze_metadata_columns(warehouse):
    for table, df in warehouse["bronze"].items():
        for col in ("_source_system", "_source_file", "_ingested_at"):
            assert col in df.columns, f"{table} missing {col}"
        source_system, _, _ = SOURCES[table]
        systems = [r[0] for r in df.select("_source_system").distinct().collect()]
        assert systems == [source_system]
        files = [r[0] for r in df.select("_source_file").distinct().collect()]
        assert len(files) == 1 and files[0].endswith((".csv", ".jsonl"))
        assert df.filter(F.col("_ingested_at").isNull()).count() == 0


def test_bronze_preserves_raw_row_counts(spark, warehouse):
    raw_vbak = (
        spark.read.option("header", True)
        .option("sep", "|")
        .csv(str(LANDING / "sap" / "VBAK_20260715.csv"))
    )
    assert warehouse["bronze"]["sap_vbak"].count() == raw_vbak.count()
    raw_invoices = spark.read.option("header", True).csv(
        str(LANDING / "oracle_ebs" / "AP_INVOICES_20260715.csv")
    )
    assert (
        warehouse["bronze"]["oracle_ebs_ap_invoices"].count() == raw_invoices.count()
    )


def test_bronze_vbak_contains_rerun_duplicates(warehouse):
    vbak = warehouse["bronze"]["sap_vbak"]
    assert vbak.count() > vbak.select("VBELN").distinct().count()


# ---------------------------------------------------------------- silver


def test_silver_orders_schema(warehouse):
    fields = {f.name: f.dataType for f in warehouse["silver"]["orders"].schema.fields}
    assert fields["order_id"] == StringType()
    assert fields["order_date"] == DateType()
    assert fields["customer_id"] == StringType()
    assert fields["currency"] == StringType()
    assert fields["line_number"] == IntegerType()
    assert fields["quantity"] == DecimalType(15, 3)
    assert fields["net_value"] == DecimalType(15, 2)
    assert fields["material_group"] == StringType()
    assert fields["standard_price"] == DecimalType(15, 2)


def test_silver_orders_dedup_and_join(spark, warehouse):
    orders = warehouse["silver"]["orders"]
    raw_vbap = (
        spark.read.option("header", True)
        .option("sep", "|")
        .csv(str(LANDING / "sap" / "VBAP_20260715.csv"))
    )
    # one row per unique order line; header dedup must not fan out items
    assert (
        orders.count()
        == raw_vbap.select("VBELN", "POSNR").distinct().count()
    )
    assert (
        orders.groupBy("order_id", "line_number").count().filter("count > 1").count()
        == 0
    )
    # every item joined to a material
    assert orders.filter(F.col("material_group").isNull()).count() == 0


def test_silver_orders_dates_and_currency(warehouse):
    orders = warehouse["silver"]["orders"]
    assert orders.filter(F.col("order_date").isNull()).count() == 0
    currencies = {r[0] for r in orders.select("currency").distinct().collect()}
    assert currencies <= {"USD", "CAD", "EUR"}


def test_silver_orders_blank_customer_nullified(warehouse):
    orders = warehouse["silver"]["orders"]
    assert orders.filter(F.col("customer_id") == "").count() == 0


def test_silver_invoices_schema_and_dates(spark, warehouse):
    invoices = warehouse["silver"]["invoices"]
    fields = {f.name: f.dataType for f in invoices.schema.fields}
    assert fields["invoice_id"] == LongType()
    assert fields["invoice_date"] == DateType()
    assert fields["due_date"] == DateType()
    assert fields["invoice_amount"] == DecimalType(15, 2)
    raw = spark.read.option("header", True).csv(
        str(LANDING / "oracle_ebs" / "AP_INVOICES_20260715.csv")
    )
    assert invoices.count() == raw.select("INVOICE_ID").distinct().count()
    # DD-MON-YY parsing: all invoice dates parsed, land in 2026
    assert invoices.filter(F.col("invoice_date").isNull()).count() == 0
    years = {r[0] for r in invoices.select(F.year("invoice_date")).distinct().collect()}
    assert years == {2026}
    # null due dates preserved as null, not parse errors
    raw_null_due = raw.filter(F.col("DUE_DATE").isNull() | (F.col("DUE_DATE") == "")).count()
    assert invoices.filter(F.col("due_date").isNull()).count() == raw_null_due


def test_silver_customers_schema_and_rows(spark, warehouse):
    customers = warehouse["silver"]["customers"]
    fields = {f.name: f.dataType for f in customers.schema.fields}
    assert fields["customer_internal_id"] == LongType()
    assert fields["customer_id"] == StringType()
    assert fields["country"] == StringType()
    assert fields["credit_limit"] == DecimalType(15, 2)
    assert fields["is_inactive"] == BooleanType()
    assert fields["last_modified_at"] == TimestampType()
    raw = spark.read.json(str(LANDING / "netsuite" / "customers_20260715.jsonl"))
    assert customers.count() == raw.select("internalId").distinct().count()
    assert customers.filter(F.col("last_modified_at").isNull()).count() == 0


def test_conform_currency_maps_aliases(spark):
    from src.pipelines.silver import conform_currency

    df = spark.createDataFrame(
        [("US$",), ("USD$",), ("$",), ("CA$",), ("CAN",), ("EUR€",), ("€",),
         (" usd ",), ("",), ("GBP",)],
        ["code"],
    ).select(conform_currency(F.col("code")).alias("conformed"))
    assert [r[0] for r in df.collect()] == [
        "USD", "USD", "USD", "CAD", "CAD", "EUR", "EUR", "USD", None, "GBP"
    ]


# ------------------------------------------------------------------ gold


def test_gold_daily_sales_by_material_group(warehouse):
    daily = warehouse["gold"]["daily_sales_by_material_group"]
    orders = warehouse["silver"]["orders"]
    assert set(daily.columns) == {
        "order_date",
        "material_group",
        "total_net_value",
        "total_quantity",
        "order_count",
        "line_count",
    }
    assert (
        daily.groupBy("order_date", "material_group")
        .count()
        .filter("count > 1")
        .count()
        == 0
    )
    total = daily.agg(F.sum("total_net_value")).collect()[0][0]
    expected = orders.agg(F.sum("net_value")).collect()[0][0]
    assert total == expected


def test_gold_ap_aging_by_vendor(warehouse):
    aging = warehouse["gold"]["ap_aging_by_vendor"]
    invoices = warehouse["silver"]["invoices"]
    buckets = ["current", "1-30", "31-60", "61-90", "90+", "unknown"]
    assert set(aging.columns) == {"vendor_id", "vendor_name", "as_of_date", *buckets}
    assert (
        aging.count()
        == invoices.filter(F.col("status") != "CANCELLED")
        .select("vendor_id")
        .distinct()
        .count()
    )
    # cancelled invoices excluded: bucket totals equal open invoice total
    open_total = (
        invoices.filter(F.col("status") != "CANCELLED")
        .agg(F.sum("invoice_amount"))
        .collect()[0][0]
    )
    bucket_total = aging.select(
        functools.reduce(
            operator.add, [F.coalesce(F.col(b), F.lit(0)) for b in buckets]
        ).alias("t")
    ).agg(F.sum("t")).collect()[0][0]
    assert bucket_total == open_total


def test_gold_customer_revenue_summary(warehouse):
    summary = warehouse["gold"]["customer_revenue_summary"]
    customers = warehouse["silver"]["customers"]
    orders = warehouse["silver"]["orders"]
    assert summary.count() == customers.count()
    assert summary.filter(F.col("total_revenue").isNull()).count() == 0
    joined_revenue = summary.agg(F.sum("total_revenue")).collect()[0][0]
    expected = (
        orders.filter(F.col("customer_id").isNotNull())
        .agg(F.sum("net_value"))
        .collect()[0][0]
    )
    assert joined_revenue == expected
    row = summary.filter(F.col("customer_id") == "CUST-100").collect()[0]
    assert row["company_name"] == "Acme Industrial Corp"
    assert row["order_count"] > 0
    assert row["total_revenue"] > Decimal("0")
    assert isinstance(row["first_order_date"], datetime.date)
