"""Silver transforms: deduplicated, conformed, typed entities from bronze.

Tables: orders (VBAK+VBAP joined with MARA), invoices (Oracle EBS AP),
customers (NetSuite).
"""

from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

META_COLS = ["_source_system", "_source_file", "_ingested_at"]


def parse_sap_date(col: Column) -> Column:
    """YYYYMMDD -> DATE."""
    return F.to_date(col, "yyyyMMdd")


def parse_oracle_date(col: Column) -> Column:
    """DD-MON-YY (uppercase month, e.g. 01-JUN-26) -> DATE."""
    normalized = F.concat(
        F.substring(col, 1, 3),
        F.initcap(F.substring(col, 4, 3)),
        F.substring(col, 7, 3),
    )
    return F.to_date(normalized, "dd-MMM-yy")


def parse_iso_timestamp(col: Column) -> Column:
    """ISO-8601 (e.g. 2026-06-22T00:00:00Z) -> TIMESTAMP."""
    return F.to_timestamp(col, "yyyy-MM-dd'T'HH:mm:ss'Z'")


def conform_currency(col: Column) -> Column:
    cleaned = F.upper(F.trim(col))
    return (
        F.when(cleaned.isin("US$", "USD$", "$"), F.lit("USD"))
        .when(cleaned.isin("CA$", "CAN"), F.lit("CAD"))
        .when(cleaned.isin("EUR€", "€"), F.lit("EUR"))
        .when(cleaned == "", F.lit(None))
        .otherwise(cleaned)
    )


def _nullify_blank(col: Column) -> Column:
    return F.when(F.trim(col) == "", F.lit(None)).otherwise(F.trim(col))


def _dedup_latest(df: DataFrame, keys: list[str]) -> DataFrame:
    """Keep the most recently ingested row per key (deterministic dedup)."""
    window = Window.partitionBy(*keys).orderBy(F.col("_ingested_at").desc())
    return (
        df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def build_orders(vbak: DataFrame, vbap: DataFrame, mara: DataFrame) -> DataFrame:
    headers = (
        _dedup_latest(vbak, ["VBELN"])
        .drop(*META_COLS)
        .filter(F.col("VBELN").isNotNull())
        .select(
            F.col("VBELN").alias("order_id"),
            parse_sap_date(F.col("ERDAT")).alias("order_date"),
            _nullify_blank(F.col("KUNNR")).alias("customer_id"),
            F.col("VKORG").alias("sales_org"),
            conform_currency(F.col("WAERK")).alias("currency"),
            F.col("AUART").alias("order_type"),
        )
    )
    items = (
        _dedup_latest(vbap, ["VBELN", "POSNR"])
        .drop(*META_COLS)
        .filter(F.col("VBELN").isNotNull() & F.col("POSNR").isNotNull())
        .select(
            F.col("VBELN").alias("order_id"),
            F.col("POSNR").cast("int").alias("line_number"),
            F.col("MATNR").alias("material_id"),
            F.col("KWMENG").cast("decimal(15,3)").alias("quantity"),
            F.col("NETWR").cast("decimal(15,2)").alias("net_value"),
        )
    )
    materials = (
        _dedup_latest(mara, ["MATNR"])
        .drop(*META_COLS)
        .select(
            F.col("MATNR").alias("material_id"),
            F.col("MAKTX").alias("material_description"),
            F.col("MATKL").alias("material_group"),
            F.col("STPRS").cast("decimal(15,2)").alias("standard_price"),
        )
    )
    return headers.join(items, "order_id", "inner").join(
        materials, "material_id", "left"
    )


def build_invoices(ap_invoices: DataFrame) -> DataFrame:
    return (
        _dedup_latest(ap_invoices, ["INVOICE_ID"])
        .drop(*META_COLS)
        .filter(F.col("INVOICE_ID").isNotNull())
        .select(
            F.col("INVOICE_ID").cast("long").alias("invoice_id"),
            F.col("INVOICE_NUM").alias("invoice_number"),
            F.col("VENDOR_ID").alias("vendor_id"),
            F.col("VENDOR_NAME").alias("vendor_name"),
            parse_oracle_date(F.col("INVOICE_DATE")).alias("invoice_date"),
            parse_oracle_date(F.col("DUE_DATE")).alias("due_date"),
            F.col("INVOICE_AMOUNT").cast("decimal(15,2)").alias("invoice_amount"),
            conform_currency(F.col("CURRENCY_CODE")).alias("currency"),
            F.col("STATUS").alias("status"),
        )
    )


def build_customers(customers: DataFrame) -> DataFrame:
    return (
        _dedup_latest(customers, ["internalId"])
        .drop(*META_COLS)
        .filter(F.col("internalId").isNotNull())
        .select(
            F.col("internalId").cast("long").alias("customer_internal_id"),
            F.col("entityId").alias("customer_id"),
            F.col("companyName").alias("company_name"),
            F.col("billingAddress.country").alias("country"),
            F.col("billingAddress.state").alias("state"),
            F.col("creditLimit").cast("decimal(15,2)").alias("credit_limit"),
            F.col("isInactive").cast("boolean").alias("is_inactive"),
            parse_iso_timestamp(F.col("lastModifiedDate")).alias("last_modified_at"),
        )
    )


def run_silver(
    spark: SparkSession, bronze_dir: Path, silver_dir: Path
) -> dict[str, DataFrame]:
    read = lambda t: spark.read.format("delta").load(str(bronze_dir / t))  # noqa: E731
    outputs = {
        "orders": build_orders(
            read("sap_vbak"), read("sap_vbap"), read("sap_mara")
        ),
        "invoices": build_invoices(read("oracle_ebs_ap_invoices")),
        "customers": build_customers(read("netsuite_customers")),
    }
    result = {}
    for name, df in outputs.items():
        df.write.format("delta").mode("overwrite").save(str(silver_dir / name))
        result[name] = spark.read.format("delta").load(str(silver_dir / name))
    return result
