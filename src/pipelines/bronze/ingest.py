"""Bronze ingestion: land each raw extract as-is into a Delta table.

Every bronze table carries three metadata columns:
  _source_system  logical source (sap / oracle_ebs / netsuite)
  _source_file    landing file name the rows came from
  _ingested_at    load timestamp
"""

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

SOURCES = {
    "sap_vbak": ("sap", "VBAK_*.csv", "pipe_csv"),
    "sap_vbap": ("sap", "VBAP_*.csv", "pipe_csv"),
    "sap_mara": ("sap", "MARA_*.csv", "pipe_csv"),
    "oracle_ebs_ap_invoices": ("oracle_ebs", "AP_INVOICES_*.csv", "csv"),
    "netsuite_customers": ("netsuite", "customers_*.jsonl", "jsonl"),
}


def _read_raw(spark: SparkSession, path: Path, fmt: str) -> DataFrame:
    if fmt == "pipe_csv":
        return spark.read.option("header", True).option("sep", "|").csv(str(path))
    if fmt == "csv":
        return spark.read.option("header", True).csv(str(path))
    if fmt == "jsonl":
        return spark.read.json(str(path))
    raise ValueError(f"unknown format: {fmt}")


def with_ingestion_metadata(df: DataFrame, source_system: str) -> DataFrame:
    return (
        df.withColumn("_source_system", F.lit(source_system))
        .withColumn(
            "_source_file",
            F.element_at(F.split(F.input_file_name(), "/"), -1),
        )
        .withColumn("_ingested_at", F.current_timestamp())
    )


def ingest_source(
    spark: SparkSession,
    landing_dir: Path,
    bronze_dir: Path,
    table: str,
) -> DataFrame:
    source_system, pattern, fmt = SOURCES[table]
    raw = _read_raw(spark, landing_dir / source_system / pattern, fmt)
    df = with_ingestion_metadata(raw, source_system)
    df.write.format("delta").mode("overwrite").save(str(bronze_dir / table))
    return spark.read.format("delta").load(str(bronze_dir / table))


def run_bronze(
    spark: SparkSession, landing_dir: Path, bronze_dir: Path
) -> dict[str, DataFrame]:
    return {
        table: ingest_source(spark, landing_dir, bronze_dir, table)
        for table in SOURCES
    }
