"""Run the full bronze -> silver -> gold medallion pipeline locally.

Usage: python -m src.pipelines.run_all [warehouse_dir]
"""

import sys
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from src.pipelines.bronze import run_bronze
from src.pipelines.gold import run_gold
from src.pipelines.silver import run_silver

REPO_ROOT = Path(__file__).resolve().parents[2]


def main(warehouse_dir: Path) -> None:
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("erp-medallion")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    try:
        landing = REPO_ROOT / "data" / "landing"
        run_bronze(spark, landing, warehouse_dir / "bronze")
        run_silver(spark, warehouse_dir / "bronze", warehouse_dir / "silver")
        gold = run_gold(spark, warehouse_dir / "silver", warehouse_dir / "gold")
        for name, df in gold.items():
            print(f"== {name}")
            df.show(truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    target = Path(sys.argv[1]) if len(sys.argv) > 1 else REPO_ROOT / "warehouse"
    main(target)
