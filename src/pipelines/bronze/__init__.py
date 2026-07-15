"""Bronze layer: raw, as-is ingestion of ERP landing files into Delta tables.

Each landing file lands in a bronze table with ingestion metadata columns:
_source_system, _source_file, _ingested_at.
"""

from src.pipelines.bronze.ingest import (
    SOURCES,
    ingest_source,
    run_bronze,
    with_ingestion_metadata,
)

__all__ = ["SOURCES", "ingest_source", "run_bronze", "with_ingestion_metadata"]
