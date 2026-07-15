# ERP Medallion Demo

Seed repository for demonstrating **new development on Databricks**: PySpark pipelines that ingest raw extracts from multiple ERP systems and build bronze / silver / gold Delta tables following the medallion architecture.

```
  ERP Sources              Landing Zone            Medallion Lakehouse
┌──────────────┐        ┌───────────────┐   ┌────────┐  ┌────────┐  ┌────────┐
│ SAP ECC      │──────▶ │ data/landing/ │   │ BRONZE │  │ SILVER │  │  GOLD  │
│ (VBAK/VBAP/  │        │   sap/        │──▶│  raw,  │─▶│ clean, │─▶│ business│──▶ BI / ML
│  MARA)       │        │   oracle_ebs/ │   │ as-is  │  │conformed│ │ aggregates│
│ Oracle EBS   │──────▶ │   netsuite/   │   └────────┘  └────────┘  └────────┘
│ (AP invoices)│        └───────────────┘
│ NetSuite     │
│ (customers)  │
└──────────────┘
```

## What's in this repo (the "before" state)

| Path | Contents |
|---|---|
| `data/landing/sap/` | SAP-style pipe-delimited extracts: `VBAK` (sales order headers), `VBAP` (order items), `MARA` (materials) |
| `data/landing/oracle_ebs/` | Oracle EBS `AP_INVOICES` extract (comma CSV, `DD-MON-YY` dates) |
| `data/landing/netsuite/` | NetSuite customer export (JSON lines) |
| `src/pipelines/` | Empty bronze/silver/gold pipeline skeleton to be implemented |
| `tests/` | Pytest scaffolding with a local `SparkSession` fixture |
| `scripts/generate_erp_extracts.py` | Regenerates the mock extracts |

The extracts are intentionally messy: duplicate rows from extract re-runs, missing keys, mixed date formats (`YYYYMMDD`, `DD-MON-YY`, ISO-8601), inconsistent currency codes, and nulls — so the silver layer has real cleansing work to do.

## The demo task

Kick off a Devin session against this repo with a prompt like:

> Implement the medallion pipelines in `src/pipelines/`:
> - **Bronze**: ingest each landing file as-is into Delta tables with ingestion metadata (source system, file name, load timestamp).
> - **Silver**: deduplicate, standardize dates to `DATE`, cast types, conform currency codes, resolve SAP order headers+items into a clean `orders` table, clean `invoices` and `customers` tables.
> - **Gold**: build business aggregates — daily sales by material group, AP aging buckets by vendor, customer revenue summary joining SAP orders to NetSuite customers.
> Write pytest tests running on local Spark that validate row counts, dedup, and schema, and open a PR.

## Local development

```bash
pip install -r requirements.txt
pytest
```

PySpark + `delta-spark` run locally, so the whole pipeline is testable without a Databricks workspace. On Databricks, the same code deploys via a [Databricks Asset Bundle](https://docs.databricks.com/en/dev-tools/bundles/index.html) (`databricks.yml` to be added) with Auto Loader pointed at a cloud landing path instead of `data/landing/`.
