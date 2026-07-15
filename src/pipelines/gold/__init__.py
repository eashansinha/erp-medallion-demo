"""Gold layer: business-level aggregates for BI/ML consumers.

Targets: daily_sales_by_material_group, ap_aging_by_vendor,
customer_revenue_summary.
"""

from src.pipelines.gold.aggregates import (
    build_ap_aging_by_vendor,
    build_customer_revenue_summary,
    build_daily_sales_by_material_group,
    run_gold,
)

__all__ = [
    "build_ap_aging_by_vendor",
    "build_customer_revenue_summary",
    "build_daily_sales_by_material_group",
    "run_gold",
]
