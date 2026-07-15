"""Generate mock ERP landing-zone extracts for the medallion demo.

Produces realistic-looking raw extracts from three ERP systems:
  - SAP ECC:      sales order headers (VBAK), items (VBAP), materials (MARA) as pipe-delimited CSV
  - Oracle EBS:   AP invoices (AP_INVOICES_ALL) as comma-delimited CSV
  - NetSuite:     customers as JSON lines (SuiteAnalytics-style export)

Data is intentionally messy (mixed date formats, duplicates, nulls, inconsistent
codes) so silver-layer cleansing has real work to do.
"""

import csv
import json
import random
from datetime import datetime, timedelta
from pathlib import Path

random.seed(42)

ROOT = Path(__file__).resolve().parents[1] / "data" / "landing"

MATERIALS = [
    ("MAT-1001", "Industrial Pump A200", "PUMPS", 1450.00),
    ("MAT-1002", "Industrial Pump A300", "PUMPS", 1890.00),
    ("MAT-2001", "Control Valve CV-8", "VALVES", 320.50),
    ("MAT-2002", "Control Valve CV-12", "VALVES", 410.75),
    ("MAT-3001", "Pipe Fitting 2in", "FITTINGS", 12.40),
    ("MAT-3002", "Pipe Fitting 4in", "FITTINGS", 21.10),
    ("MAT-4001", "Pressure Sensor PS-50", "SENSORS", 155.00),
    ("MAT-4002", "Flow Meter FM-10", "SENSORS", 610.00),
]

CUSTOMERS = [
    ("CUST-100", "Acme Industrial Corp", "US", "NY"),
    ("CUST-101", "Borealis Manufacturing", "CA", "ON"),
    ("CUST-102", "Cascade Water Systems", "US", "WA"),
    ("CUST-103", "Delta Process Solutions", "US", "TX"),
    ("CUST-104", "Evergreen Utilities", "US", "OR"),
    ("CUST-105", "Fjord Marine Group", "NO", ""),
    ("CUST-106", "Gulf Coast Refining", "US", "LA"),
    ("CUST-107", "Highland Mining Ltd", "GB", ""),
]

VENDORS = [
    ("VEND-9001", "Precision Castings Inc"),
    ("VEND-9002", "Nordic Steel Supply"),
    ("VEND-9003", "Apex Logistics"),
    ("VEND-9004", "Quality Instruments Co"),
]

BASE = datetime(2026, 6, 1)


def rand_date(fmt: str, max_days: int = 40) -> str:
    return (BASE + timedelta(days=random.randint(0, max_days))).strftime(fmt)


def gen_sap() -> None:
    out = ROOT / "sap"
    out.mkdir(parents=True, exist_ok=True)

    headers = []
    items = []
    for i in range(1, 121):
        vbeln = f"{4900000000 + i}"
        kunnr = random.choice(CUSTOMERS)[0]
        erdat = rand_date("%Y%m%d")  # SAP-style yyyymmdd
        vkorg = random.choice(["1000", "2000", "1000", "3000"])
        waerk = random.choice(["USD", "USD", "USD", "CAD", "EUR"])
        headers.append([vbeln, erdat, kunnr, vkorg, waerk, random.choice(["OR", "OR", "RE"])])
        for posnr in range(1, random.randint(2, 5)):
            mat = random.choice(MATERIALS)
            qty = random.randint(1, 50)
            items.append([vbeln, f"{posnr:06d}", mat[0], qty,
                          round(mat[3] * qty * random.uniform(0.9, 1.1), 2), waerk])

    # inject duplicate headers (extract re-run artifact)
    headers.extend(random.sample(headers, 4))
    # inject a header with a missing customer
    headers.append(["4900009999", rand_date("%Y%m%d"), "", "1000", "USD", "OR"])

    with open(out / "VBAK_20260715.csv", "w", newline="") as f:
        w = csv.writer(f, delimiter="|")
        w.writerow(["VBELN", "ERDAT", "KUNNR", "VKORG", "WAERK", "AUART"])
        w.writerows(headers)

    with open(out / "VBAP_20260715.csv", "w", newline="") as f:
        w = csv.writer(f, delimiter="|")
        w.writerow(["VBELN", "POSNR", "MATNR", "KWMENG", "NETWR", "WAERK"])
        w.writerows(items)

    with open(out / "MARA_20260715.csv", "w", newline="") as f:
        w = csv.writer(f, delimiter="|")
        w.writerow(["MATNR", "MAKTX", "MATKL", "STPRS"])
        for m in MATERIALS:
            w.writerow(m)


def gen_oracle_ebs() -> None:
    out = ROOT / "oracle_ebs"
    out.mkdir(parents=True, exist_ok=True)

    rows = []
    for i in range(1, 81):
        vend = random.choice(VENDORS)
        amt = round(random.uniform(500, 95000), 2)
        # Oracle-style DD-MON-YY dates, occasionally null due dates
        inv_date = (BASE + timedelta(days=random.randint(0, 40))).strftime("%d-%b-%y").upper()
        due = "" if random.random() < 0.05 else (BASE + timedelta(days=random.randint(41, 90))).strftime("%d-%b-%y").upper()
        status = random.choice(["VALIDATED", "VALIDATED", "NEEDS REVALIDATION", "CANCELLED"])
        rows.append([300000 + i, f"INV-{2026000 + i}", vend[0], vend[1], inv_date, due,
                     amt, random.choice(["USD", "USD", "CAD"]), status])

    with open(out / "AP_INVOICES_20260715.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["INVOICE_ID", "INVOICE_NUM", "VENDOR_ID", "VENDOR_NAME",
                    "INVOICE_DATE", "DUE_DATE", "INVOICE_AMOUNT", "CURRENCY_CODE", "STATUS"])
        w.writerows(rows)


def gen_netsuite() -> None:
    out = ROOT / "netsuite"
    out.mkdir(parents=True, exist_ok=True)

    with open(out / "customers_20260715.jsonl", "w") as f:
        for cid, name, country, state in CUSTOMERS:
            rec = {
                "internalId": cid.replace("CUST-", ""),
                "entityId": cid,
                "companyName": name,
                "billingAddress": {"country": country, "state": state or None},
                "creditLimit": random.choice([50000, 100000, 250000, None]),
                "isInactive": random.random() < 0.1,
                "lastModifiedDate": rand_date("%Y-%m-%dT%H:%M:%SZ"),
            }
            f.write(json.dumps(rec) + "\n")


if __name__ == "__main__":
    gen_sap()
    gen_oracle_ebs()
    gen_netsuite()
    print(f"Extracts written under {ROOT}")
