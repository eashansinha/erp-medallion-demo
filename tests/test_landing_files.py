from pathlib import Path

LANDING = Path(__file__).resolve().parents[1] / "data" / "landing"


def test_landing_files_present():
    expected = [
        "sap/VBAK_20260715.csv",
        "sap/VBAP_20260715.csv",
        "sap/MARA_20260715.csv",
        "oracle_ebs/AP_INVOICES_20260715.csv",
        "netsuite/customers_20260715.jsonl",
    ]
    for rel in expected:
        assert (LANDING / rel).is_file(), f"missing landing file: {rel}"


def test_sap_headers_readable(spark):
    df = (
        spark.read.option("header", True)
        .option("sep", "|")
        .csv(str(LANDING / "sap" / "VBAK_20260715.csv"))
    )
    assert df.columns == ["VBELN", "ERDAT", "KUNNR", "VKORG", "WAERK", "AUART"]
    assert df.count() > 100
