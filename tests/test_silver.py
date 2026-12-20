"""Unit tests for the silver rules and merges, on tiny hand-made inputs."""
from datetime import datetime

from pyspark.sql import functions as F

from finance_lakehouse.config import AP_INVOICES, SUPPLIER_TRACKED
from finance_lakehouse.silver import latest_per_key, merge_scd1, merge_scd2, validate

AP_ROW = {
    "ApInvoicesInvoiceId": "1", "ApInvoicesInvoiceNum": "INV-1", "ApInvoicesVendorId": "30001",
    "ApInvoicesOrgId": "101", "ApInvoicesInvoiceTypeLookupCode": "STANDARD", "ApInvoicesInvoiceAmount": "100.00",
    "ApInvoicesAmountPaid": "0.00", "ApInvoicesInvoiceCurrencyCode": "USD", "ApInvoicesInvoiceDate": "2026-11-01",
    "ApInvoicesDueDate": "2026-12-01", "ApInvoicesPaymentStatusFlag": "N", "ApInvoicesCancelledDate": None,
    "ApInvoicesLastUpdateDate": "2026-11-02 10:00:00",
}


def bronze_rows(spark, rows):
    cols = list(AP_INVOICES.columns)
    data = [tuple(r.get(c) for c in cols) for r in rows]
    return (
        spark.createDataFrame(data, ", ".join(f"{c} STRING" for c in cols))
        .withColumn("_rescued_data", F.lit(None).cast("string"))
        .withColumn("_source_file", F.lit("ap_invoices_20261201.csv"))
        .withColumn("_ingested_at", F.current_timestamp())
    )


def test_validate_types_good_rows_and_quarantines_bad_ones(spark):
    rows = [
        AP_ROW,
        dict(AP_ROW, ApInvoicesInvoiceId="2", ApInvoicesInvoiceAmount="N/A"),
        dict(AP_ROW, ApInvoicesInvoiceId="3", ApInvoicesInvoiceCurrencyCode="XXX"),
        dict(AP_ROW, ApInvoicesInvoiceId="4", ApInvoicesInvoiceAmount="-5.00"),
        dict(AP_ROW, ApInvoicesInvoiceId="5", ApInvoicesInvoiceTypeLookupCode="CREDIT", ApInvoicesInvoiceAmount="-5.00"),
    ]
    valid, rejected = validate(bronze_rows(spark, rows), AP_INVOICES)

    assert sorted(r.invoice_id for r in valid.collect()) == [1, 5]
    assert dict(valid.dtypes)["invoice_amount"] == "decimal(18,2)"
    errors = {r.record: r.errors for r in rejected.collect()}
    assert len(errors) == 3
    flat = [e for errs in errors.values() for e in errs]
    assert "invoice_amount: not a valid decimal(18,2)" in flat
    assert "currency_code must be USD, EUR or GBP" in flat
    assert "amount sign must match invoice type" in flat


def test_latest_per_key_keeps_newest_version(spark):
    df = spark.createDataFrame(
        [(1, datetime(2026, 12, 1), "a"), (1, datetime(2026, 12, 2), "b"), (2, datetime(2026, 12, 1), "c")],
        "id INT, ts TIMESTAMP, v STRING",
    )
    out = {r.id: r.v for r in latest_per_key(df, ("id",), ["ts"]).collect()}
    assert out == {1: "b", 2: "c"}


def test_scd1_merge_ignores_an_older_version(spark):
    spark.sql("CREATE SCHEMA IF NOT EXISTS unit")
    spark.sql("CREATE OR REPLACE TABLE unit.scd1 (id INT, status STRING, ts TIMESTAMP) USING DELTA")
    spark.sql("INSERT INTO unit.scd1 VALUES (1, 'paid', TIMESTAMP'2026-12-02 10:00:00')")
    late = spark.createDataFrame([(1, "unpaid", datetime(2026, 12, 2, 6)), (2, "new", datetime(2026, 12, 2, 7))],
                                 "id INT, status STRING, ts TIMESTAMP")
    merge_scd1(spark, late, "unit.scd1", ("id",), "ts")

    rows = {r.id: r.status for r in spark.table("unit.scd1").collect()}
    assert rows == {1: "paid", 2: "new"}


def test_scd2_merge_closes_old_version_and_opens_new(spark):
    spark.sql("CREATE SCHEMA IF NOT EXISTS unit")
    spark.sql("""CREATE OR REPLACE TABLE unit.scd2 (
        vendor_id BIGINT, supplier_number STRING, vendor_name STRING, vendor_type STRING, taxpayer_id STRING,
        enabled_flag STRING, last_update_date TIMESTAMP, row_hash STRING,
        valid_from TIMESTAMP, valid_to TIMESTAMP, is_current BOOLEAN) USING DELTA""")
    cols = "vendor_id BIGINT, supplier_number STRING, vendor_name STRING, vendor_type STRING, " \
           "taxpayer_id STRING, enabled_flag STRING, last_update_date TIMESTAMP"
    v1 = spark.createDataFrame([(1, "SUP-1", "Ember Software", "SUPPLIER", "TIN-1", "Y", datetime(2026, 11, 1))], cols)
    merge_scd2(spark, v1, "unit.scd2", "vendor_id", "last_update_date", SUPPLIER_TRACKED)
    v2 = spark.createDataFrame([(1, "SUP-1", "Ember Software Ltd", "SUPPLIER", "TIN-1", "Y", datetime(2026, 12, 3))],
                               cols)
    merge_scd2(spark, v2, "unit.scd2", "vendor_id", "last_update_date", SUPPLIER_TRACKED)
    stale = spark.createDataFrame([(1, "SUP-1", "Old name", "SUPPLIER", "TIN-1", "Y", datetime(2026, 10, 1))], cols)
    merge_scd2(spark, stale, "unit.scd2", "vendor_id", "last_update_date", SUPPLIER_TRACKED)
    merge_scd2(spark, v2, "unit.scd2", "vendor_id", "last_update_date", SUPPLIER_TRACKED)  # re-run: no change

    rows = spark.table("unit.scd2").orderBy("valid_from").collect()
    assert [(r.vendor_name, r.is_current) for r in rows] == [("Ember Software", False), ("Ember Software Ltd", True)]
    assert rows[0].valid_to == rows[1].valid_from == datetime(2026, 12, 3)
