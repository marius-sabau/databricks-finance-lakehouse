"""End to end: land the three sample extracts one day at a time and check what each layer holds."""
import pytest
import run_local
from pyspark.sql import functions as F

from finance_lakehouse.config import SOURCES


@pytest.fixture(scope="module")
def loaded(spark, lh):
    run_local.setup(spark, lh)
    results = None
    for day in run_local.extract_dates():
        run_local.land(lh, day)
        as_of, results = run_local.run_pipeline(spark, lh)
    return as_of, {r.check_name: r for r in results}


def test_bronze_keeps_every_landed_row(spark, lh, loaded):
    landed = sum(1 for f in (run_local.ROOT / "data" / "landing").glob("*/*.csv") for _ in f.open()) - 8  # headers
    bronze = sum(spark.table(lh.table("bronze", s.bronze_table)).count() for s in SOURCES)
    assert bronze == landed


def test_silver_has_one_row_per_key_and_resent_rows_are_deduplicated(spark, lh, loaded):
    inv = spark.table(lh.table("silver", "ap_invoices"))
    assert inv.count() == inv.select("invoice_id").distinct().count() == 166


def test_late_arriving_update_does_not_undo_a_payment(spark, lh, loaded):
    # the day-3 extract re-sends one day-2 payment as unpaid, with an older timestamp
    bronze = spark.table(lh.table("bronze", "ap_invoices_raw"))
    stale = bronze.filter("_source_file LIKE '%20261203%' AND ApInvoicesLastUpdateDate = '2026-12-02 06:00:00'")
    invoice_id = int(stale.first()["ApInvoicesInvoiceId"])
    row = spark.table(lh.table("silver", "ap_invoices")).filter(F.col("invoice_id") == invoice_id).first()
    assert row.payment_status_flag in ("P", "Y")


def test_supplier_history_is_kept(spark, lh, loaded):
    sup = spark.table(lh.table("silver", "suppliers"))
    ember = sup.filter("vendor_id = 30005").orderBy("valid_from").collect()
    assert [(r.vendor_name, r.is_current) for r in ember] == [("Ember Software", False), ("Ember Software Ltd", True)]
    assert sup.filter("vendor_id = 30002").count() == 1  # the older late record was ignored
    assert sup.filter("is_current").count() == 13


def test_bad_rows_are_quarantined_with_reasons(spark, lh, loaded):
    q = spark.table(lh.table("silver", "quarantine"))
    assert q.count() == 5
    reasons = {e for r in q.collect() for e in r.errors}
    assert "vendor_id is required" in reasons
    assert "a line has either a debit or a credit" in reasons


def test_unbalanced_journal_is_fixed_and_posted_by_day_three(spark, lh, loaded):
    lines = spark.table(lh.table("silver", "gl_journal_lines")).filter("je_header_id = 700081")
    totals = lines.agg(F.sum("accounted_dr").alias("dr"), F.sum("accounted_cr").alias("cr")).first()
    assert totals.dr == totals.cr
    assert {r.status for r in lines.collect()} == {"P"}


def test_quality_checks(loaded):
    _, checks = loaded
    assert all(c.status != "fail" for c in checks.values())
    assert checks["invoices_with_unknown_supplier"].failed_count == 1
    assert checks["ap_aging_reconciles_to_silver"].status == "pass"
    assert checks["trial_balance_nets_to_zero"].status == "pass"
