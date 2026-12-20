"""Data quality checks that run after gold is built.

Row-level rules (a missing supplier, a bad amount) are enforced in silver and the
rows quarantined. These checks are the set-level ones a row cannot see on its own:
unique keys, journals that balance, a trial balance that nets to zero, and gold
reconciling back to silver. Errors fail the job, so bad numbers never reach a report
quietly; warnings are recorded in ops.dq_results for someone to look at.
"""
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .config import Lakehouse
from .gold import open_invoices


@dataclass
class CheckResult:
    check_name: str
    severity: str  # "error" or "warn"
    failed_count: int
    detail: str = ""

    @property
    def status(self) -> str:
        if self.failed_count == 0:
            return "pass"
        return "fail" if self.severity == "error" else "warn"


def _sample(df: DataFrame, col: str, n: int = 5) -> str:
    values = [str(r[0]) for r in df.select(col).limit(n).collect()]
    return ", ".join(values)


def run_checks(spark: SparkSession, lh: Lakehouse) -> list[CheckResult]:
    t = lh.table
    inv = spark.table(t("silver", "ap_invoices"))
    gl = spark.table(t("silver", "gl_journal_lines"))
    sup = spark.table(t("silver", "suppliers"))
    results = []

    dup_inv = inv.groupBy("invoice_id").count().filter("count > 1")
    results.append(CheckResult("ap_invoices_unique_key", "error", dup_inv.count(), _sample(dup_inv, "invoice_id")))

    dup_gl = gl.groupBy("je_header_id", "je_line_num").count().filter("count > 1")
    results.append(CheckResult("gl_lines_unique_key", "error", dup_gl.count(), _sample(dup_gl, "je_header_id")))

    multi_current = sup.filter("is_current").groupBy("vendor_id").count().filter("count > 1")
    results.append(CheckResult("suppliers_one_current_version", "error", multi_current.count(),
                               _sample(multi_current, "vendor_id")))

    journals = gl.groupBy("je_header_id", "status").agg(
        F.sum(F.coalesce("accounted_dr", F.lit(0))).alias("dr"),
        F.sum(F.coalesce("accounted_cr", F.lit(0))).alias("cr"),
    )
    posted_off = journals.filter("status = 'P' AND dr <> cr")
    results.append(CheckResult("posted_journals_balance", "error", posted_off.count(),
                               _sample(posted_off, "je_header_id")))
    unposted_off = journals.filter("status = 'U' AND dr <> cr")
    results.append(CheckResult("unposted_journals_out_of_balance", "warn", unposted_off.count(),
                               _sample(unposted_off, "je_header_id")))

    tb_off = (
        spark.table(t("gold", "gl_trial_balance"))
        .groupBy("ledger_id", "period_name").agg(F.sum("net_amount").alias("net"))
        .filter("net <> 0")
    )
    results.append(CheckResult("trial_balance_nets_to_zero", "error", tb_off.count(), _sample(tb_off, "period_name")))

    silver_open = open_invoices(spark, lh).agg(F.sum("open_amount")).first()[0] or 0
    gold_open = spark.table(t("gold", "ap_aging")).agg(F.sum("total_open")).first()[0] or 0
    results.append(CheckResult("ap_aging_reconciles_to_silver", "error", int(silver_open != gold_open),
                               f"silver open {silver_open}, gold aging {gold_open}"))

    orphans = inv.join(sup.filter("is_current"), "vendor_id", "left_anti")
    results.append(CheckResult("invoices_with_unknown_supplier", "warn", orphans.count(),
                               _sample(orphans, "invoice_id")))

    quarantined = spark.table(t("silver", "quarantine"))
    by_source = ", ".join(f"{r['source']}: {r['count']}" for r in quarantined.groupBy("source").count().collect())
    results.append(CheckResult("quarantined_rows", "warn", quarantined.count(), by_source))
    return results


def record(spark: SparkSession, lh: Lakehouse, results: list[CheckResult]) -> DataFrame:
    rows = [(r.check_name, r.severity, r.status, r.failed_count, r.detail) for r in results]
    df = spark.createDataFrame(
        rows, "check_name STRING, severity STRING, status STRING, failed_count BIGINT, detail STRING"
    ).select(F.current_timestamp().alias("run_at"), "*")
    df.write.format("delta").mode("append").saveAsTable(lh.table("ops", "dq_results"))
    return df


def run(spark: SparkSession, lh: Lakehouse) -> list[CheckResult]:
    """Run, record and enforce: raise if any error-level check failed."""
    results = run_checks(spark, lh)
    record(spark, lh, results)
    failed = [r for r in results if r.status == "fail"]
    if failed:
        names = ", ".join(f"{r.check_name} ({r.failed_count})" for r in failed)
        raise AssertionError(f"Data quality checks failed: {names}")
    return results
