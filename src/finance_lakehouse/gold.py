"""Gold: the tables finance actually asks for, rebuilt from silver on every run.

The data is small, so a full rebuild is simpler and always consistent with silver.
At scale these become materialized views (see pipelines/finance_lakehouse.sql),
which Databricks refreshes incrementally.
"""
from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .config import Lakehouse

AGING_BUCKETS = ["not_yet_due", "days_1_30", "days_31_60", "days_61_90", "days_over_90"]


def open_invoices(spark: SparkSession, lh: Lakehouse) -> DataFrame:
    """Invoices with money still owed: not cancelled, not fully paid."""
    return (
        spark.table(lh.table("silver", "ap_invoices"))
        .filter("cancelled_date IS NULL AND payment_status_flag IN ('N', 'P')")
        .withColumn("open_amount", F.col("invoice_amount") - F.coalesce("amount_paid", F.lit(0)))
        .filter("open_amount <> 0")
    )


def latest_extract_date(spark: SparkSession, lh: Lakehouse) -> date:
    return spark.table(lh.table("silver", "ap_invoices")).agg(F.max(F.to_date("last_update_date"))).first()[0]


def ap_aging(spark: SparkSession, lh: Lakehouse, as_of: date) -> DataFrame:
    """Open AP by supplier and days past due, as of a date."""
    days = F.datediff(F.lit(as_of), F.col("due_date"))
    bucket = (
        F.when(days <= 0, "not_yet_due")
        .when(days <= 30, "days_1_30")
        .when(days <= 60, "days_31_60")
        .when(days <= 90, "days_61_90")
        .otherwise("days_over_90")
    )
    suppliers = (
        spark.table(lh.table("silver", "suppliers"))
        .filter("is_current")
        .select("vendor_id", "supplier_number", "vendor_name")
    )
    aging = (
        open_invoices(spark, lh)
        .withColumn("bucket", bucket)
        .groupBy("vendor_id", "currency_code")
        .pivot("bucket", AGING_BUCKETS)
        .agg(F.sum("open_amount"))
        .fillna(0, subset=AGING_BUCKETS)
    )
    counts = open_invoices(spark, lh).groupBy("vendor_id", "currency_code").agg(F.count("*").alias("open_invoice_count"))
    return (
        aging.join(counts, ["vendor_id", "currency_code"])
        .join(suppliers, "vendor_id", "left")  # keep invoices whose supplier is missing; a DQ check reports them
        .withColumn("total_open", sum(F.col(b) for b in AGING_BUCKETS))
        .select(
            F.lit(as_of).alias("as_of_date"), "vendor_id", "supplier_number",
            F.coalesce("vendor_name", F.lit("(unknown supplier)")).alias("vendor_name"),
            "currency_code", *AGING_BUCKETS, "total_open", "open_invoice_count",
        )
    )


def gl_trial_balance(spark: SparkSession, lh: Lakehouse) -> DataFrame:
    """Posted activity by ledger, period, company and account. Unposted journals are excluded."""
    return (
        spark.table(lh.table("silver", "gl_journal_lines"))
        .filter("status = 'P'")
        .groupBy("ledger_id", "period_name", "company", "account")
        .agg(
            F.sum(F.coalesce("accounted_dr", F.lit(0))).alias("total_dr"),
            F.sum(F.coalesce("accounted_cr", F.lit(0))).alias("total_cr"),
            F.min("effective_date").alias("period_first_activity"),
        )
        .withColumn("net_amount", F.col("total_dr") - F.col("total_cr"))
    )


def ap_spend_by_month(spark: SparkSession, lh: Lakehouse) -> DataFrame:
    """Invoiced amount per supplier per month, credits netted, cancelled invoices excluded."""
    suppliers = spark.table(lh.table("silver", "suppliers")).filter("is_current").select("vendor_id", "vendor_name")
    return (
        spark.table(lh.table("silver", "ap_invoices"))
        .filter("cancelled_date IS NULL")
        .withColumn("invoice_month", F.trunc("invoice_date", "month"))
        .groupBy("invoice_month", "vendor_id", "currency_code")
        .agg(F.count("*").alias("invoice_count"), F.sum("invoice_amount").alias("net_invoiced"))
        .join(suppliers, "vendor_id", "left")
        .select("invoice_month", "vendor_id", "vendor_name", "currency_code", "invoice_count", "net_invoiced")
    )


def write(df: DataFrame, table: str) -> None:
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)


def run(spark: SparkSession, lh: Lakehouse, as_of: date | None = None) -> date:
    as_of = as_of or latest_extract_date(spark, lh)
    write(ap_aging(spark, lh, as_of), lh.table("gold", "ap_aging"))
    write(gl_trial_balance(spark, lh), lh.table("gold", "gl_trial_balance"))
    write(ap_spend_by_month(spark, lh), lh.table("gold", "ap_spend_by_month"))
    return as_of
