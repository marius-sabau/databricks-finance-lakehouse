"""Silver: typed, validated, one current row per business key.

Each micro-batch of new bronze rows is
  1. cast to proper types and renamed to snake_case (try_cast, so a bad value becomes a finding, not a crash),
  2. checked against the rules below; failing rows go to silver.quarantine with the reasons,
  3. reduced to the newest version per key (extracts re-send rows and repeat updates),
  4. merged into the silver table: SCD type 1 for invoices and journal lines,
     SCD type 2 for suppliers, so supplier history is kept.
A version older than the one already loaded is ignored, so a late-arriving extract
can never overwrite a newer payment or rename.
"""
from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from .config import SUPPLIER_TRACKED, SUPPLIERS, Lakehouse, Source

# (message, condition that a valid row satisfies). A NULL result counts as a failure.
RULES: dict[str, list[tuple[str, str]]] = {
    "ap_invoices": [
        ("invoice_id is required", "invoice_id IS NOT NULL"),
        ("vendor_id is required", "vendor_id IS NOT NULL"),
        ("invoice_amount is required", "invoice_amount IS NOT NULL"),
        ("invoice_type must be STANDARD or CREDIT", "invoice_type IN ('STANDARD', 'CREDIT')"),
        ("amount sign must match invoice type",
         "invoice_amount IS NULL OR (invoice_type = 'STANDARD' AND invoice_amount > 0)"
         " OR (invoice_type = 'CREDIT' AND invoice_amount < 0)"),
        ("currency_code must be USD, EUR or GBP", "currency_code IN ('USD', 'EUR', 'GBP')"),
        ("payment_status_flag must be N, P or Y", "payment_status_flag IN ('N', 'P', 'Y')"),
        ("last_update_date is required", "last_update_date IS NOT NULL"),
    ],
    "gl_journal_lines": [
        ("je_header_id and je_line_num are required", "je_header_id IS NOT NULL AND je_line_num IS NOT NULL"),
        ("ledger_id and period_name are required", "ledger_id IS NOT NULL AND period_name IS NOT NULL"),
        ("a line has either a debit or a credit", "(accounted_dr IS NULL) <> (accounted_cr IS NULL)"),
        ("amounts are not negative", "coalesce(accounted_dr, 0) >= 0 AND coalesce(accounted_cr, 0) >= 0"),
        ("status must be P or U", "status IN ('P', 'U')"),
        ("last_update_date is required", "last_update_date IS NOT NULL"),
    ],
    "suppliers": [
        ("vendor_id is required", "vendor_id IS NOT NULL"),
        ("vendor_name is required", "trim(vendor_name) <> ''"),
        ("last_update_date is required", "last_update_date IS NOT NULL"),
    ],
}


def _try_cast(col: str, dtype: str) -> Column:
    return F.expr(f"try_cast({col} AS {dtype})")


def validate(df: DataFrame, source: Source) -> tuple[DataFrame, DataFrame]:
    """Split a bronze batch into typed valid rows and quarantine rows with their reasons."""
    raw_cols = [F.col(c) for c in source.columns] + [F.col("_rescued_data")]
    typed_cols = [_try_cast(src, dtype).alias(dst) for src, (dst, dtype) in source.columns.items()]
    cast_errors: list[Column] = [
        F.when(F.col(src).isNotNull() & _try_cast(src, dtype).isNull(), F.lit(f"{dst}: not a valid {dtype}"))
        for src, (dst, dtype) in source.columns.items()
        if dtype != "string"
    ]
    cast_errors.append(F.when(F.col("_rescued_data").isNotNull(), F.lit("unexpected columns or values (_rescued_data)")))

    typed = df.select(
        *typed_cols,
        F.to_json(F.struct(*raw_cols)).alias("_record"),
        F.array(*cast_errors).alias("_errors"),
        "_source_file",
        "_ingested_at",
    )
    rule_errors = [F.when(~F.coalesce(F.expr(cond), F.lit(False)), F.lit(msg)) for msg, cond in RULES[source.name]]
    checked = typed.withColumn(
        "_errors", F.filter(F.concat(F.col("_errors"), F.array(*rule_errors)), lambda e: e.isNotNull())
    )
    valid = checked.filter(F.size("_errors") == 0).drop("_record", "_errors")
    rejected = checked.filter(F.size("_errors") > 0).select(
        F.lit(source.name).alias("source"),
        F.col("_record").alias("record"),
        F.col("_errors").alias("errors"),
        "_source_file",
        "_ingested_at",
        F.current_timestamp().alias("_quarantined_at"),
    )
    return valid, rejected


def latest_per_key(df: DataFrame, keys: tuple[str, ...], order_by: list[str]) -> DataFrame:
    """Keep one row per key: the newest by order_by (ties broken by the later columns)."""
    w = Window.partitionBy(*keys).orderBy(*[F.col(c).desc_nulls_last() for c in order_by])
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def merge_scd1(spark: SparkSession, updates: DataFrame, target: str, keys: tuple[str, ...], seq: str) -> None:
    """Upsert, but only let a strictly newer version replace what is there."""
    on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    (
        DeltaTable.forName(spark, target).alias("t")
        .merge(updates.alias("s"), on)
        .whenMatchedUpdateAll(condition=f"s.{seq} > t.{seq}")
        .whenNotMatchedInsertAll()
        .execute()
    )


def merge_scd2(spark: SparkSession, updates: DataFrame, target: str, key: str, seq: str,
               tracked: tuple[str, ...]) -> None:
    """Keep history: close the current version and add a new one when a tracked attribute changes.

    Classic single-MERGE pattern: each changed row is staged twice, once with its key
    (to match and close the current version) and once with a NULL merge key (never
    matches, so it is inserted as the new current version).
    """
    src = updates.withColumn(
        "row_hash",
        F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("<null>")) for c in tracked]), 256),
    )
    current = spark.table(target).filter("is_current").select(key, "row_hash", F.col("valid_from").alias("_cur_from"))
    new_versions = (
        src.join(current.withColumnRenamed("row_hash", "_cur_hash"), key)
        .filter(f"row_hash <> _cur_hash AND {seq} > _cur_from")
        .drop("_cur_hash", "_cur_from")
    )
    staged = src.withColumn("_merge_key", F.col(key)).unionByName(
        new_versions.withColumn("_merge_key", F.lit(None).cast("bigint"))
    )
    insert_values = {c: f"s.{c}" for c in src.columns}
    insert_values.update({"valid_from": f"s.{seq}", "valid_to": "CAST(NULL AS TIMESTAMP)", "is_current": "true"})
    (
        DeltaTable.forName(spark, target).alias("t")
        .merge(staged.alias("s"), f"t.{key} = s._merge_key AND t.is_current")
        .whenMatchedUpdate(
            condition=f"t.row_hash <> s.row_hash AND s.{seq} > t.valid_from",
            set={"is_current": "false", "valid_to": f"s.{seq}"},
        )
        .whenNotMatchedInsert(values=insert_values)
        .execute()
    )


def process_batch(lh: Lakehouse, source: Source, batch: DataFrame, batch_id: int) -> None:
    spark = batch.sparkSession
    valid, rejected = validate(batch, source)
    latest = latest_per_key(valid, source.keys, [source.sequence_col, "_ingested_at", "_source_file"])
    latest = latest.withColumn("_silver_loaded_at", F.current_timestamp())
    target = lh.table("silver", source.name)
    if source.name == SUPPLIERS.name:
        merge_scd2(spark, latest, target, source.keys[0], source.sequence_col, SUPPLIER_TRACKED)
    else:
        merge_scd1(spark, latest, target, source.keys, source.sequence_col)
    # txnAppId/txnVersion make the append idempotent if a batch is retried
    (
        rejected.write.format("delta").mode("append")
        .option("txnAppId", f"quarantine_{source.name}").option("txnVersion", batch_id)
        .saveAsTable(lh.table("silver", "quarantine"))
    )


def run(spark: SparkSession, lh: Lakehouse, source: Source) -> None:
    """Process the bronze rows added since the last run, then stop."""
    query = (
        spark.readStream.table(lh.table("bronze", source.bronze_table))
        .writeStream.foreachBatch(lambda batch, batch_id: process_batch(lh, source, batch, batch_id))
        .option("checkpointLocation", f"{lh.checkpoints}/silver_{source.name}")
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
