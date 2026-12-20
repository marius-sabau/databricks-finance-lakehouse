"""Run the whole pipeline on your laptop with open-source Spark and Delta Lake.

Lands the sample extracts one day at a time into a local folder and runs
bronze -> silver -> gold -> data quality after each day, the same code the
Databricks notebooks call. The only difference: the open-source file stream
stands in for Auto Loader, and the catalog is Spark's local one.

    pip install -r requirements-dev.txt
    python scripts/run_local.py            # all three days
    python scripts/run_local.py --days 1   # just the first extract

Needs Java 17 or 21. Output goes to .local/ (git-ignored); delete it to start over.
"""
import argparse
import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from finance_lakehouse import bronze, gold, quality, silver  # noqa: E402
from finance_lakehouse.config import SOURCES, Lakehouse  # noqa: E402
from finance_lakehouse.tables import create_tables  # noqa: E402


def local_spark(work: Path):
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.master("local[2]")
        .appName("finance-lakehouse-local")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.warehouse.dir", str(work / "warehouse"))
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def local_lakehouse(work: Path) -> Lakehouse:
    return Lakehouse(
        catalog="spark_catalog",
        landing_root=str(work / "landing"),
        checkpoint_root=str(work / "checkpoints"),
    )


def setup(spark, lh: Lakehouse) -> None:
    for schema in ("bronze", "silver", "gold", "ops"):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {lh.catalog}.{schema}")
    create_tables(spark, lh)


def extract_dates() -> list[str]:
    files = (ROOT / "data" / "landing").glob("*/*.csv")
    return sorted({f.stem.rsplit("_", 1)[1] for f in files})


def land(lh: Lakehouse, day: str) -> None:
    """Copy one day's extract files into the landing folder, as the source system would."""
    for f in (ROOT / "data" / "landing").glob(f"*/*_{day}.csv"):
        dest = Path(lh.landing) / f.parent.name
        dest.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(f, dest / f.name)


def run_pipeline(spark, lh: Lakehouse):
    for source in SOURCES:
        bronze.ingest(spark, lh, source, auto_loader=False)
    for source in SOURCES:
        silver.run(spark, lh, source)
    as_of = gold.run(spark, lh)
    return as_of, quality.run(spark, lh)


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--days", type=int, default=None, help="how many daily extracts to land (default: all)")
    parser.add_argument("--work", default=str(ROOT / ".local"), help="working folder (default: .local)")
    args = parser.parse_args(argv)

    work = Path(args.work)
    shutil.rmtree(work, ignore_errors=True)
    spark = local_spark(work)
    lh = local_lakehouse(work)
    setup(spark, lh)

    for day in extract_dates()[: args.days]:
        land(lh, day)
        as_of, results = run_pipeline(spark, lh)
        counts = {s.name: spark.table(lh.table("silver", s.name)).count() for s in SOURCES}
        warn = [f"{r.check_name}={r.failed_count}" for r in results if r.status == "warn"]
        print(f"\n== extract {day}: silver rows {counts}; aging as of {as_of}; warnings: {', '.join(warn) or 'none'}")

    print("\nAP aging (gold.ap_aging), top 5 by open amount:")
    spark.table(lh.table("gold", "ap_aging")).orderBy("total_open", ascending=False).show(5, truncate=False)
    print("Data quality results from the last run (ops.dq_results):")
    (spark.table(lh.table("ops", "dq_results"))
     .filter(f"run_at = (SELECT max(run_at) FROM {lh.table('ops', 'dq_results')})")
     .select("check_name", "severity", "status", "failed_count", "detail")
     .orderBy("severity", "check_name").show(truncate=60))
    spark.stop()


if __name__ == "__main__":
    main()
