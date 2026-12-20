"""Bronze: land every extract row as it arrived, plus where and when it came from.

Bronze keeps the source's own column names and keeps every value as a string, so a
badly formatted amount or a new column never stops ingestion. Typing and validation
happen in silver, where a failure can be quarantined instead of losing the file.
"""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from .config import Lakehouse, Source


def landing_schema(source: Source) -> StructType:
    return StructType([StructField(c, StringType(), True) for c in source.columns])


def read_landing(spark: SparkSession, lh: Lakehouse, source: Source, auto_loader: bool = True) -> DataFrame:
    """Incrementally read new files from the source's landing folder.

    On Databricks this is Auto Loader (cloudFiles), which tracks processed files in the
    checkpoint and puts unexpected columns or values in _rescued_data. Locally, where
    Auto Loader is not available, the open-source file stream reads the same files.
    """
    path = f"{lh.landing}/{source.name}/"
    if auto_loader:
        reader = (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("rescuedDataColumn", "_rescued_data")
        )
    else:
        reader = spark.readStream.format("csv").option("enforceSchema", "false")
    df = reader.option("header", "true").schema(landing_schema(source)).load(path)
    if not auto_loader:
        df = df.withColumn("_rescued_data", F.lit(None).cast("string"))
    return df.select(
        "*",
        F.col("_metadata.file_path").alias("_source_file"),
        F.current_timestamp().alias("_ingested_at"),
    )


def ingest(spark: SparkSession, lh: Lakehouse, source: Source, auto_loader: bool = True) -> None:
    """Append any new landed files to the bronze table, then stop (availableNow trigger).

    availableNow processes everything new since the last run and ends, so the same code
    serves a scheduled job and a continuous stream. Serverless compute supports it.
    """
    query = (
        read_landing(spark, lh, source, auto_loader)
        .writeStream.format("delta")
        .option("checkpointLocation", f"{lh.checkpoints}/bronze_{source.name}")
        .trigger(availableNow=True)
        .toTable(lh.table("bronze", source.bronze_table))
    )
    query.awaitTermination()
