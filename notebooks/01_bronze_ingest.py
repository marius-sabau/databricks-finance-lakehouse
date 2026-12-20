# Databricks notebook source
# MAGIC %md
# MAGIC # 01 Bronze: ingest new extract files with Auto Loader
# MAGIC
# MAGIC For each source (AP invoices, GL journal lines, suppliers), Auto Loader picks up only the
# MAGIC files that arrived since the last run, appends their rows to `bronze.<source>_raw` as strings,
# MAGIC and adds `_source_file`, `_ingested_at` and `_rescued_data`. Code: `src/finance_lakehouse/bronze.py`.

# COMMAND ----------

dbutils.widgets.text("catalog", "finance_lakehouse", "Catalog")
catalog = dbutils.widgets.get("catalog")

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))
from finance_lakehouse import bronze
from finance_lakehouse.config import SOURCES, Lakehouse

lh = Lakehouse(catalog=catalog)

# COMMAND ----------

for source in SOURCES:
    bronze.ingest(spark, lh, source, auto_loader=True)

# COMMAND ----------

display(spark.sql(f"""
  SELECT 'ap_invoices' AS source, _source_file, count(*) AS rows FROM {catalog}.bronze.ap_invoices_raw GROUP BY ALL
  UNION ALL
  SELECT 'gl_journal_lines', _source_file, count(*) FROM {catalog}.bronze.gl_journal_lines_raw GROUP BY ALL
  UNION ALL
  SELECT 'suppliers', _source_file, count(*) FROM {catalog}.bronze.suppliers_raw GROUP BY ALL
  ORDER BY 1, 2
"""))
