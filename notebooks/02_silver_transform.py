# Databricks notebook source
# MAGIC %md
# MAGIC # 02 Silver: type, validate, deduplicate and merge
# MAGIC
# MAGIC Reads the bronze rows added since the last run (a Delta table is itself a streaming source)
# MAGIC and, per micro-batch: casts and renames columns, sends rows that break a rule to
# MAGIC `silver.quarantine` with the reasons, keeps the newest version per key, and MERGEs into silver.
# MAGIC Invoices and journal lines are SCD type 1; suppliers are SCD type 2.
# MAGIC Code: `src/finance_lakehouse/silver.py`.

# COMMAND ----------

dbutils.widgets.text("catalog", "finance_lakehouse", "Catalog")
catalog = dbutils.widgets.get("catalog")

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))
import finance_lakehouse
from finance_lakehouse import silver
from finance_lakehouse.config import SOURCES, Lakehouse

# On serverless (Spark Connect) the foreachBatch function runs in a separate process.
# Pickling the package by value sends its code along, so that process does not need
# the repo on its import path.
from pyspark import cloudpickle

cloudpickle.register_pickle_by_value(finance_lakehouse)

lh = Lakehouse(catalog=catalog)

# COMMAND ----------

for source in SOURCES:
    silver.run(spark, lh, source)

# COMMAND ----------

# MAGIC %md Rows that failed validation, newest first:

# COMMAND ----------

display(spark.sql(f"SELECT source, errors, record, _source_file FROM {catalog}.silver.quarantine ORDER BY _quarantined_at DESC"))

# COMMAND ----------

# MAGIC %md Supplier history (SCD type 2):

# COMMAND ----------

display(spark.sql(f"""
  SELECT vendor_id, vendor_name, enabled_flag, valid_from, valid_to, is_current
  FROM {catalog}.silver.suppliers
  WHERE vendor_id IN (SELECT vendor_id FROM {catalog}.silver.suppliers GROUP BY vendor_id HAVING count(*) > 1)
  ORDER BY vendor_id, valid_from
"""))
