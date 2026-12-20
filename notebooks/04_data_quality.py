# Databricks notebook source
# MAGIC %md
# MAGIC # 04 Data quality: set-level checks and reconciliation
# MAGIC
# MAGIC Unique keys, one current version per supplier, posted journals that balance, a trial
# MAGIC balance that nets to zero per ledger and period, and AP aging reconciling to silver.
# MAGIC Results are appended to `ops.dq_results`. Any **error**-level failure raises, so the job
# MAGIC run fails and nothing downstream reads bad numbers. Code: `src/finance_lakehouse/quality.py`.

# COMMAND ----------

dbutils.widgets.text("catalog", "finance_lakehouse", "Catalog")
catalog = dbutils.widgets.get("catalog")

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))
from finance_lakehouse import quality
from finance_lakehouse.config import Lakehouse

lh = Lakehouse(catalog=catalog)

# COMMAND ----------

results = quality.run_checks(spark, lh)
display(quality.record(spark, lh, results))

# COMMAND ----------

failed = [r for r in results if r.status == "fail"]
if failed:
    raise AssertionError("Data quality checks failed: " + ", ".join(f"{r.check_name} ({r.failed_count})" for r in failed))
print(f"{len(results)} checks: {sum(r.status == 'pass' for r in results)} passed, "
      f"{sum(r.status == 'warn' for r in results)} warnings")
