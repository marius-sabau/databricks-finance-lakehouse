# Databricks notebook source
# MAGIC %md
# MAGIC # 03 Gold: AP aging, GL trial balance, AP spend
# MAGIC
# MAGIC Rebuilds the reporting tables from silver. `as_of_date` defaults to the latest change
# MAGIC date in the AP data, so the sample gives the same aging whenever you run it.
# MAGIC Code: `src/finance_lakehouse/gold.py`.

# COMMAND ----------

dbutils.widgets.text("catalog", "finance_lakehouse", "Catalog")
dbutils.widgets.text("as_of_date", "", "Aging as of (YYYY-MM-DD, blank = latest)")
catalog = dbutils.widgets.get("catalog")
as_of_text = dbutils.widgets.get("as_of_date").strip()

import os
import sys
from datetime import date

sys.path.insert(0, os.path.abspath("../src"))
from finance_lakehouse import gold
from finance_lakehouse.config import Lakehouse

lh = Lakehouse(catalog=catalog)

# COMMAND ----------

as_of = gold.run(spark, lh, date.fromisoformat(as_of_text) if as_of_text else None)
print(f"AP aging as of {as_of}")

# COMMAND ----------

display(spark.table(f"{catalog}.gold.ap_aging").orderBy("total_open", ascending=False))

# COMMAND ----------

display(spark.sql(f"""
  SELECT ledger_id, period_name, sum(total_dr) AS total_dr, sum(total_cr) AS total_cr, sum(net_amount) AS net
  FROM {catalog}.gold.gl_trial_balance
  GROUP BY ALL ORDER BY ledger_id, min(period_first_activity)
"""))
