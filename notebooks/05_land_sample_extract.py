# Databricks notebook source
# MAGIC %md
# MAGIC # 05 Land a sample extract
# MAGIC
# MAGIC Copies one day's sample files into the landing volume, the way the source system would drop
# MAGIC its nightly extract. Land 2026-12-02, run notebooks 01 to 04 (or the job), then land 2026-12-03
# MAGIC and run again, to watch the incremental load handle payments, re-sent rows, bad rows,
# MAGIC a supplier rename and a late-arriving update.

# COMMAND ----------

dbutils.widgets.text("catalog", "finance_lakehouse", "Catalog")
dbutils.widgets.dropdown("extract_date", "20261202", ["20261201", "20261202", "20261203"], "Extract date")
catalog = dbutils.widgets.get("catalog")
day = dbutils.widgets.get("extract_date")

import os
import shutil
import sys
from pathlib import Path

sys.path.insert(0, os.path.abspath("../src"))
from finance_lakehouse.config import Lakehouse

lh = Lakehouse(catalog=catalog)

# COMMAND ----------

for f in sorted(Path(os.path.abspath("../data/landing")).glob(f"*/*_{day}.csv")):
    dest = Path(lh.landing) / f.parent.name
    dest.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(f, dest / f.name)
    print(f"landed {dest / f.name}")
