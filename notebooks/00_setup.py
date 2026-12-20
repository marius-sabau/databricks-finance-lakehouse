# Databricks notebook source
# MAGIC %md
# MAGIC # 00 Setup: Unity Catalog objects
# MAGIC
# MAGIC Creates everything the pipeline needs, and is safe to run again:
# MAGIC
# MAGIC | Object | Purpose |
# MAGIC |---|---|
# MAGIC | catalog `finance_lakehouse` | one catalog for the whole domain |
# MAGIC | schemas `landing`, `bronze`, `silver`, `gold`, `ops` | one per layer, so access can be granted per layer |
# MAGIC | schema `lakeflow` | output of the declarative pipeline version |
# MAGIC | volume `landing.raw` | where extract files land (stand-in for the cloud storage BICC writes to) |
# MAGIC | volume `ops.checkpoints` | streaming checkpoints |
# MAGIC | silver and ops tables | declared up front with comments, see `src/finance_lakehouse/tables.py` |
# MAGIC | primary keys | informational constraints, shown in Catalog Explorer and used by the optimizer |
# MAGIC | view `gold.suppliers_current` | current suppliers with the taxpayer ID masked for anyone outside `finance_admins` |
# MAGIC
# MAGIC With `land_first_extract = true` it also copies the 2026-12-01 sample extract into the landing volume.

# COMMAND ----------

dbutils.widgets.text("catalog", "finance_lakehouse", "Catalog")
dbutils.widgets.dropdown("land_first_extract", "true", ["true", "false"], "Land the first sample extract")
catalog = dbutils.widgets.get("catalog")

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))
from finance_lakehouse.config import Lakehouse
from finance_lakehouse.tables import create_tables

lh = Lakehouse(catalog=catalog)

# COMMAND ----------

# MAGIC %md ## Catalog, schemas and volumes

# COMMAND ----------

existing = {r[0] for r in spark.sql("SHOW CATALOGS").collect()}
if catalog not in existing:
    try:
        spark.sql(f"CREATE CATALOG {catalog} COMMENT 'Finance lakehouse: AP and GL from an Oracle Fusion-style source'")
    except Exception as e:
        raise RuntimeError(
            f"Could not create catalog {catalog}. If your workspace does not let you create catalogs, "
            "set the catalog widget to one you can use (for example `workspace`) and run again."
        ) from e

schemas = {
    "landing": "Raw extract files, as delivered",
    "bronze": "Extract rows as landed, all strings, with source file and ingest time",
    "silver": "Typed, validated, deduplicated; one current row per key (suppliers keep history)",
    "gold": "Reporting tables: AP aging, GL trial balance, AP spend",
    "ops": "Checkpoints and data quality results",
    "lakeflow": "Output of the declarative pipeline version (pipelines/finance_lakehouse.sql)",
}
for name, comment in schemas.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{name} COMMENT '{comment}'")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.landing.raw COMMENT 'Landing zone for source extracts'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.ops.checkpoints COMMENT 'Streaming checkpoints'")

# COMMAND ----------

# MAGIC %md ## Tables, keys and the masked view

# COMMAND ----------

create_tables(spark, lh)


def add_primary_key(table: str, name: str, cols: str) -> None:
    exists = spark.sql(f"""
        SELECT 1 FROM {catalog}.information_schema.table_constraints
        WHERE constraint_schema = 'silver' AND constraint_name = '{name}'""").count()
    if not exists:
        spark.sql(f"ALTER TABLE {lh.table('silver', table)} ADD CONSTRAINT {name} PRIMARY KEY ({cols})")


add_primary_key("ap_invoices", "ap_invoices_pk", "invoice_id")
add_primary_key("gl_journal_lines", "gl_journal_lines_pk", "je_header_id, je_line_num")
add_primary_key("suppliers", "suppliers_pk", "vendor_id, valid_from")

# Analysts get gold, not silver. This view is how they see suppliers: the taxpayer ID is
# visible only to members of finance_admins. (A Unity Catalog column mask on the table
# is the other way to do this.)
spark.sql(f"""
CREATE OR REPLACE VIEW {catalog}.gold.suppliers_current
COMMENT 'Current supplier records; taxpayer_id is masked unless you are in finance_admins'
AS SELECT
  vendor_id, supplier_number, vendor_name, vendor_type,
  CASE WHEN is_account_group_member('finance_admins') THEN taxpayer_id
       ELSE concat('*****', right(taxpayer_id, 4)) END AS taxpayer_id,
  enabled_flag, valid_from AS current_since
FROM {catalog}.silver.suppliers
WHERE is_current
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Access (example)
# MAGIC
# MAGIC The layer-per-schema layout makes grants simple. These need the groups to exist in your
# MAGIC account, so they are left commented out (Free Edition has no account console).
# MAGIC
# MAGIC ```sql
# MAGIC GRANT USE CATALOG ON CATALOG finance_lakehouse TO `finance_analysts`;
# MAGIC GRANT USE SCHEMA, SELECT ON SCHEMA finance_lakehouse.gold TO `finance_analysts`;
# MAGIC
# MAGIC GRANT USE CATALOG ON CATALOG finance_lakehouse TO `data_engineers`;
# MAGIC GRANT USE SCHEMA, SELECT, MODIFY ON SCHEMA finance_lakehouse.bronze TO `data_engineers`;
# MAGIC GRANT USE SCHEMA, SELECT, MODIFY ON SCHEMA finance_lakehouse.silver TO `data_engineers`;
# MAGIC GRANT READ VOLUME, WRITE VOLUME ON VOLUME finance_lakehouse.landing.raw TO `data_engineers`;
# MAGIC ```

# COMMAND ----------

# MAGIC %md ## Land the first sample extract

# COMMAND ----------

import shutil
from pathlib import Path

if dbutils.widgets.get("land_first_extract") == "true":
    sample = Path(os.path.abspath("../data/landing"))
    for f in sorted(sample.glob("*/*_20261201.csv")):
        dest = Path(lh.landing) / f.parent.name
        dest.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(f, dest / f.name)
        print(f"landed {dest / f.name}")
