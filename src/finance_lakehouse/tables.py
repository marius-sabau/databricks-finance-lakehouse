"""Silver and ops tables, declared up front so their schema and comments are part of the code.

Bronze tables are created by the first stream write, and gold tables are rebuilt by
each run. Unity Catalog extras (catalog, volumes, primary keys, the masked view,
grants) live in notebooks/00_setup.py because they only exist on Databricks.
"""
from pyspark.sql import SparkSession

from .config import Lakehouse

META = """
  _source_file STRING COMMENT 'Landed file the row came from',
  _ingested_at TIMESTAMP COMMENT 'When bronze ingested the row',
  _silver_loaded_at TIMESTAMP COMMENT 'When this version was merged into silver'"""

DDL = {
    "silver.ap_invoices": f"""(
  invoice_id BIGINT NOT NULL COMMENT 'Fusion invoice ID (business key)',
  invoice_num STRING,
  vendor_id BIGINT COMMENT 'Supplier, see silver.suppliers',
  org_id INT COMMENT 'Business unit: 101 US, 201 EU',
  invoice_type STRING COMMENT 'STANDARD or CREDIT',
  invoice_amount DECIMAL(18,2),
  amount_paid DECIMAL(18,2),
  currency_code STRING,
  invoice_date DATE,
  due_date DATE,
  payment_status_flag STRING COMMENT 'N unpaid, P partly paid, Y paid',
  cancelled_date DATE,
  last_update_date TIMESTAMP COMMENT 'Source change time, orders versions',{META}
) USING DELTA COMMENT 'AP invoice headers, one current row per invoice (SCD type 1)'""",
    "silver.gl_journal_lines": f"""(
  je_header_id BIGINT NOT NULL,
  je_line_num INT NOT NULL,
  ledger_id INT COMMENT '1 US primary ledger (USD), 2 EU primary ledger (EUR)',
  period_name STRING COMMENT 'Fusion period, e.g. Nov-26',
  company STRING,
  cost_center STRING,
  account STRING,
  accounted_dr DECIMAL(18,2),
  accounted_cr DECIMAL(18,2),
  effective_date DATE,
  je_source STRING,
  status STRING COMMENT 'P posted, U unposted',
  last_update_date TIMESTAMP,{META}
) USING DELTA COMMENT 'GL journal lines, one current row per journal line (SCD type 1)'""",
    "silver.suppliers": f"""(
  vendor_id BIGINT NOT NULL,
  supplier_number STRING,
  vendor_name STRING,
  vendor_type STRING,
  taxpayer_id STRING COMMENT 'Sensitive: read through gold.suppliers_current, which masks it',
  enabled_flag STRING,
  creation_date DATE,
  last_update_date TIMESTAMP,
  row_hash STRING COMMENT 'Hash of the tracked attributes',
  valid_from TIMESTAMP NOT NULL,
  valid_to TIMESTAMP COMMENT 'NULL for the current version',
  is_current BOOLEAN NOT NULL,{META}
) USING DELTA COMMENT 'Suppliers with history (SCD type 2)'""",
    "silver.quarantine": """(
  source STRING COMMENT 'Which extract the row came from',
  record STRING COMMENT 'The row as landed, as JSON',
  errors ARRAY<STRING> COMMENT 'Every rule the row failed',
  _source_file STRING,
  _ingested_at TIMESTAMP,
  _quarantined_at TIMESTAMP
) USING DELTA COMMENT 'Rows that failed silver validation, kept for review instead of dropped'""",
    "ops.dq_results": """(
  run_at TIMESTAMP,
  check_name STRING,
  severity STRING COMMENT 'error stops the job, warn is reported only',
  status STRING COMMENT 'pass, fail or warn',
  failed_count BIGINT,
  detail STRING
) USING DELTA COMMENT 'Data quality results, one row per check per run'""",
}


def create_tables(spark: SparkSession, lh: Lakehouse) -> None:
    for name, body in DDL.items():
        schema, table = name.split(".")
        spark.sql(f"CREATE TABLE IF NOT EXISTS {lh.table(schema, table)} {body}")
