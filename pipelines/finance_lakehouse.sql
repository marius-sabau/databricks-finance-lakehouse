-- ============================================================================
-- The same bronze -> silver -> gold flow as a Lakeflow declarative pipeline.
--
-- The notebooks spell out each step (Auto Loader, MERGE, SCD type 2 by hand).
-- Here the platform does that work: streaming tables for incremental ingest,
-- expectations for validation, AUTO CDC for dedup / out-of-order / SCD type 2,
-- and materialized views for gold.
--
-- Pipeline settings (see resources/finance_lakehouse.yml):
--   catalog = finance_lakehouse, schema = lakeflow, serverless
--   configuration: landing_root = /Volumes/finance_lakehouse/landing/raw/fusion
-- ============================================================================


-- ---------------------------------------------------------------- bronze
CREATE OR REFRESH STREAMING TABLE bronze_ap_invoices
COMMENT 'AP invoice extract rows as landed, all strings'
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM read_files('${landing_root}/ap_invoices/', format => 'csv', header => true, inferColumnTypes => false);

CREATE OR REFRESH STREAMING TABLE bronze_gl_journal_lines
COMMENT 'GL journal line extract rows as landed, all strings'
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM read_files('${landing_root}/gl_journal_lines/', format => 'csv', header => true, inferColumnTypes => false);

CREATE OR REFRESH STREAMING TABLE bronze_suppliers
COMMENT 'Supplier extract rows as landed, all strings'
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM read_files('${landing_root}/suppliers/', format => 'csv', header => true, inferColumnTypes => false);


-- ---------------------------------------------------------------- silver: typed and validated
-- Rows that break a rule are dropped here and counted in the pipeline event log.
-- (The notebook version keeps them in silver.quarantine instead.)
CREATE OR REFRESH STREAMING TABLE ap_invoices_validated (
  CONSTRAINT invoice_id_present EXPECT (invoice_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT vendor_present     EXPECT (vendor_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT amount_parsed      EXPECT (invoice_amount IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT amount_sign        EXPECT ((invoice_type = 'STANDARD' AND invoice_amount > 0)
                                     OR (invoice_type = 'CREDIT' AND invoice_amount < 0)) ON VIOLATION DROP ROW,
  CONSTRAINT known_currency     EXPECT (currency_code IN ('USD', 'EUR', 'GBP')) ON VIOLATION DROP ROW,
  CONSTRAINT no_rescued_data    EXPECT (_rescued_data IS NULL)  -- warn only: row kept, violation counted
)
AS SELECT
  try_cast(ApInvoicesInvoiceId AS BIGINT)            AS invoice_id,
  ApInvoicesInvoiceNum                               AS invoice_num,
  try_cast(ApInvoicesVendorId AS BIGINT)             AS vendor_id,
  try_cast(ApInvoicesOrgId AS INT)                   AS org_id,
  ApInvoicesInvoiceTypeLookupCode                    AS invoice_type,
  try_cast(ApInvoicesInvoiceAmount AS DECIMAL(18,2)) AS invoice_amount,
  try_cast(ApInvoicesAmountPaid AS DECIMAL(18,2))    AS amount_paid,
  ApInvoicesInvoiceCurrencyCode                      AS currency_code,
  try_cast(ApInvoicesInvoiceDate AS DATE)            AS invoice_date,
  try_cast(ApInvoicesDueDate AS DATE)                AS due_date,
  ApInvoicesPaymentStatusFlag                        AS payment_status_flag,
  try_cast(ApInvoicesCancelledDate AS DATE)          AS cancelled_date,
  try_cast(ApInvoicesLastUpdateDate AS TIMESTAMP)    AS last_update_date,
  _rescued_data, _source_file, _ingested_at
FROM STREAM(bronze_ap_invoices);

CREATE OR REFRESH STREAMING TABLE gl_journal_lines_validated (
  CONSTRAINT line_key_present EXPECT (je_header_id IS NOT NULL AND je_line_num IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT debit_or_credit  EXPECT ((accounted_dr IS NULL) <> (accounted_cr IS NULL)) ON VIOLATION DROP ROW,
  CONSTRAINT known_status     EXPECT (status IN ('P', 'U')) ON VIOLATION DROP ROW
)
AS SELECT
  try_cast(JrnlLineJeHeaderId AS BIGINT)          AS je_header_id,
  try_cast(JrnlLineJeLineNum AS INT)              AS je_line_num,
  try_cast(JrnlLineLedgerId AS INT)               AS ledger_id,
  JrnlLinePeriodName                              AS period_name,
  JrnlLineCompany                                 AS company,
  JrnlLineCostCenter                              AS cost_center,
  JrnlLineAccount                                 AS account,
  try_cast(JrnlLineAccountedDr AS DECIMAL(18,2))  AS accounted_dr,
  try_cast(JrnlLineAccountedCr AS DECIMAL(18,2))  AS accounted_cr,
  try_cast(JrnlLineEffectiveDate AS DATE)         AS effective_date,
  JrnlLineJeSource                                AS je_source,
  JrnlLineStatus                                  AS status,
  try_cast(JrnlLineLastUpdateDate AS TIMESTAMP)   AS last_update_date,
  _source_file, _ingested_at
FROM STREAM(bronze_gl_journal_lines);

CREATE OR REFRESH STREAMING TABLE suppliers_validated (
  CONSTRAINT vendor_id_present EXPECT (vendor_id IS NOT NULL) ON VIOLATION DROP ROW
)
AS SELECT
  try_cast(SupplierVendorId AS BIGINT)            AS vendor_id,
  SupplierSegment1                                AS supplier_number,
  SupplierVendorName                              AS vendor_name,
  SupplierVendorTypeLookupCode                    AS vendor_type,
  SupplierTaxpayerId                              AS taxpayer_id,
  SupplierEnabledFlag                             AS enabled_flag,
  try_cast(SupplierCreationDate AS DATE)          AS creation_date,
  try_cast(SupplierLastUpdateDate AS TIMESTAMP)   AS last_update_date,
  _source_file, _ingested_at
FROM STREAM(bronze_suppliers);


-- ---------------------------------------------------------------- silver: one current row per key
-- AUTO CDC keeps the newest version per key by SEQUENCE BY, so re-sent rows and
-- late-arriving older versions are handled without hand-written MERGE logic.
CREATE OR REFRESH STREAMING TABLE silver_ap_invoices COMMENT 'AP invoices, SCD type 1';
CREATE FLOW silver_ap_invoices_cdc AS AUTO CDC INTO silver_ap_invoices
FROM STREAM(ap_invoices_validated)
  KEYS (invoice_id)
  SEQUENCE BY last_update_date
  COLUMNS * EXCEPT (_rescued_data)
  STORED AS SCD TYPE 1;

CREATE OR REFRESH STREAMING TABLE silver_gl_journal_lines COMMENT 'GL journal lines, SCD type 1';
CREATE FLOW silver_gl_journal_lines_cdc AS AUTO CDC INTO silver_gl_journal_lines
FROM STREAM(gl_journal_lines_validated)
  KEYS (je_header_id, je_line_num)
  SEQUENCE BY last_update_date
  STORED AS SCD TYPE 1;

CREATE OR REFRESH STREAMING TABLE silver_suppliers COMMENT 'Suppliers with history, SCD type 2 (__START_AT / __END_AT)';
CREATE FLOW silver_suppliers_cdc AS AUTO CDC INTO silver_suppliers
FROM STREAM(suppliers_validated)
  KEYS (vendor_id)
  SEQUENCE BY last_update_date
  STORED AS SCD TYPE 2
  TRACK HISTORY ON supplier_number, vendor_name, vendor_type, taxpayer_id, enabled_flag;


-- ---------------------------------------------------------------- gold
CREATE OR REFRESH MATERIALIZED VIEW gold_ap_aging
COMMENT 'Open AP by supplier and days past due, as of the latest AP change date'
AS WITH as_of AS (
  SELECT max(to_date(last_update_date)) AS as_of_date FROM silver_ap_invoices
), open_items AS (
  SELECT i.vendor_id, i.currency_code, a.as_of_date,
         i.invoice_amount - coalesce(i.amount_paid, 0) AS open_amount,
         datediff(a.as_of_date, i.due_date)            AS days_past_due
  FROM silver_ap_invoices i CROSS JOIN as_of a
  WHERE i.cancelled_date IS NULL AND i.payment_status_flag IN ('N', 'P')
)
SELECT o.as_of_date, o.vendor_id, s.supplier_number,
       coalesce(s.vendor_name, '(unknown supplier)')                       AS vendor_name,
       o.currency_code,
       sum(CASE WHEN days_past_due <= 0 THEN open_amount ELSE 0 END)                   AS not_yet_due,
       sum(CASE WHEN days_past_due BETWEEN 1 AND 30 THEN open_amount ELSE 0 END)      AS days_1_30,
       sum(CASE WHEN days_past_due BETWEEN 31 AND 60 THEN open_amount ELSE 0 END)     AS days_31_60,
       sum(CASE WHEN days_past_due BETWEEN 61 AND 90 THEN open_amount ELSE 0 END)     AS days_61_90,
       sum(CASE WHEN days_past_due > 90 THEN open_amount ELSE 0 END)                  AS days_over_90,
       sum(open_amount)                                                               AS total_open,
       count(*)                                                                       AS open_invoice_count
FROM open_items o
LEFT JOIN silver_suppliers s ON s.vendor_id = o.vendor_id AND s.__END_AT IS NULL
WHERE o.open_amount <> 0
GROUP BY ALL;

CREATE OR REFRESH MATERIALIZED VIEW gold_gl_trial_balance
COMMENT 'Posted GL activity by ledger, period, company and account'
AS SELECT ledger_id, period_name, company, account,
          sum(coalesce(accounted_dr, 0)) AS total_dr,
          sum(coalesce(accounted_cr, 0)) AS total_cr,
          sum(coalesce(accounted_dr, 0)) - sum(coalesce(accounted_cr, 0)) AS net_amount
FROM silver_gl_journal_lines
WHERE status = 'P'
GROUP BY ALL;

-- A trial balance that does not net to zero stops the update instead of publishing wrong numbers.
CREATE OR REFRESH MATERIALIZED VIEW gold_trial_balance_check (
  CONSTRAINT nets_to_zero EXPECT (net = 0) ON VIOLATION FAIL UPDATE
)
COMMENT 'One row per ledger and period; the pipeline fails if any does not net to zero'
AS SELECT ledger_id, period_name, sum(net_amount) AS net
FROM gold_gl_trial_balance
GROUP BY ALL;
