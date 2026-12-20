# Finance lakehouse on Databricks

A small, complete bronze, silver and gold pipeline on Databricks with Unity Catalog, built on fictional accounts payable and general ledger extracts shaped like Oracle Fusion BI Cloud Connector (BICC) output.

It takes three nightly extracts of AP invoices, GL journal lines and suppliers, and turns them into the tables a finance team actually asks for: AP aging, a GL trial balance and supplier spend. Along the way it handles what real incremental extracts do: re-sent rows, late updates, bad values, a supplier rename, and a journal that doesn't balance until it is corrected the next day.

## What it shows

- **Incremental ingestion** with Auto Loader into bronze, keeping every value as landed, with the source file and ingest time on each row
- **Validation that keeps the evidence:** rows that break a rule go to a quarantine table with the reasons, instead of being dropped
- **Change handling:** newest version wins per key, re-runs are idempotent, and a late-arriving older update can't overwrite a newer payment
- **SCD type 2** history for suppliers, with a single `MERGE`
- **Data quality and reconciliation** after gold: journals balance, the trial balance nets to zero, AP aging reconciles to silver; errors fail the job, warnings are logged
- **Unity Catalog governance:** a schema per layer, volumes for landing and checkpoints, table and column comments, primary keys, and a view that masks a sensitive column
- **The same flow declaratively** as a Lakeflow pipeline: streaming tables, expectations, `AUTO CDC` and materialized views
- **Deployable as a bundle** (a job plus the pipeline), and **tested locally** with open-source Spark and Delta Lake

## Architecture

```mermaid
flowchart LR
    src["Source extracts<br/>AP invoices, GL journal lines, suppliers<br/>(CSV, nightly)"] --> vol[("landing.raw<br/>UC volume")]
    vol -->|Auto Loader| bronze["bronze<br/>*_raw tables<br/>strings + file lineage"]
    bronze -->|"type, validate,<br/>newest version, MERGE"| silver["silver<br/>ap_invoices (SCD1)<br/>gl_journal_lines (SCD1)<br/>suppliers (SCD2)"]
    bronze -.->|failed rules| quarantine["silver.quarantine<br/>row + reasons"]
    silver --> gold["gold<br/>ap_aging<br/>gl_trial_balance<br/>ap_spend_by_month"]
    silver --> view["gold.suppliers_current<br/>taxpayer ID masked"]
    gold --> dq{{"data quality<br/>ops.dq_results"}}
```

Notebooks 01 to 04 run as one job: bronze, silver, gold, data quality. The logic lives in a small Python package (`src/finance_lakehouse`) that the notebooks call and the tests import, so it can be tested off the platform.

## The data

All fictional: twelve made-up suppliers, two business units (US in USD, EU in EUR), about 170 invoices and 100 journals. The column names follow BICC's style (`ApInvoicesInvoiceAmount`, `JrnlLineAccountedDr`), and silver renames them to plain snake_case. [`scripts/make_sample_data.py`](scripts/make_sample_data.py) regenerates the files.

| Extract | What it brings | What the pipeline has to do |
|---|---|---|
| 2026-12-01 | 120 invoices, 60 journals, 12 suppliers | Initial load |
| 2026-12-02 | 25 new invoices, 15 payments, 5 rows re-sent unchanged, 4 bad invoice rows, an unposted journal that doesn't balance, 1 bad journal line | Deduplicate, update, quarantine 5 rows, flag the unbalanced journal as a warning |
| 2026-12-03 | 20 new invoices, 10 payments, a stale copy of a day-2 payment, an invoice for an unknown supplier, the journal corrected and posted, a supplier renamed, one disabled, one added | Ignore the stale update, keep supplier history, warn about the unknown supplier |

## Design choices and why

| Choice | Why |
|---|---|
| Bronze keeps the source's column names and every value as a string | A bad amount or a new column never stops ingestion or loses a file. Bronze can be replayed into silver at any time. |
| Rows that fail a rule are quarantined, not dropped | In finance every row has to be accounted for. The quarantine table says which file, which row and which rules, so it can be fixed at the source. |
| Newest version wins, by the source's last-update time, and only if strictly newer | Extracts re-send rows and files can arrive late. A strict comparison makes re-runs change nothing and stops an old file from undoing a payment. |
| SCD type 2 for suppliers only | Invoices and journals carry their own dates. Supplier names and status change, and an audit asks who the supplier was when it was paid. |
| Streaming with the `availableNow` trigger | Each run processes only what is new and stops, with progress in a checkpoint. The same code works as a scheduled job on serverless compute or as a continuous stream. |
| Gold rebuilt in full each run | The data is small, so a rebuild is simplest and always matches silver. At scale these become materialized views, as in the pipeline version. |
| Set-level checks after gold, and errors fail the job | A row can't tell you that a journal doesn't balance or that a report doesn't tie back to its source. Failing the run means wrong numbers never reach a report quietly. |
| A schema per layer, and a masked view on gold | Access is granted by layer: analysts read gold, engineers write bronze and silver. The taxpayer ID is readable only by `finance_admins`. |
| Logic in a Python package, notebooks kept thin | The transformations run and are tested anywhere Spark runs, and the notebooks read as a runbook. |
| Both a notebook job and a declarative pipeline | The job shows each step explicitly (quarantine table, hand-written SCD2 `MERGE`). The pipeline does the same in far less code, with lineage and data quality metrics in its event log. Seeing both makes the trade-off concrete. |

## Repository layout

```
databricks.yml                  bundle: variables and the dev target
resources/finance_lakehouse.yml the job (5 tasks, serverless) and the declarative pipeline
notebooks/
  00_setup.py                   catalog, schemas, volumes, tables, primary keys, masked view
  01_bronze_ingest.py           Auto Loader -> bronze
  02_silver_transform.py        validate, quarantine, deduplicate, MERGE (SCD1 / SCD2)
  03_gold_aggregates.py         AP aging, trial balance, AP spend
  04_data_quality.py            checks, reconciliation, ops.dq_results
  05_land_sample_extract.py     drop the next day's sample files into the landing volume
pipelines/finance_lakehouse.sql the same flow as a Lakeflow declarative pipeline
src/finance_lakehouse/          config, bronze, silver, gold, quality, tables
data/landing/                   the three sample extracts
scripts/run_local.py            run everything locally on open-source Spark and Delta
scripts/make_sample_data.py     regenerate the sample data
tests/                          unit tests and an end-to-end test
```

## Run it on Databricks Free Edition

1. Sign up for [Databricks Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition).
2. In the workspace, choose **Workspace > Create > Git folder** and paste this repository's URL.
3. Open `notebooks/00_setup` and run all cells. It creates the `finance_lakehouse` catalog and lands the first extract. If your workspace doesn't let you create a catalog, set the `catalog` widget to `workspace` in every notebook.
4. Run `01_bronze_ingest`, `02_silver_transform`, `03_gold_aggregates` and `04_data_quality` in order.
5. Run `05_land_sample_extract` with `20261202`, then run 01 to 04 again. Repeat with `20261203`.

Things worth looking at after day 3: `silver.quarantine` (five rows and why), supplier `30005` in `silver.suppliers` (two versions), `gold.ap_aging`, and `ops.dq_results`.

**As a job and pipeline:** with the [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/) configured for your workspace, run `databricks bundle deploy -t dev`, then `databricks bundle run finance_lakehouse_job -t dev`. The deploy also creates the declarative pipeline, which writes to the `lakeflow` schema; run it from **Jobs & Pipelines**. Free Edition allows one active pipeline of each type.

## Run it locally

Needs Python 3.10+ and Java 17 or 21.

```bash
pip install -r requirements-dev.txt
python scripts/run_local.py      # lands the three days one by one and runs every layer
pytest                           # 11 tests, about two minutes
```

Locally, the open-source file stream stands in for Auto Loader and Spark's built-in catalog stands in for Unity Catalog; everything else is the same code. Output, shortened:

```
== extract 20261201: silver rows {'ap_invoices': 120, 'gl_journal_lines': 167, 'suppliers': 12}; warnings: none
== extract 20261202: silver rows {'ap_invoices': 145, 'gl_journal_lines': 230, 'suppliers': 12}; warnings: unposted_journals_out_of_balance=1, quarantined_rows=5
== extract 20261203: silver rows {'ap_invoices': 166, 'gl_journal_lines': 267, 'suppliers': 15}; warnings: invoices_with_unknown_supplier=1, quarantined_rows=5

|as_of_date|vendor_id|vendor_name           |currency_code|not_yet_due|days_1_30|days_31_60|total_open|
|2026-12-03|30008    |Harbor Light Utilities|USD          |53728.25   |63569.64 |0.00      |117297.89 |
|2026-12-03|30011    |Keystone Print        |USD          |78945.76   |0.00     |0.00      |78945.76  |
|2026-12-03|30004    |Driftwood Facilities  |USD          |74491.09   |0.00     |0.00      |74491.09  |

|check_name                      |severity|status|detail                                     |
|ap_aging_reconciles_to_silver   |error   |pass  |silver open 801260.81, gold aging 801260.81|
|trial_balance_nets_to_zero      |error   |pass  |                                           |
|invoices_with_unknown_supplier  |warn    |warn  |500170                                     |
|quarantined_rows                |warn    |warn  |gl_journal_lines: 1, ap_invoices: 4        |
```

The tests cover the validation rules, the newest-version-wins rule, SCD type 2 (including a late, older record), and an end-to-end run over all three days. Auto Loader, the Unity Catalog objects, the declarative pipeline and the bundle need a Databricks workspace.

## About

Written by Marius Sabau, data and enterprise architect. More at [mariussabau.com](https://mariussabau.com).

All data in this repository is fictional. Released under the [MIT License](LICENSE).
