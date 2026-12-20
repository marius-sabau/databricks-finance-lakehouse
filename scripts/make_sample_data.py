"""Generate the fictional sample extracts in data/landing/.

Three daily extracts (2026-12-01, -02, -03) for three sources, shaped like
Oracle Fusion BI Cloud Connector (BICC) CSV extracts: AP invoice headers,
GL journal lines and suppliers. Every company, supplier, amount and ID is made up.

Each later extract carries the things real incremental extracts carry, so the
pipeline has something to handle:
  - new records and updates to existing ones (payments, a supplier rename)
  - rows re-sent unchanged from an earlier extract
  - a late-arriving update that is older than what is already loaded
  - rows that fail validation (missing supplier, bad currency, unparseable amount)
  - an unposted journal that does not balance, corrected and posted the next day

Run:  python scripts/make_sample_data.py     (output is deterministic)
"""
import csv
import random
from datetime import date, datetime, timedelta
from pathlib import Path

OUT = Path(__file__).resolve().parent.parent / "data" / "landing"
rng = random.Random(2026)

AP_COLS = [
    "ApInvoicesInvoiceId", "ApInvoicesInvoiceNum", "ApInvoicesVendorId", "ApInvoicesOrgId",
    "ApInvoicesInvoiceTypeLookupCode", "ApInvoicesInvoiceAmount", "ApInvoicesAmountPaid",
    "ApInvoicesInvoiceCurrencyCode", "ApInvoicesInvoiceDate", "ApInvoicesDueDate",
    "ApInvoicesPaymentStatusFlag", "ApInvoicesCancelledDate", "ApInvoicesLastUpdateDate",
]
GL_COLS = [
    "JrnlLineJeHeaderId", "JrnlLineJeLineNum", "JrnlLineLedgerId", "JrnlLinePeriodName",
    "JrnlLineCompany", "JrnlLineCostCenter", "JrnlLineAccount", "JrnlLineAccountedDr",
    "JrnlLineAccountedCr", "JrnlLineEffectiveDate", "JrnlLineJeSource", "JrnlLineStatus",
    "JrnlLineLastUpdateDate",
]
SUP_COLS = [
    "SupplierVendorId", "SupplierSegment1", "SupplierVendorName", "SupplierVendorTypeLookupCode",
    "SupplierTaxpayerId", "SupplierEnabledFlag", "SupplierCreationDate", "SupplierLastUpdateDate",
]

SUPPLIER_NAMES = [
    ("Alder Office Supply", "SUPPLIER"), ("Bluefin Freight", "SUPPLIER"),
    ("Cedar Ridge Consulting", "CONTRACTOR"), ("Driftwood Facilities", "CONTRACTOR"),
    ("Ember Software", "SUPPLIER"), ("Fairway Catering", "SUPPLIER"),
    ("Granite Data Centers", "SUPPLIER"), ("Harbor Light Utilities", "UTILITY"),
    ("Ironleaf Legal", "CONTRACTOR"), ("Juniper Travel", "SUPPLIER"),
    ("Keystone Print", "SUPPLIER"), ("Lumen Marketing", "CONTRACTOR"),
]
# org 101 = US operations (USD), org 201 = EU operations (EUR)
ORGS = {101: "USD", 201: "EUR"}
LEDGERS = {1: ("01", "USD"), 2: ("02", "EUR")}
EXPENSE_ACCOUNTS = ["6100", "6200", "6300", "6400"]


def ts(d: date, hour: int, minute: int = 0) -> str:
    return datetime(d.year, d.month, d.day, hour, minute).strftime("%Y-%m-%d %H:%M:%S")


def money(x: float) -> str:
    return f"{x:.2f}"


def period(d: date) -> str:
    return d.strftime("%b-%y")  # e.g. Nov-26, the Fusion period name format


# ---------------------------------------------------------------- suppliers
def make_suppliers():
    rows = []
    for i, (name, vtype) in enumerate(SUPPLIER_NAMES):
        created = date(2019 + i % 6, 1 + i % 12, 3 + i)
        rows.append({
            "SupplierVendorId": 30001 + i, "SupplierSegment1": f"SUP-{1001 + i}",
            "SupplierVendorName": name, "SupplierVendorTypeLookupCode": vtype,
            "SupplierTaxpayerId": f"TIN-90{rng.randint(1000, 9999)}", "SupplierEnabledFlag": "Y",
            "SupplierCreationDate": created.isoformat(),
            "SupplierLastUpdateDate": ts(date(2026, 11, rng.randint(1, 28)), 9),
        })
    return rows


# ---------------------------------------------------------------- AP invoices
def new_invoice(inv_id, start: date, end: date, as_of: date):
    org = 101 if rng.random() < 0.8 else 201
    inv_date = start + timedelta(days=rng.randint(0, (end - start).days))
    is_credit = rng.random() < 0.06
    amount = round(rng.uniform(150, 25000), 2) * (-0.3 if is_credit else 1)
    age = (as_of - inv_date).days
    status, paid = "N", 0.0
    if not is_credit and age > 45 and rng.random() < 0.8:
        status, paid = "Y", amount
    elif not is_credit and age > 20 and rng.random() < 0.25:
        status, paid = "P", round(amount * rng.choice([0.25, 0.5]), 2)
    cancelled = ""
    if rng.random() < 0.02:
        cancelled, status, paid = (inv_date + timedelta(days=3)).isoformat(), "N", 0.0
    updated = min(inv_date + timedelta(days=rng.randint(0, 40)), as_of - timedelta(days=1))
    return {
        "ApInvoicesInvoiceId": inv_id, "ApInvoicesInvoiceNum": f"INV-{inv_id - 400000:06d}",
        "ApInvoicesVendorId": 30001 + rng.randrange(len(SUPPLIER_NAMES)), "ApInvoicesOrgId": org,
        "ApInvoicesInvoiceTypeLookupCode": "CREDIT" if is_credit else "STANDARD",
        "ApInvoicesInvoiceAmount": money(amount), "ApInvoicesAmountPaid": money(paid),
        "ApInvoicesInvoiceCurrencyCode": ORGS[org], "ApInvoicesInvoiceDate": inv_date.isoformat(),
        "ApInvoicesDueDate": (inv_date + timedelta(days=30)).isoformat(),
        "ApInvoicesPaymentStatusFlag": status, "ApInvoicesCancelledDate": cancelled,
        "ApInvoicesLastUpdateDate": ts(max(updated, inv_date), rng.randint(8, 18), rng.randint(0, 59)),
    }


def pay(row, on: date, full=True):
    r = dict(row)
    amount = float(r["ApInvoicesInvoiceAmount"])
    r["ApInvoicesAmountPaid"] = money(amount if full else round(amount / 2, 2))
    r["ApInvoicesPaymentStatusFlag"] = "Y" if full else "P"
    r["ApInvoicesLastUpdateDate"] = ts(on, rng.randint(8, 18), rng.randint(0, 59))
    return r


def open_standard(rows):
    return [r for r in rows if r["ApInvoicesPaymentStatusFlag"] == "N"
            and r["ApInvoicesInvoiceTypeLookupCode"] == "STANDARD" and not r["ApInvoicesCancelledDate"]]


# ---------------------------------------------------------------- GL journals
def journal(je_id, ledger, eff: date, updated: date, status="P", unbalanced=False):
    company, _ = LEDGERS[ledger]
    total = round(rng.uniform(500, 40000), 2)
    n_debits = rng.choice([1, 1, 2, 3])
    splits = [round(total / n_debits, 2)] * n_debits
    splits[-1] = round(total - sum(splits[:-1]), 2)
    source = rng.choice(["Payables", "Payables", "Manual", "Spreadsheet"])
    lines = []
    for i, amt in enumerate(splits, start=1):
        lines.append((i, rng.choice(EXPENSE_ACCOUNTS), amt, None))
    credit = total + (125.00 if unbalanced else 0)
    lines.append((len(splits) + 1, "2000" if source == "Payables" else "1000", None, round(credit, 2)))
    return [{
        "JrnlLineJeHeaderId": je_id, "JrnlLineJeLineNum": n, "JrnlLineLedgerId": ledger,
        "JrnlLinePeriodName": period(eff), "JrnlLineCompany": company,
        "JrnlLineCostCenter": rng.choice(["100", "200", "300"]), "JrnlLineAccount": acct,
        "JrnlLineAccountedDr": money(dr) if dr is not None else "",
        "JrnlLineAccountedCr": money(cr) if cr is not None else "",
        "JrnlLineEffectiveDate": eff.isoformat(), "JrnlLineJeSource": source, "JrnlLineStatus": status,
        "JrnlLineLastUpdateDate": ts(updated, rng.randint(8, 20), rng.randint(0, 59)),
    } for n, acct, dr, cr in lines]


def journals(first_id, count, start: date, end: date, updated: date):
    out, je = [], first_id
    for _ in range(count):
        eff = start + timedelta(days=rng.randint(0, (end - start).days))
        out += journal(je, rng.choice([1, 1, 2]), eff, min(max(eff, start), updated))
        je += 1
    return out, je


def write(source, day: date, cols, rows):
    folder = OUT / source
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{source}_{day:%Y%m%d}.csv"
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols, lineterminator="\n")
        w.writeheader()
        w.writerows(rows)
    print(f"{path.relative_to(OUT.parent.parent)}: {len(rows)} rows")


def main():
    d1, d2, d3 = date(2026, 12, 1), date(2026, 12, 2), date(2026, 12, 3)

    # ---- day 1: initial extract
    suppliers = make_suppliers()
    invoices = [new_invoice(500001 + i, date(2026, 8, 20), date(2026, 11, 28), d1) for i in range(120)]
    gl1, next_je = journals(700001, 60, date(2026, 10, 1), date(2026, 11, 30), d1 - timedelta(days=1))
    write("suppliers", d1, SUP_COLS, suppliers)
    write("ap_invoices", d1, AP_COLS, invoices)
    write("gl_journal_lines", d1, GL_COLS, gl1)

    # ---- day 2: new invoices, payments, re-sent rows, bad rows, an unbalanced unposted journal
    new2 = [new_invoice(500121 + i, date(2026, 11, 25), date(2026, 12, 1), d2) for i in range(25)]
    paid2 = [pay(r, d2, full=rng.random() < 0.7) for r in rng.sample(open_standard(invoices), 15)]
    resent = rng.sample(invoices, 5)
    bad = [dict(new_invoice(500146 + i, date(2026, 11, 28), date(2026, 12, 1), d2)) for i in range(4)]
    bad[0]["ApInvoicesVendorId"] = ""                       # missing supplier
    bad[1]["ApInvoicesInvoiceCurrencyCode"] = "XXX"         # unknown currency
    bad[2]["ApInvoicesInvoiceAmount"] = "N/A"               # unparseable amount
    bad[3]["ApInvoicesInvoiceTypeLookupCode"] = "STANDARD"  # standard invoice with a negative amount
    bad[3]["ApInvoicesInvoiceAmount"] = "-980.00"
    write("ap_invoices", d2, AP_COLS, new2 + paid2 + resent + bad)

    gl2, next_je = journals(next_je, 20, date(2026, 12, 1), date(2026, 12, 2), d2)
    unposted = journal(next_je, 1, d2, d2, status="U", unbalanced=True)
    unposted_id = next_je
    next_je += 1
    dup_lines = rng.sample(gl1, 2)
    bad_line = dict(gl2[0], JrnlLineJeLineNum=99, JrnlLineAccountedDr="", JrnlLineAccountedCr="")
    write("gl_journal_lines", d2, GL_COLS, gl2 + unposted + dup_lines + [bad_line])

    # ---- day 3: more new and paid invoices, a late-arriving stale update, supplier changes
    all_so_far = invoices + new2
    paid_ids = {r["ApInvoicesInvoiceId"] for r in paid2}
    new3 = [new_invoice(500150 + i, date(2026, 11, 30), date(2026, 12, 2), d3) for i in range(20)]
    paid3 = [pay(r, d3) for r in rng.sample([r for r in open_standard(all_so_far)
                                              if r["ApInvoicesInvoiceId"] not in paid_ids], 10)]
    # an update captured before the day-2 payment, arriving late: must not overwrite the payment
    stale = dict(paid2[0], ApInvoicesPaymentStatusFlag="N", ApInvoicesAmountPaid="0.00",
                 ApInvoicesLastUpdateDate=ts(d2, 6, 0))
    unknown_supplier = new_invoice(500170, date(2026, 12, 1), date(2026, 12, 2), d3)
    unknown_supplier["ApInvoicesVendorId"] = 39999          # supplier not in the supplier extract
    write("ap_invoices", d3, AP_COLS, new3 + paid3 + [stale, unknown_supplier])

    gl3, next_je = journals(next_je, 15, date(2026, 12, 1), date(2026, 12, 3), d3)
    fixed = []
    for line in unposted:                                   # corrected and posted the next day
        r = dict(line, JrnlLineStatus="P", JrnlLineLastUpdateDate=ts(d3, 10, 5))
        if r["JrnlLineAccountedCr"]:
            debit_total = sum(float(x["JrnlLineAccountedDr"]) for x in unposted if x["JrnlLineAccountedDr"])
            r["JrnlLineAccountedCr"] = money(debit_total)
        fixed.append(r)
    write("gl_journal_lines", d3, GL_COLS, gl3 + fixed)

    s = {r["SupplierVendorId"]: r for r in suppliers}
    renamed = dict(s[30005], SupplierVendorName="Ember Software Ltd", SupplierLastUpdateDate=ts(d3, 9, 30))
    disabled = dict(s[30011], SupplierEnabledFlag="N", SupplierLastUpdateDate=ts(d3, 11, 0))
    late = dict(s[30002], SupplierVendorName="Bluefin Freight (old name)",
                SupplierLastUpdateDate=ts(date(2026, 10, 1), 9))  # older than what is loaded: ignored
    new_sup = {"SupplierVendorId": 30013, "SupplierSegment1": "SUP-1013",
               "SupplierVendorName": "Moss & Pine Landscaping", "SupplierVendorTypeLookupCode": "CONTRACTOR",
               "SupplierTaxpayerId": "TIN-904417", "SupplierEnabledFlag": "Y",
               "SupplierCreationDate": d3.isoformat(), "SupplierLastUpdateDate": ts(d3, 14, 0)}
    write("suppliers", d3, SUP_COLS, [renamed, disabled, late, new_sup])
    print(f"unposted, unbalanced journal on day 2: {unposted_id}")


if __name__ == "__main__":
    main()
