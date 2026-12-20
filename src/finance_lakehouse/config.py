"""Names, paths and source contracts used by every notebook, the tests and the local runner."""
from dataclasses import dataclass, field


@dataclass(frozen=True)
class Source:
    """One landed extract: its folder, its bronze table and how each column maps to silver."""

    name: str                    # landing folder and table stem
    keys: tuple[str, ...]        # silver business key
    sequence_col: str            # orders versions of the same key (newest wins)
    columns: dict[str, tuple[str, str]] = field(default_factory=dict)  # source column -> (silver name, type)

    @property
    def bronze_table(self) -> str:
        return f"{self.name}_raw"


AP_INVOICES = Source(
    name="ap_invoices",
    keys=("invoice_id",),
    sequence_col="last_update_date",
    columns={
        "ApInvoicesInvoiceId": ("invoice_id", "bigint"),
        "ApInvoicesInvoiceNum": ("invoice_num", "string"),
        "ApInvoicesVendorId": ("vendor_id", "bigint"),
        "ApInvoicesOrgId": ("org_id", "int"),
        "ApInvoicesInvoiceTypeLookupCode": ("invoice_type", "string"),
        "ApInvoicesInvoiceAmount": ("invoice_amount", "decimal(18,2)"),
        "ApInvoicesAmountPaid": ("amount_paid", "decimal(18,2)"),
        "ApInvoicesInvoiceCurrencyCode": ("currency_code", "string"),
        "ApInvoicesInvoiceDate": ("invoice_date", "date"),
        "ApInvoicesDueDate": ("due_date", "date"),
        "ApInvoicesPaymentStatusFlag": ("payment_status_flag", "string"),
        "ApInvoicesCancelledDate": ("cancelled_date", "date"),
        "ApInvoicesLastUpdateDate": ("last_update_date", "timestamp"),
    },
)

GL_JOURNAL_LINES = Source(
    name="gl_journal_lines",
    keys=("je_header_id", "je_line_num"),
    sequence_col="last_update_date",
    columns={
        "JrnlLineJeHeaderId": ("je_header_id", "bigint"),
        "JrnlLineJeLineNum": ("je_line_num", "int"),
        "JrnlLineLedgerId": ("ledger_id", "int"),
        "JrnlLinePeriodName": ("period_name", "string"),
        "JrnlLineCompany": ("company", "string"),
        "JrnlLineCostCenter": ("cost_center", "string"),
        "JrnlLineAccount": ("account", "string"),
        "JrnlLineAccountedDr": ("accounted_dr", "decimal(18,2)"),
        "JrnlLineAccountedCr": ("accounted_cr", "decimal(18,2)"),
        "JrnlLineEffectiveDate": ("effective_date", "date"),
        "JrnlLineJeSource": ("je_source", "string"),
        "JrnlLineStatus": ("status", "string"),
        "JrnlLineLastUpdateDate": ("last_update_date", "timestamp"),
    },
)

SUPPLIERS = Source(
    name="suppliers",
    keys=("vendor_id",),
    sequence_col="last_update_date",
    columns={
        "SupplierVendorId": ("vendor_id", "bigint"),
        "SupplierSegment1": ("supplier_number", "string"),
        "SupplierVendorName": ("vendor_name", "string"),
        "SupplierVendorTypeLookupCode": ("vendor_type", "string"),
        "SupplierTaxpayerId": ("taxpayer_id", "string"),
        "SupplierEnabledFlag": ("enabled_flag", "string"),
        "SupplierCreationDate": ("creation_date", "date"),
        "SupplierLastUpdateDate": ("last_update_date", "timestamp"),
    },
)

SOURCES = (AP_INVOICES, GL_JOURNAL_LINES, SUPPLIERS)

# Supplier attributes whose change opens a new SCD type 2 version
SUPPLIER_TRACKED = ("supplier_number", "vendor_name", "vendor_type", "taxpayer_id", "enabled_flag")


@dataclass(frozen=True)
class Lakehouse:
    """Where things live. On Databricks only the catalog is set; locally the paths point at a folder."""

    catalog: str = "finance_lakehouse"
    landing_root: str | None = None
    checkpoint_root: str | None = None

    def table(self, schema: str, name: str) -> str:
        return f"{self.catalog}.{schema}.{name}"

    @property
    def landing(self) -> str:
        return self.landing_root or f"/Volumes/{self.catalog}/landing/raw/fusion"

    @property
    def checkpoints(self) -> str:
        return self.checkpoint_root or f"/Volumes/{self.catalog}/ops/checkpoints"
