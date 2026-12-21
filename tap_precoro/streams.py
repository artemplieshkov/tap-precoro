"""The tap's streams: everything is read from precoro-ms-integrations, not from Precoro.

Every stream but taxes reads ms' export queue, with the record Precoro's API gives:
- invoices, credit notes, purchase orders are there once ready for export (approval, reapproval,
  the connector coming back);
- suppliers, items, expenses are there once changed.
A record the job took (or this tenant's filters dropped) is not taken again until it changes in
Precoro. There is no bookmark: start_date, a reset state or fetch_unexported do not re-read anything.
Taxes: empty. The export ETLs that read it only turn it into TaxRates, which no target writes.

Each list stream yields the short record (`DOCUMENT_LIST_KEYS`) and keeps the full one for its
details stream, so the ETLs get the same two streams as before. This tenant's own filters (statuses,
approval_date, export conditions, supplier status...) are applied here, to what ms returns.
"""

import os
from typing import Iterable, Optional

from singer_sdk.streams import Stream

from tap_precoro import schemas
from tap_precoro.constants import (
    CREDIT_NOTE_LOGIC_TYPES,
    DEFAULT_CREDIT_NOTE_STATUSES,
    DEFAULT_STATUSES,
    DOCUMENT_LIST_KEYS,
    DOCUMENT_STATUSES,
    EXPENSE_ITEM_WRAPPED_KEYS,
    EXPENSE_WRAPPED_KEYS,
    INVOICE_DATE_KEYS,
    INVOICE_ITEM_MONOLITH_ONLY_KEYS,
    INVOICE_ITEM_RENAMED_KEYS,
    INVOICE_ITEM_WRAPPED_KEYS,
    INVOICE_MONOLITH_ONLY_KEYS,
    INVOICE_WRAPPED_KEYS,
    PURCHASE_ORDER_ITEM_WRAPPED_KEYS,
    PURCHASE_ORDER_WRAPPED_KEYS,
    INTEGRATION_STATUS_INTERNAL,
    INTEGRATION_STATUS_PROCESSING,
    INTEGRATION_STATUS_WAITING_FOR_CONNECTOR,
    MS_TAKE_LIMIT,
    NOT_EXPORTED_EXTERNAL_IDS,
    PROCESSING_ALLOWED_STATUSES,
    STATUS_CANCELED,
    SUPPLIER_CUSTOM_FIELD_VALUES_KEY,
    SUPPLIER_DETAIL_ONLY_KEYS,
    SUPPLIER_LIST_ONLY_KEYS,
    SUPPLIER_MONOLITH_ONLY_KEYS,
    SUPPLIER_STATUSES,
    SUPPLIER_WRAPPED_KEYS,
)
from tap_precoro.utils import (
    approved_before,
    parse_approval_date,
    parse_export_conditions,
    parse_status_names,
    unmatched_export_condition,
)
from tap_precoro.client import MsClient, fetch_account_setup


def waiting_or_canceled(record: dict) -> Optional[str]:
    if record.get("integrationStatus") == INTEGRATION_STATUS_WAITING_FOR_CONNECTOR:
        return "integrationStatus is 'Waiting for Connector' (8)"
    if record.get("status") == STATUS_CANCELED:
        return "status=8 (canceled)"
    return None


# --- base streams ----------------------------------------------------------------------------------

class PrecoroStream(Stream):
    primary_keys = ["id"]
    replication_key: Optional[str] = None

    @property
    def client(self) -> MsClient:
        return MsClient(self.config, self.logger)

    @property
    def full_records(self) -> dict:
        """Full records the list streams keep for their details streams, by (list stream, id)."""
        if not hasattr(self._tap, "_full_records"):
            self._tap._full_records = {}
        return self._tap._full_records


class DocumentListStream(PrecoroStream):
    """A list stream whose details stream gets the full record: `child_context_key` is the idn (the
    only key in the details stream's state), `record_id` finds the full record."""

    schema = schemas.DOCUMENT_LIST
    child_context_key = ""

    def keep_full_record(self, record: dict) -> dict:
        self.full_records[(self.name, record["id"])] = record
        return {key: record.get(key) for key in DOCUMENT_LIST_KEYS}

    def get_child_context(self, record: dict, context: Optional[dict]) -> dict:
        return {self.child_context_key: record["idn"], "record_id": record["id"]}


class DetailsStream(PrecoroStream):
    """The full record its list stream kept."""

    parent_stream_type = None
    state_partitioning_keys: list = []

    def get_records(self, context: Optional[dict]) -> Iterable[dict]:
        record = self.full_records.pop((self.parent_stream_type.name, context["record_id"]), None)
        if record is not None:
            yield record


class QueueStream(PrecoroStream):
    """Records taken from ms' export queue, without the ones this tenant's filters drop."""

    entity = ""

    def apply_catalog(self, catalog) -> None:
        super().apply_catalog(catalog)
        # catalogs saved before still say updateDate: the queue has no bookmark
        self.replication_key = None

    def skip_reason(self, record: dict) -> Optional[str]:
        return None

    def from_queue(self, record: dict) -> dict:
        """A taken record in the shape this tenant's filters read."""
        return record

    def to_record(self, record: dict) -> dict:
        """What the stream yields for a taken record."""
        return record

    def get_records(self, context: Optional[dict]) -> Iterable[dict]:
        client = self.client
        job_id = os.environ.get("JOB_ID")

        while True:
            records = client.take(self.entity, MS_TAKE_LIMIT, job_id)

            for record in records:
                record = self.from_queue(record)
                reason = self.skip_reason(record)
                if reason:
                    self.logger.info(f"{self.name} id {record.get('id')} skipped because {reason}")
                    continue

                yield self.to_record(record)

            if len(records) < MS_TAKE_LIMIT:
                break


class DocumentQueueStream(DocumentListStream, QueueStream):
    """Invoices, credit notes, purchase orders: this tenant's document filters."""

    # the old purchase order stream had no export conditions
    apply_export_conditions = True

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.export_conditions = parse_export_conditions(self.config) if self.apply_export_conditions else []
        self.approval_date = parse_approval_date(self.config, self.logger)

    def to_record(self, record: dict) -> dict:
        return self.keep_full_record(record)

    def skip_reason(self, record: dict) -> Optional[str]:
        """This tenant's filters, in the order the tap always applied them."""
        if record.get("externalId") in NOT_EXPORTED_EXTERNAL_IDS:
            return f"externalId='{record['externalId']}'"

        reason = self.document_skip_reason(record)
        if reason:
            return reason

        if approved_before(record, self.approval_date):
            return f"approvalDate {record.get('approvalDate')} is before approval_date"

        unmatched = unmatched_export_condition(record, self.export_conditions)
        if unmatched is not None:
            return f"it didn't match export condition with id {unmatched}"

        return None

    def document_skip_reason(self, record: dict) -> Optional[str]:
        """This document type's own filters."""
        return None

    @staticmethod
    def public_line(item: dict) -> dict:
        """The public API sent a service line without a price, ordered 1 and its total in netTotal."""
        if item.get("isServiceItem"):
            return {**{key: value for key, value in item.items() if key != "price"}, "ordered": 1}
        return {key: value for key, value in item.items() if key not in ("netTotal", "isServiceItem")}


# --- invoices, credit notes, purchase orders -------------------------------------------------------

class InvoiceQueueStream(DocumentQueueStream):
    """Invoices and credit notes: the monolith's invoice record, in the public API's shape."""

    def from_queue(self, record: dict) -> dict:
        record = {
            **record,
            **{key: self.public_date(record[key]) for key in INVOICE_DATE_KEYS if record.get(key)},
            "items": [self.public_item(item) for item in record.get("items") or []],
        }
        if (record.get("supplier") or {}).get("id") is not None:
            record["supplier"] = SuppliersStream.public_supplier(record["supplier"])
        record.update({key: {"data": record.get(key) or []} for key in INVOICE_WRAPPED_KEYS})
        return {key: value for key, value in record.items() if key not in INVOICE_MONOLITH_ONLY_KEYS}

    @staticmethod
    def public_item(item: dict) -> dict:
        item = {**item, **{public: item.get(own) or [] for own, public in INVOICE_ITEM_RENAMED_KEYS.items()}}
        item.update({key: {"data": item.get(key) or []} for key in INVOICE_ITEM_WRAPPED_KEYS})
        dropped = INVOICE_ITEM_MONOLITH_ONLY_KEYS | INVOICE_ITEM_RENAMED_KEYS.keys()
        return DocumentQueueStream.public_line({key: value for key, value in item.items() if key not in dropped})

    @staticmethod
    def public_date(value: str) -> str:
        """The monolith sends a date, the public API sent an ATOM date time."""
        return f"{value}T00:00:00+00:00" if len(value) == 10 else value


class InvoicesStream(InvoiceQueueStream):
    name = "invoices"
    entity = "invoices"
    child_context_key = "invoice_id"

    def document_skip_reason(self, record: dict) -> Optional[str]:
        reason = waiting_or_canceled(record)
        if reason:
            return reason

        # GET invoices returned credit notes too; they have their own queue now, kept as a guard
        if record.get("logicType") in CREDIT_NOTE_LOGIC_TYPES:
            return f"logicType={record.get('logicType')} (credit note)"

        parent_idn = (record.get("parentData") or {}).get("idn")
        if parent_idn:
            return f"parentData.idn: '{parent_idn}'"

        if record.get("integrationStatus") == INTEGRATION_STATUS_INTERNAL:
            return "integrationStatus=3 (internal)"

        # the Processing pass ran on every job, next to the status filter of the incremental one
        if (
            record.get("integrationStatus") == INTEGRATION_STATUS_PROCESSING
            and record.get("status") in PROCESSING_ALLOWED_STATUSES
        ):
            return None

        if self.config.get("all_invoices"):
            return None

        statuses = parse_status_names(self.config.get("statuses"), DOCUMENT_STATUSES) or DEFAULT_STATUSES
        if record.get("status") in statuses:
            return None
        return f"status={record.get('status')} is not in statuses"


class InvoiceDetailsStream(DetailsStream):
    name = "invoices_details"
    schema = schemas.INVOICE_DETAILS
    parent_stream_type = InvoicesStream
    state_partitioning_keys = ["invoice_id"]


class CreditNotesStream(InvoiceQueueStream):
    name = "credit_notes"
    entity = "credit_notes"
    child_context_key = "credit_note_id"

    def document_skip_reason(self, record: dict) -> Optional[str]:
        reason = waiting_or_canceled(record)
        if reason:
            return reason

        # every pass of the old stream asked only for credit notes in Processing: once the result
        # is written back they are not exported again (an update would create a second one)
        if record.get("integrationStatus") != INTEGRATION_STATUS_PROCESSING:
            return f"integrationStatus={record.get('integrationStatus')} is not Processing (7)"

        statuses = parse_status_names(
            self.config.get("credit_note_statuses") or DEFAULT_CREDIT_NOTE_STATUSES, DOCUMENT_STATUSES,
        )
        # the old Processing pass dropped the status filter: kept only to report what it would have said
        if statuses and record.get("status") not in statuses:
            self.logger.info(
                f"credit_notes id {record.get('id')} has status={record.get('status')} outside "
                f"credit_note_statuses, exported as it is in Processing"
            )
        return None


class CreditNoteDetailsStream(DetailsStream):
    name = "credit_notes_details"
    schema = schemas.CREDIT_NOTE_DETAILS
    parent_stream_type = CreditNotesStream
    state_partitioning_keys = ["credit_note_id"]


class PurchaseOrdersStream(DocumentQueueStream):
    name = "purchase_orders"
    entity = "purchase_orders"
    child_context_key = "purchase_order_id"
    apply_export_conditions = False

    def document_skip_reason(self, record: dict) -> Optional[str]:
        if self.config.get("all_invoices"):
            return None

        statuses = parse_status_names(self.config.get("po_statuses"), DOCUMENT_STATUSES) or DEFAULT_STATUSES
        if record.get("status") in statuses:
            return None
        return f"status={record.get('status')} is not in po_statuses"

    def from_queue(self, record: dict) -> dict:
        """The monolith's purchase order record, in the public API's shape."""
        record = {
            **record,
            "items": [
                self.public_line({**item, **{key: {"data": item.get(key) or []} for key in PURCHASE_ORDER_ITEM_WRAPPED_KEYS}})
                for item in record.get("items") or []
            ],
        }
        if (record.get("supplier") or {}).get("id") is not None:
            record["supplier"] = SuppliersStream.public_supplier(record["supplier"])
        record.update({key: {"data": record.get(key) or []} for key in PURCHASE_ORDER_WRAPPED_KEYS})
        return record


class PurchaseOrderDetailsStream(DetailsStream):
    name = "purchase_orders_details"
    schema = schemas.PURCHASE_ORDER_DETAILS
    parent_stream_type = PurchaseOrdersStream
    state_partitioning_keys = ["purchase_order_id"]


# --- suppliers, items, expenses, taxes -------------------------------------------------------------

class SuppliersStream(QueueStream):
    """Changed enabled suppliers in this tenant's supplier_status. The record has the shape of the public
    GET suppliers/{id} when AccountSetup is on or fetch_supplier_details is set, else the shape of the
    public GET suppliers."""

    name = "suppliers"
    entity = "suppliers"
    schema = schemas.SUPPLIERS

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.account_setup = bool((self.config.get("AccountSetup") or {}).get("enabled"))
        # AccountSetup needs supplierLegalEntities, which only GET suppliers/{id} had
        self.detail_records = self.account_setup or bool(self.config.get("fetch_supplier_details", False))
        self.statuses = parse_status_names(self.config.get("supplier_status"), SUPPLIER_STATUSES)

    def skip_reason(self, record: dict) -> Optional[str]:
        if record.get("enable") is not True:
            return "it is disabled"
        if self.statuses and record.get("status") not in self.statuses:
            return f"status={record.get('status')} is not in supplier_status"
        return None

    def to_record(self, record: dict) -> dict:
        """The monolith's supplier in the shape of the public API's, which the export ETLs read."""
        dropped = SUPPLIER_LIST_ONLY_KEYS if self.detail_records else SUPPLIER_DETAIL_ONLY_KEYS
        return {key: value for key, value in self.public_supplier(record).items() if key not in dropped}

    @staticmethod
    def public_supplier(record: dict) -> dict:
        custom_field_values = {"data": record.get(SUPPLIER_CUSTOM_FIELD_VALUES_KEY) or []}
        record = {
            **record,
            **{key: {"data": record.get(key) or []} for key in SUPPLIER_WRAPPED_KEYS},
            "dataSupplierCustomFields": custom_field_values,
            "supplierCustomFieldOptionValues": custom_field_values,
        }
        return {key: value for key, value in record.items() if key not in SUPPLIER_MONOLITH_ONLY_KEYS}

    def post_process(self, row: dict, context: Optional[dict] = None) -> Optional[dict]:
        if self.account_setup and row.get("externalId"):
            account_setup_data = fetch_account_setup(self.config, row["externalId"], self.logger)
            if account_setup_data:
                row["accountSetupData"] = account_setup_data
        return row


class ItemsStream(QueueStream):
    name = "items"
    entity = "items"
    schema = schemas.ITEMS

    def from_queue(self, record: dict) -> dict:
        return {**record, "dataItemCustomFields": {"data": record.get("dataItemCustomFields") or []}}


class ExpensesStream(DocumentListStream, QueueStream):
    """Changed expenses in this tenant's statuses (approved by default), approved on or after
    approval_date."""

    name = "expenses"
    entity = "expenses"
    child_context_key = "expense_idn"

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.approval_date = parse_approval_date(self.config, self.logger)
        self.statuses = (
            None if self.config.get("all_invoices")
            else parse_status_names(self.config.get("statuses"), DOCUMENT_STATUSES) or DEFAULT_STATUSES
        )

    def to_record(self, record: dict) -> dict:
        return self.keep_full_record(record)

    def from_queue(self, record: dict) -> dict:
        """The monolith's expense record, in the public API's shape."""
        record = {
            **record,
            "items": [
                {**item, **{key: {"data": item.get(key) or []} for key in EXPENSE_ITEM_WRAPPED_KEYS}}
                for item in record.get("items") or []
            ],
        }
        record.update({key: {"data": record.get(key) or []} for key in EXPENSE_WRAPPED_KEYS})
        return record

    def skip_reason(self, record: dict) -> Optional[str]:
        if self.statuses is not None and record.get("status") not in self.statuses:
            return f"status={record.get('status')} is not in statuses"

        if approved_before(record, self.approval_date):
            return f"approvalDate {record.get('approvalDate')} is before approval_date"

        return None


class ExpensesDetailsStream(DetailsStream):
    name = "expenses_details"
    schema = schemas.EXPENSE_DETAILS
    parent_stream_type = ExpensesStream
    state_partitioning_keys = ["expense_idn"]


class TaxesStream(PrecoroStream):
    """Empty: nothing reaches an ERP from the tax list."""

    name = "taxes"
    schema = schemas.TAXES

    def get_records(self, context: Optional[dict]) -> Iterable[dict]:
        return iter(())


# every stream of the tap
STREAM_TYPES = [
    TaxesStream,
    InvoicesStream,
    InvoiceDetailsStream,
    PurchaseOrdersStream,
    PurchaseOrderDetailsStream,
    SuppliersStream,
    ItemsStream,
    ExpensesStream,
    ExpensesDetailsStream,
    CreditNotesStream,
    CreditNoteDetailsStream,
]
