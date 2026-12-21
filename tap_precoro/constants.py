"""Precoro values and tap settings used by more than one stream."""

# --- Precoro document status (invoices, credit notes, purchase orders, expenses) -------------------

# by the names tenant configs use in statuses / credit_note_statuses / po_statuses
DOCUMENT_STATUSES = {
    "open": 0,
    "pending": 1,
    "approved": 2,
    "denied": 3,
    "partly_paid": 4,
    "paid": 5,
    "awaiting_confirmation": 6,
    "on_revise": 7,
    "canceled": 8,
    "pending_receipt": 9,
    "approval_review": 10,
    "closed": 11,
}
STATUS_APPROVED = DOCUMENT_STATUSES["approved"]
STATUS_CANCELED = DOCUMENT_STATUSES["canceled"]

# statuses / po_statuses not set: approved only
DEFAULT_STATUSES = {STATUS_APPROVED}

# Credit notes are never left approved: Precoro marks them paid / partly paid on approval
DEFAULT_CREDIT_NOTE_STATUSES = "partly_paid,paid"

# an invoice in Processing is exported in these statuses whatever `statuses` says (approved,
# partly paid, paid)
PROCESSING_ALLOWED_STATUSES = {
    DOCUMENT_STATUSES["approved"],
    DOCUMENT_STATUSES["partly_paid"],
    DOCUMENT_STATUSES["paid"],
}

# --- Precoro integrationStatus (a different field from status, the numbers overlap) ----------------

# internal document, never sent to the ERP
INTEGRATION_STATUS_INTERNAL = 3
# waiting to be exported
INTEGRATION_STATUS_PROCESSING = 7
# waiting for a disabled / offline connector: sent when the connector is back
INTEGRATION_STATUS_WAITING_FOR_CONNECTOR = 8

# --- other Precoro values -------------------------------------------------------------------------

# invoice logicType of a credit note (from an invoice, from scratch): exported by credit_notes
CREDIT_NOTE_LOGIC_TYPES = {1, 5}

# externalId markers for "never export" (Precoro's historical, our ETLs' internal)
NOT_EXPORTED_EXTERNAL_IDS = {"historical", "internal"}

# supplier status, by the names tenant configs use in supplier_status
SUPPLIER_STATUSES = {"approved": 2, "pending": 1, "rejected": 3}

# the monolith sends these lists flat, the public API wrapped them in {"data": [...]}, as the ETLs read them
SUPPLIER_WRAPPED_KEYS = ("contacts", "paymentTerms", "supplierLegalEntities", "attachments")
# its custom field values, which GET suppliers called dataSupplierCustomFields and GET suppliers/{id}
# supplierCustomFieldOptionValues
SUPPLIER_CUSTOM_FIELD_VALUES_KEY = "customFieldValues"
# the monolith's own keys the public API did not have
SUPPLIER_MONOLITH_ONLY_KEYS = {"zip", "legalEntities", "paymentTermIds", SUPPLIER_CUSTOM_FIELD_VALUES_KEY}

# GET suppliers/{id} has these, GET suppliers does not (SupplierRestController::$singleIncludes and
# what getSupplierAction adds)
SUPPLIER_DETAIL_ONLY_KEYS = {
    "contacts",
    "marketContacts",
    "attachments",
    "marketAttachments",
    "propsVisibility",
    "supplierRegistrations",
    "supplierCustomFieldOptionValues",
    "supplierToleranceLimitsSetup",
    "approvalInfo",
    "showApprovalReviewers",
    "supplierLegalEntities",
    "availableDeliveryOptions",
    "approvalFlow",
    "supplierTaxDefaultOptions",
    "supplierICFDefaultOptions",
    "supplierDCFDefaultOptions",
}
# and GET suppliers has this one GET suppliers/{id} does not
SUPPLIER_LIST_ONLY_KEYS = {"dataSupplierCustomFields"}

# --- tap settings ---------------------------------------------------------------------------------

# the record a document list stream yields (its details stream has the full one)
DOCUMENT_LIST_KEYS = ("id", "idn", "status", "updateDate", "statusString")

# invoices and credit notes: the monolith's record (Microsoft's, with the public API's keys added) in
# the shape of the public API's
INVOICE_WRAPPED_KEYS = ("items", "taxes", "attachments", "dataDocumentCustomFields")
INVOICE_ITEM_WRAPPED_KEYS = ("taxes", "discounts", "dataItemCustomFields")
# the public API's key: the monolith's full list (its own key is Microsoft's shorter one)
INVOICE_ITEM_RENAMED_KEYS = {"allTaxes": "taxes", "allDiscounts": "discounts"}
INVOICE_DATE_KEYS = ("requiredDate", "issueDate", "createDate")
INVOICE_MONOLITH_ONLY_KEYS = {
    "description", "supplierId", "legalEntityId", "paymentTermId", "locationId", "documentLink",
    "documentCustomFields", "purchaseOrderIdns", "attachmentIds",
}
INVOICE_ITEM_MONOLITH_ONLY_KEYS = {"itemId", "itemCustomFields"}
PURCHASE_ORDER_WRAPPED_KEYS = ("items", "taxes", "attachments", "dataDocumentCustomFields")
PURCHASE_ORDER_ITEM_WRAPPED_KEYS = ("taxes", "discounts", "dataItemCustomFields")

EXPENSE_WRAPPED_KEYS = ("items", "taxes", "attachments", "dataDocumentCustomFields")
EXPENSE_ITEM_WRAPPED_KEYS = ("taxes", "discounts", "dataItemCustomFields")

# --- precoro-ms-integrations ----------------------------------------------------------------------

MS_TIMEOUT_SECONDS = 60
MS_MAX_TRIES = 6
# records taken from the export queue per request
MS_TAKE_LIMIT = 100

ACCOUNT_SETUP_TIMEOUT_SECONDS = 10
