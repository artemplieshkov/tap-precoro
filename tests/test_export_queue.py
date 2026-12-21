import hashlib
import hmac
import io
import json
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

from tap_precoro.constants import MS_TAKE_LIMIT
from tap_precoro.client import MsClient
from tap_precoro.streams import (
    CreditNotesStream,
    ExpensesStream,
    InvoiceDetailsStream,
    InvoicesStream,
    PurchaseOrdersStream,
)
from tap_precoro.tap import TapPrecoro

CONFIG = {
    "url": "https://gateway.precorino.com/integrations",
    "companyId": 7,
    "secret": "shared-secret",
}


def invoice(id_, **fields):
    record = {
        "id": id_,
        "idn": str(id_ + 1000),
        "status": 2,
        "statusString": "Approved",
        "updateDate": "2026-12-09T10:00:00+00:00",
        "approvalDate": "2026-12-09T09:00:00+00:00",
        "integrationStatus": 7,
        "logicType": 0,
        "externalId": None,
        "parentData": None,
        "items": [{"id": 1}],
        "dataDocumentCustomFields": [],
    }
    record.update(fields)
    return record


def skip_reason(stream, native):
    return stream.skip_reason(stream.from_queue(native))


class FakeMs:
    def __init__(self, pages):
        self.pages = list(pages)
        self.methods = []

    def request(self, method, path, params=None, payload=None):
        self.methods.append(method)
        return {"records": self.pages.pop(0) if self.pages else []}


def run_tap(config, ms):
    out = io.StringIO()
    tap = TapPrecoro(config=config)
    # only the queue stream (its details child syncs with it)
    with patch.object(MsClient, "request", side_effect=ms.request), redirect_stdout(out):
        tap.streams["invoices"].sync()
    messages = [json.loads(line) for line in out.getvalue().splitlines() if line.startswith("{")]
    # the full records stay out of the state: only the idn partitions
    for message in messages:
        if message["type"] == "STATE":
            assert "items" not in json.dumps(message), message
    return [m for m in messages if m["type"] == "RECORD"]


class ExportQueueTest(unittest.TestCase):
    def test_document_streams_read_ms(self):
        streams = {s.name: type(s) for s in TapPrecoro(config=CONFIG).discover_streams()}

        self.assertIs(streams["invoices"], InvoicesStream)
        self.assertIs(streams["invoices_details"], InvoiceDetailsStream)

    def test_taken_invoices_reach_both_streams_and_filtered_ones_are_only_dropped(self):
        ms = FakeMs([[
            invoice(10),
            invoice(11, status=1, integrationStatus=0),
            invoice(12, parentData={"idn": "99"}),
        ]])

        records = run_tap(CONFIG, ms)

        by_stream = {}
        for message in records:
            by_stream.setdefault(message["stream"], []).append(message["record"])
        self.assertEqual([r["id"] for r in by_stream["invoices"]], [10])
        self.assertEqual(by_stream["invoices"][0], {
            "id": 10, "idn": "1010", "status": 2, "updateDate": "2026-12-09T10:00:00+00:00", "statusString": "Approved",
        })
        self.assertEqual(
            by_stream["invoices_details"][0]["items"],
            {"data": [{"id": 1, "taxes": {"data": []}, "discounts": {"data": []}, "dataItemCustomFields": {"data": []}}]},
        )
        self.assertNotIn("credit_notes", by_stream)

        self.assertEqual(set(ms.methods), {"GET"})

    def test_partly_paid_invoice_still_in_processing_is_exported(self):
        stream = InvoicesStream(tap=TapPrecoro(config=CONFIG))

        self.assertIsNone(skip_reason(stream, invoice(1, status=4, integrationStatus=7)))
        self.assertIsNotNone(skip_reason(stream, invoice(1, status=4, integrationStatus=0)))

    def test_tenant_filters(self):
        config = {
            **CONFIG,
            "statuses": "approved,paid",
            "approval_date": "2026-12-01",
            "export_condition": [{"id": 5, "value": "Yes"}],
        }
        stream = InvoicesStream(tap=TapPrecoro(config=config))
        dcf = [{"documentCustomField": {"id": 5}, "value": "Yes"}]

        self.assertIsNone(skip_reason(stream, invoice(1, status=5, integrationStatus=0, dataDocumentCustomFields=dcf)))
        self.assertIn("export condition with id 5", skip_reason(stream, invoice(1)))
        self.assertIn("approval_date", skip_reason(stream, invoice(1, approvalDate="2026-11-01T00:00:00+00:00", dataDocumentCustomFields=dcf)))
        self.assertIn("canceled", skip_reason(stream, invoice(1, status=8)))
        self.assertIn("internal", skip_reason(stream, invoice(1, integrationStatus=3)))
        self.assertIn("parentData", skip_reason(stream, invoice(1, parentData={"idn": "99"})))

    def test_credit_notes_are_only_exported_from_processing(self):
        stream = CreditNotesStream(tap=TapPrecoro(config=CONFIG))

        self.assertIsNone(skip_reason(stream, invoice(1, logicType=1)))
        self.assertIn("not Processing", skip_reason(stream, invoice(1, logicType=1, integrationStatus=1)))

    def test_the_monolith_invoice_reaches_the_etls_in_the_public_api_shape(self):
        stream = InvoicesStream(tap=TapPrecoro(config=CONFIG))
        native = invoice(
            1,
            description="Chairs", supplierId=7, legalEntityId=3, locationId=9, paymentTermId=11,
            documentLink="https://app.precoro.com/invoice/1001", documentCustomFields=[{"id": 5, "value": "Yes"}],
            purchaseOrderIdns=[55], attachmentIds=[31],
            customName="Chairs", requiredDate="2026-07-15", issueDate="2026-06-15", createDate="2026-06-10",
            supplier={"id": 7, "name": "Acme", "contacts": [{"id": 41}], "customFieldValues": [{"value": "x"}], "zip": "1"},
            taxes=[{"id": 61, "name": "VAT"}], attachments=[{"id": 31, "name": "bill.pdf"}],
            dataDocumentCustomFields=[{"id": 51, "value": "Yes", "documentCustomField": {"id": 5}}],
            items=[{
                "id": 80, "itemId": 81, "item": {"id": 81, "sku": "CH-1"},
                "taxes": [{"name": "VAT", "value": 20, "sum": 18}],
                "allTaxes": [{"id": 72, "name": "VAT", "value": 20, "sum": 18, "isWithholdingTax": False}],
                "discounts": [{"percent": 10}], "allDiscounts": [{"id": 71, "value": 10, "unit": 0}],
                "itemCustomFields": [{"id": 92, "name": "GL", "value": "6000"}],
                "dataItemCustomFields": [{"id": 91, "value": "900", "itemCustomField": {"id": 92}}],
            }],
        )

        record = stream.from_queue(native)

        for key in ("description", "supplierId", "legalEntityId", "locationId", "paymentTermId", "documentLink",
                    "documentCustomFields", "purchaseOrderIdns", "attachmentIds"):
            self.assertNotIn(key, record)
        self.assertEqual(record["customName"], "Chairs")
        self.assertEqual(record["issueDate"], "2026-06-15T00:00:00+00:00")
        self.assertEqual(record["requiredDate"], "2026-07-15T00:00:00+00:00")
        self.assertEqual(record["approvalDate"], "2026-12-09T09:00:00+00:00")
        self.assertEqual(record["taxes"], {"data": [{"id": 61, "name": "VAT"}]})
        self.assertEqual(record["attachments"], {"data": [{"id": 31, "name": "bill.pdf"}]})
        self.assertEqual(record["dataDocumentCustomFields"]["data"][0]["documentCustomField"], {"id": 5})
        self.assertEqual(record["supplier"], {
            "id": 7, "name": "Acme", "contacts": {"data": [{"id": 41}]}, "paymentTerms": {"data": []},
            "supplierLegalEntities": {"data": []}, "attachments": {"data": []},
            "dataSupplierCustomFields": {"data": [{"value": "x"}]},
            "supplierCustomFieldOptionValues": {"data": [{"value": "x"}]},
        })
        self.assertEqual(record["items"], {"data": [{
            "id": 80, "item": {"id": 81, "sku": "CH-1"},
            "taxes": {"data": [{"id": 72, "name": "VAT", "value": 20, "sum": 18, "isWithholdingTax": False}]},
            "discounts": {"data": [{"id": 71, "value": 10, "unit": 0}]},
            "dataItemCustomFields": {"data": [{"id": 91, "value": "900", "itemCustomField": {"id": 92}}]},
        }]})

    def test_the_monolith_expense_reaches_the_etl_in_the_public_api_shape(self):
        record = ExpensesStream(tap=TapPrecoro(config=CONFIG)).from_queue({
            "id": 115567, "idn": 803, "status": 2, "currency": "CHF", "issueDate": "2026-12-17T00:00:00+00:00",
            "exchangeRate": {"CHF:EUR": 1.07}, "creator": {"id": 5, "phone": "+41 1"},
            "dataDocumentCustomFields": [{"id": 1, "value": "Noel", "type": 2, "documentCustomField": {"id": 29780}}],
            "attachments": [], "taxes": [],
            "items": [{"id": 80, "price": 80.0, "ordered": 1, "taxes": [],
                       "dataItemCustomFields": [{"id": 2, "value": "714306", "itemCustomField": {"id": 27476}}]}],
        })

        self.assertEqual(record["creator"]["phone"], "+41 1")
        self.assertEqual(record["dataDocumentCustomFields"]["data"][0]["documentCustomField"], {"id": 29780})
        item = record["items"]["data"][0]
        self.assertEqual((item["price"], item["ordered"]), (80.0, 1))
        self.assertEqual(item["dataItemCustomFields"]["data"][0]["value"], "714306")
        self.assertEqual(item["discounts"], {"data": []})
        self.assertEqual(record["attachments"], {"data": []})

    def test_service_lines_come_without_a_price_and_with_their_net_total(self):
        stream = InvoicesStream(tap=TapPrecoro(config=CONFIG))
        line = {"id": 80, "price": 0, "ordered": 3, "netTotal": 150.0, "freeOfCharge": False, "type": 1}

        service = stream.from_queue(invoice(1, items=[{**line, "isServiceItem": True}]))["items"]["data"][0]
        regular = stream.from_queue(invoice(1, items=[{**line, "isServiceItem": False}]))["items"]["data"][0]

        self.assertNotIn("price", service)
        self.assertEqual((service["ordered"], service["netTotal"], service["isServiceItem"]), (1, 150.0, True))
        self.assertEqual((regular["price"], regular["ordered"], regular["type"]), (0, 3, 1))
        self.assertNotIn("netTotal", regular)
        self.assertNotIn("isServiceItem", regular)

    def test_an_invoice_without_a_supplier_keeps_the_empty_one(self):
        stream = InvoicesStream(tap=TapPrecoro(config=CONFIG))

        self.assertEqual(stream.from_queue(invoice(1, supplier={"id": None}))["supplier"], {"id": None})

    def test_purchase_orders_keep_their_own_filters(self):
        config = {**CONFIG, "po_statuses": "approved", "export_condition": [{"id": 5, "value": "Yes"}]}
        stream = PurchaseOrdersStream(tap=TapPrecoro(config=config))

        # no export conditions, no Waiting for Connector skip: as the old purchase order stream
        dcf = {"data": []}
        self.assertIsNone(stream.skip_reason(invoice(1, integrationStatus=8, dataDocumentCustomFields=dcf)))
        self.assertIn("po_statuses", stream.skip_reason(invoice(1, status=1, dataDocumentCustomFields=dcf)))
        self.assertIn("historical", stream.skip_reason(invoice(1, externalId="historical")))

    def test_the_monolith_purchase_order_reaches_the_etl_in_the_public_api_shape(self):
        stream = PurchaseOrdersStream(tap=TapPrecoro(config=CONFIG))
        native = invoice(
            1,
            createDate="2026-12-01T10:00:00+00:00", requiredDate="2026-12-20T00:00:00+00:00", sum=37.5,
            supplier={"id": 7, "uniqueCode": "SUP-7", "contacts": [], "customFieldValues": []},
            taxes=[], attachments=[{"id": 31, "name": "po.pdf"}],
            dataDocumentCustomFields=[{"id": 51, "value": "12", "documentCustomField": {"id": 5}}],
            items=[{
                "id": 80, "sku": "CH-1", "name": "Chair", "ordered": 3, "received": 0.0, "price": 12.5,
                "netTotal": 37.5, "isServiceItem": False,
                "taxes": [{"id": 72, "name": "VAT", "value": 20, "sum": 7.5}], "discounts": [],
                "dataItemCustomFields": [{"id": 91, "value": "900", "itemCustomField": {"id": 92}}],
            }],
        )

        record = stream.from_queue(native)

        self.assertEqual(record["createDate"], "2026-12-01T10:00:00+00:00")
        self.assertEqual(record["supplier"]["uniqueCode"], "SUP-7")
        self.assertEqual(record["attachments"], {"data": [{"id": 31, "name": "po.pdf"}]})
        self.assertEqual(record["dataDocumentCustomFields"]["data"][0]["value"], "12")
        self.assertEqual(record["items"], {"data": [{
            "id": 80, "sku": "CH-1", "name": "Chair", "ordered": 3, "received": 0.0, "price": 12.5,
            "taxes": {"data": [{"id": 72, "name": "VAT", "value": 20, "sum": 7.5}]}, "discounts": {"data": []},
            "dataItemCustomFields": {"data": [{"id": 91, "value": "900", "itemCustomField": {"id": 92}}]},
        }]})

    def test_paging_takes_until_a_short_page(self):
        full_page = [invoice(i) for i in range(MS_TAKE_LIMIT)]
        ms = FakeMs([full_page, [invoice(999)]])

        records = run_tap(CONFIG, ms)

        self.assertEqual(len([m for m in records if m["stream"] == "invoices"]), MS_TAKE_LIMIT + 1)


class MsClientTest(unittest.TestCase):
    def test_signature_matches_what_ms_verifies(self):
        client = MsClient(CONFIG, None)
        body = '{"jobId":"j","records":[]}'

        headers = client.signed_headers(body)

        expected = hmac.new(b"shared-secret", f"{body}.7".encode(), hashlib.sha256).hexdigest()
        self.assertEqual(headers["X-PRECORO-AUTH"], expected)
        self.assertEqual(headers["X-COMPANY-ID"], "7")


class SavedCatalogTest(unittest.TestCase):
    def test_queue_streams_stay_without_bookmark_under_a_catalog_saved_with_updatedate(self):
        from singer_sdk.singerlib.catalog import Catalog

        tap = TapPrecoro(config=CONFIG)
        for name in ("invoices", "credit_notes", "purchase_orders", "suppliers", "items", "expenses"):
            stream = tap.streams[name]
            old_catalog = {"streams": [{
                "tap_stream_id": name, "stream": name, "replication_key": "updateDate",
                "replication_method": "INCREMENTAL", "key_properties": ["id"],
                "schema": stream.schema, "metadata": [],
            }]}

            stream.apply_catalog(Catalog.from_dict(old_catalog))

            self.assertIsNone(stream.replication_key, name)


if __name__ == "__main__":
    unittest.main()
