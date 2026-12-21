import io
import json
import unittest
from contextlib import redirect_stdout
from unittest.mock import MagicMock, patch

from tap_precoro.client import MsClient
from tap_precoro.streams import (
    ExpensesDetailsStream,
    ExpensesStream,
    ItemsStream,
    SuppliersStream,
    TaxesStream,
)
from tap_precoro.tap import TapPrecoro

CONFIG = {
    "url": "https://gateway.precorino.com/integrations",
    "companyId": 7,
    "secret": "shared-secret",
}


def supplier(id_, **fields):
    record = {
        "id": id_,
        "name": f"Supplier {id_}",
        "enable": True,
        "status": 2,
        "externalId": None,
        "updateDate": "2026-12-01T10:00:00+00:00",
        "customFieldValues": [{"supplierCustomField": {"id": 5}, "value": "x"}],
        "supplierLegalEntities": [{"legalEntity": {"id": 1}}],
        "contacts": [{"id": 9, "firstName": "Ann", "email": "ap@acme.test", "phone": "555", "description": "Ann"}],
        "paymentTerms": [{"id": 11, "name": "Net 30", "externalId": "NET30", "enable": True}],
        "attachments": [],
        "paymentTermIds": [11],
        "legalEntities": [1, 2],
        "zip": "10001",
        "country": "United States",
        "countryCode": "US",
    }
    record.update(fields)
    return record


class FakeMs:
    """precoro-ms-integrations' export queue: pages per entity, and the calls it got."""

    def __init__(self, pages: dict):
        self.pages = {entity: list(entity_pages) for entity, entity_pages in pages.items()}
        self.calls = []

    def request(self, method, path, params=None, payload=None):
        entity = path.split("/")[-1]
        self.calls.append((method, entity, dict(params or {})))
        pages = self.pages.get(entity) or []
        return {"records": pages.pop(0) if pages else []}


def run_stream(config, ms, name):
    out = io.StringIO()
    tap = TapPrecoro(config=config)
    with patch.object(MsClient, "request", side_effect=ms.request), redirect_stdout(out):
        tap.streams[name].sync()
    return [json.loads(line) for line in out.getvalue().splitlines() if line.startswith("{")]


def records_of(messages, stream):
    return [m["record"] for m in messages if m["type"] == "RECORD" and m["stream"] == stream]


class QueueRecordsTest(unittest.TestCase):
    def test_record_streams_read_ms(self):
        streams = {s.name: type(s) for s in TapPrecoro(config=CONFIG).discover_streams()}

        self.assertIs(streams["taxes"], TaxesStream)
        self.assertIs(streams["items"], ItemsStream)
        self.assertIs(streams["suppliers"], SuppliersStream)
        self.assertIs(streams["expenses"], ExpensesStream)
        self.assertIs(streams["expenses_details"], ExpensesDetailsStream)

    def test_ms_config_is_required(self):
        with self.assertRaisesRegex(ValueError, "companyId"):
            ItemsStream(tap=TapPrecoro(config={"url": "u", "secret": "k"})).client

    def test_taxes_are_empty_and_read_nothing(self):
        ms = FakeMs({})

        messages = run_stream(CONFIG, ms, "taxes")

        self.assertEqual(records_of(messages, "taxes"), [])
        self.assertEqual(ms.calls, [])

    def test_items_are_taken_from_the_queue_without_a_bookmark(self):
        item = {"updateDate": "2026-12-02T10:00:00+00:00"}
        ms = FakeMs({"items": [[{"id": 1, "name": "Pen", **item}]]})

        with patch.dict("os.environ", {"JOB_ID": "job-1"}):
            messages = run_stream({**CONFIG, "start_date": "2026-11-01T00:00:00Z"}, ms, "items")

        self.assertEqual([r["id"] for r in records_of(messages, "items")], [1])
        self.assertEqual(ms.calls, [("GET", "items", {"limit": 100, "jobId": "job-1"})])
        states = [m["value"] for m in messages if m["type"] == "STATE"]
        self.assertNotIn("replication_key_value", json.dumps(states))

    def test_item_custom_fields_come_in_the_public_api_shape(self):
        value = {"id": 5, "value": "19", "itemCustomField": {"id": 3}}
        ms = FakeMs({"items": [[{"id": 1, "name": "Pen", "dataItemCustomFields": [value]}, {"id": 2, "name": "Cup"}]]})

        records = records_of(run_stream(CONFIG, ms, "items"), "items")

        self.assertEqual([r["dataItemCustomFields"] for r in records], [{"data": [value]}, {"data": []}])

    def test_suppliers_keep_the_list_record_and_the_tenant_filters(self):
        ms = FakeMs({"suppliers": [[supplier(1), supplier(2, enable=False), supplier(3, status=1)]]})

        messages = run_stream({**CONFIG, "supplier_status": "approved"}, ms, "suppliers")

        records = records_of(messages, "suppliers")
        self.assertEqual([r["id"] for r in records], [1])
        self.assertEqual(
            records[0]["dataSupplierCustomFields"], {"data": [{"supplierCustomField": {"id": 5}, "value": "x"}]}
        )
        self.assertEqual(
            records[0]["paymentTerms"], {"data": [{"id": 11, "name": "Net 30", "externalId": "NET30", "enable": True}]}
        )
        for key in ("supplierLegalEntities", "contacts", "attachments", "supplierCustomFieldOptionValues"):
            self.assertNotIn(key, records[0])
        for key in ("customFieldValues", "paymentTermIds", "legalEntities", "zip"):
            self.assertNotIn(key, records[0])
        self.assertEqual((records[0]["country"], records[0]["countryCode"]), ("United States", "US"))
        self.assertEqual([method for method, _, _ in ms.calls], ["GET"])

    def test_suppliers_with_account_setup_keep_the_detail_record(self):
        config = {**CONFIG, "AccountSetup": {"enabled": True, "url": "https://ms", "companyId": 7, "secret": "s"}}
        ms = FakeMs({"suppliers": [[supplier(1)]]})

        messages = run_stream(config, ms, "suppliers")

        record = records_of(messages, "suppliers")[0]
        self.assertEqual(record["supplierLegalEntities"], {"data": [{"legalEntity": {"id": 1}}]})
        self.assertEqual(
            record["contacts"]["data"][0],
            {"id": 9, "firstName": "Ann", "email": "ap@acme.test", "phone": "555", "description": "Ann"},
        )
        self.assertEqual(record["attachments"], {"data": []})
        self.assertEqual(
            record["supplierCustomFieldOptionValues"], {"data": [{"supplierCustomField": {"id": 5}, "value": "x"}]}
        )
        self.assertNotIn("dataSupplierCustomFields", record)

    def test_account_setup_adds_the_erp_mapping_of_suppliers_in_the_erp(self):
        config = {**CONFIG, "AccountSetup": {"enabled": True, "url": "https://ms/", "companyId": 7, "secret": "s"}}
        ms = FakeMs({"suppliers": [[supplier(1, externalId="V1"), supplier(2)]]})
        response = MagicMock()
        response.json.return_value = {"isSuccess": True, "records": [{"legalEntityId": 3}]}

        with patch("tap_precoro.client.requests.get", return_value=response) as get:
            messages = run_stream(config, ms, "suppliers")

        records = {r["id"]: r for r in records_of(messages, "suppliers")}
        self.assertEqual(records[1]["accountSetupData"], [{"legalEntityId": 3}])
        self.assertNotIn("accountSetupData", records[2])
        get.assert_called_once()
        self.assertEqual(get.call_args.args[0], "https://ms/api/hotglue/account_setup")
        self.assertEqual(get.call_args.kwargs["params"], {"externalId": "V1"})
        import hashlib, hmac
        self.assertEqual(get.call_args.kwargs["headers"], {
            "X-PRECORO-AUTH": hmac.new(b"s", b".7", hashlib.sha256).hexdigest(),
            "X-COMPANY-ID": "7",
        })

    def test_expenses_reach_both_streams_with_the_status_filter(self):
        expense = {"id": 9, "idn": "77", "status": 2, "statusString": "Approved", "updateDate": "2026-12-01T10:00:00+00:00",
                   "approvalDate": "2026-12-01T09:00:00+00:00", "items": [{"id": 1}]}
        pending = {**expense, "id": 10, "idn": "78", "status": 1}
        ms = FakeMs({"expenses": [[expense, pending]]})

        messages = run_stream(CONFIG, ms, "expenses")

        self.assertEqual(records_of(messages, "expenses"), [{
            "id": 9, "idn": "77", "status": 2, "updateDate": "2026-12-01T10:00:00+00:00", "statusString": "Approved",
        }])
        details = records_of(messages, "expenses_details")
        self.assertEqual([r["id"] for r in details], [9])
        self.assertEqual(
            details[0]["items"], {"data": [{"id": 1, "taxes": {"data": []}, "discounts": {"data": []}, "dataItemCustomFields": {"data": []}}]},
        )


class MsClientErrorTest(unittest.TestCase):
    def test_an_ms_error_keeps_its_text(self):
        client = MsClient(CONFIG, MagicMock())
        response = MagicMock(status_code=401, text='{"message": "Invalid signature"}')

        with patch("tap_precoro.client.requests.request", return_value=response), \
                self.assertRaisesRegex(RuntimeError, "401 on GET /api/hotglue/v1/export/suppliers: .*Invalid signature"):
            client.take("suppliers", 100, "job-1")


if __name__ == "__main__":
    unittest.main()
