# tap-precoro Configuration

Reference for all configuration options supported by the Precoro Singer tap.

---

## How it reads

Every stream reads precoro-ms-integrations (ms), not Precoro (`tap_precoro/streams.py`): its
export queue, where documents land once ready for export and suppliers, items and expenses once
changed; `taxes` is empty. The filters below (`statuses`, `approval_date`, `export_condition`,
`supplier_status`...) are applied to what ms returns. A record a job took (or the filters dropped)
is not taken again until it changes in Precoro. There is no bookmark: a reset state does not re-read
anything.

---

## Authentication

Same as target-precoro: every request to ms is signed with `secret`
(`X-PRECORO-AUTH` = HMAC-SHA256 of `<body>.<companyId>`, `X-COMPANY-ID` = `companyId`).

#### `url` (string, required)
- **Example**: `"https://gateway.precoro.com/integrations"`

#### `companyId` (integer, required)
The Precoro company.

#### `secret` (string, required)
The shared HotGlue secret of ms (`HOTGLUE_SIGNING_SECRET`).

---

## Invoices Stream

#### `approval_date` (string, optional)
Filter invoices by approval date. Only invoices approved on or after this date are exported. Accepts date or datetime strings.
- **Example**: `"2024-01-01T00:00:00"`

#### `statuses` (string, optional)
Comma-separated list of invoice statuses to export. When set, overrides the default (approved only). Ignored if `all_invoices` is `true`.
Valid values: `open`, `pending`, `approved`, `denied`, `partly_paid`, `paid`, `awaiting_confirmation`, `on_revise`, `canceled`, `pending_receipt`, `approval_review`, `closed`.
- **Example**: `"approved,paid"`

#### `all_invoices` (boolean, optional)
If `true`, exports invoices in all statuses. If `false` or omitted, only approved invoices are exported (unless `statuses` is set).
- **Default**: `false`
- **Example**: `true`

## Credit Notes Stream

#### `credit_note_statuses` (string, optional)
Comma-separated list of credit note statuses to export. When set, it is applied only to `credit_notes` stream.
A credit note is never left `approved` - Precoro marks it `paid` / `partly_paid` on approval - so `approved` doesn't need to be listed.
On top of these statuses, `credit_notes` only exports credit notes in `Processing` integration status (`integrationStatus=7`).
Valid values: `open`, `pending`, `approved`, `denied`, `partly_paid`, `paid`, `awaiting_confirmation`, `on_revise`, `canceled`, `pending_receipt`, `approval_review`, `closed`.
- **Default**: `"partly_paid,paid"`
- **Example**: `"partly_paid,paid"`

#### `export_condition` (array, optional)
List of document custom field conditions. Only invoices matching all conditions are synced. Each item must have `id` (custom field id) and `value` (string).
- **Example**: `[{"id": 12345, "value": "some_value"}]`

#### `exportOptions` (object, optional)
Legacy format for a single export condition. Use `export_condition` (array) for multiple conditions.
- **Property**: `export_condition` (object with `id` and `value`)
- **Example**: `{"export_condition": {"id": 12345, "value": "some_value"}}`

---

## Suppliers Stream

#### `supplier_status` (string, optional)
Comma-separated list of supplier statuses to export. Valid values: `approved`, `pending`, `rejected`.
- **Example**: `"approved"`

#### `fetch_supplier_details` (boolean, optional)
If `true`, a supplier is exported with every field of `GET /suppliers/{id}` (always the case with `AccountSetup.enabled`).
If `false` or omitted, it has the fields of `GET /suppliers`.
- **Default**: `false`
- **Example**: `true`

---

## Minimal config.json (required options only)

```json
{
  "url": "https://gateway.precoro.com/integrations",
  "companyId": 12345,
  "secret": "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"
}
```

---

## Complete config.json example

```json
{
  "url": "https://gateway.precoro.com/integrations",
  "companyId": 12345,
  "secret": "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx",
  "approval_date": "2024-01-01T00:00:00",
  "statuses": "approved,paid",
  "credit_note_statuses": "partly_paid,paid",
  "all_invoices": false,
  "supplier_status": "approved",
  "fetch_supplier_details": false,
  "export_condition": [
    {
      "id": 12345,
      "value": "some_value"
    }
  ]
}
```
