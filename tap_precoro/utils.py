"""Helpers of the streams: this tenant's filters from the tap config."""

from datetime import datetime
from typing import Optional

from pendulum import parse


def parse_status_names(names: Optional[str], known: dict) -> set:
    """"approved, paid" -> {2, 5}; unknown names are ignored."""
    parsed = [name.strip().lower() for name in (names or "").split(",") if name.strip()]
    return {known[name] for name in parsed if name in known}


def parse_approval_date(config: dict, logger) -> Optional[datetime]:
    """approval_date: only documents approved on or after it. An invalid one is ignored."""
    value = config.get("approval_date")
    if not value:
        return None
    try:
        return parse(value)
    except (ValueError, TypeError):
        logger.warning(f"Invalid approval date format: {value!r}")
        return None


def parse_export_conditions(config: dict) -> list:
    """export_condition (list), or the older exportOptions.export_condition (one object), as
    [{"id": <document custom field id>, "value": "<the value it must have>"}]."""
    conditions = config.get("export_condition") or []
    old_format = (config.get("exportOptions") or {}).get("export_condition")
    if old_format and not conditions:
        conditions = [old_format]

    parsed = []
    for condition in conditions:
        try:
            parsed.append({"id": int(condition.get("id")), "value": str(condition.get("value"))})
        except Exception as e:
            raise Exception(f"Error while processing export condition: {e}")
    return parsed


def unmatched_export_condition(record: dict, conditions: list) -> Optional[int]:
    """The id of the first condition whose document custom field does not have its value on the
    document, None when all match."""
    record_dcf = (record.get("dataDocumentCustomFields") or {}).get("data", [])
    for condition in conditions:
        matching = [dcf for dcf in record_dcf if (dcf.get("documentCustomField") or {}).get("id") == condition["id"]]
        if not matching or matching[0].get("value") != condition["value"]:
            return condition["id"]
    return None


def approved_before(record: dict, approval_date: Optional[datetime]) -> bool:
    """As Precoro's approvalLeftDate filter: a document without an approval date does not pass."""
    if approval_date is None:
        return False
    return not record.get("approvalDate") or parse(record["approvalDate"]) < approval_date
