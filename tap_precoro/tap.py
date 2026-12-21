"""Precoro tap class."""

from typing import List

from singer_sdk import Tap, Stream
from singer_sdk import typing as th  # JSON schema typing helpers

from tap_precoro.streams import STREAM_TYPES


class TapPrecoro(Tap):
    """Precoro tap: every stream reads precoro-ms-integrations' export queue (taxes are empty)."""

    name = "tap-precoro"

    config_jsonschema = th.PropertiesList(
        th.Property("url", th.StringType),
        th.Property("companyId", th.CustomType({"type": ["string", "integer"]})),
        th.Property("secret", th.StringType),
        th.Property(
            "AccountSetup",
            th.ObjectType(
                th.Property("enabled", th.BooleanType),
                th.Property(
                    "legalEntity",
                    th.CustomType({"type": "object", "additionalProperties": {"type": "string"}}),
                ),
                th.Property("companyId", th.IntegerType),
                th.Property("secret", th.StringType),
                th.Property("url", th.StringType),
                th.Property("integrationType", th.StringType),
            ),
            description="Configuration for account setup mapping",
        ),
        th.Property(
            "fetch_supplier_details",
            th.BooleanType,
            default=False,
            description="If true, suppliers come in the shape of the public GET suppliers/{id} (with contacts, payment terms, legal entities) instead of the list one. Always on with AccountSetup.",
        ),
    ).to_dict()

    def discover_streams(self) -> List[Stream]:
        """Return a list of discovered streams."""
        return [stream_class(tap=self) for stream_class in STREAM_TYPES]


if __name__ == "__main__":
    TapPrecoro.cli()
