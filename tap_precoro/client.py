"""precoro-ms-integrations client: the export queue the streams read, and the Account Setup endpoint."""

import hashlib
import hmac
import json
from typing import Optional
from urllib.parse import urlencode

import backoff
import requests

from tap_precoro.constants import ACCOUNT_SETUP_TIMEOUT_SECONDS, MS_MAX_TRIES, MS_TIMEOUT_SECONDS


class MsRetriableError(Exception):
    """ms answered 429 or 5xx: the request is retried (other errors are not)."""


class MsClient:
    def __init__(self, config: dict, logger):
        self.base_url = str(config.get("url") or "").rstrip("/")
        self.company_id = str(config.get("companyId") or "")
        self.secret = str(config.get("secret") or "")
        self.logger = logger

        missing = [
            name
            for name, value in (
                ("url", self.base_url),
                ("companyId", self.company_id),
                ("secret", self.secret),
            )
            if not value
        ]
        if missing:
            raise ValueError(f"Missing config for precoro-ms-integrations: {', '.join(missing)}")

    def signed_headers(self, body: str) -> dict:
        signature = hmac.new(self.secret.encode(), f"{body}.{self.company_id}".encode(), hashlib.sha256).hexdigest()

        return {
            "Content-Type": "application/json",
            "X-COMPANY-ID": self.company_id,
            "X-PRECORO-AUTH": signature,
        }

    @backoff.on_exception(
        backoff.expo,
        (MsRetriableError, requests.exceptions.ConnectionError, requests.exceptions.Timeout),
        max_tries=MS_MAX_TRIES,
        factor=2,
    )
    def request(self, method: str, path: str, params: Optional[dict] = None, payload: Optional[dict] = None) -> dict:
        query = urlencode({key: value for key, value in (params or {}).items() if value is not None})
        url = f"{self.base_url}{path}" + (f"?{query}" if query else "")
        body = json.dumps(payload, separators=(",", ":"), default=str) if payload is not None else ""

        response = requests.request(
            method,
            url,
            data=body.encode() if body else None,
            headers=self.signed_headers(body),
            timeout=MS_TIMEOUT_SECONDS,
        )

        if response.status_code == 429 or response.status_code >= 500:
            self.logger.warning(f"precoro-ms-integrations answered {response.status_code} on {path}, retrying")
            raise MsRetriableError(f"{response.status_code}: {response.text}")

        if response.status_code >= 400:
            # ms says in the body what is wrong (bad signature, missing company, bad limit...)
            raise RuntimeError(
                f"precoro-ms-integrations answered {response.status_code} on {method.upper()} {path}: {response.text}"
            )

        return response.json()

    def take(self, entity: str, limit: int, job_id: Optional[str]) -> list:
        """Records ready for export, taken from the queue for this job (another job does not get them)."""
        return self.request("GET", f"/api/hotglue/v1/export/{entity}", params={"limit": limit, "jobId": job_id})["records"]


def fetch_account_setup(config: dict, external_id: str, logger) -> Optional[list]:
    """The ERP companies / legal entities one Precoro supplier maps to (AccountSetup mode), from ms'
    account_setup endpoint signed with AccountSetup.secret. None when there are none or ms failed."""
    account_setup = config.get("AccountSetup") or {}
    url = f"{account_setup.get('url', '').rstrip('/')}/api/hotglue/account_setup"
    company_id = str(account_setup.get("companyId", ""))
    signature = hmac.new(str(account_setup.get("secret")).encode(), f".{company_id}".encode(), hashlib.sha256).hexdigest()

    try:
        logger.info(f"Fetching Account Setup data for externalId {external_id} from {url}")
        response = requests.get(
            url,
            params={"externalId": external_id},
            headers={"X-PRECORO-AUTH": signature, "X-COMPANY-ID": company_id},
            timeout=ACCOUNT_SETUP_TIMEOUT_SECONDS,
        )
        response.raise_for_status()
        data = response.json()
    except Exception as e:
        logger.warning(f"Failed to fetch account setup data for externalId {external_id}: {e}")
        return None

    return data.get("records") if data.get("isSuccess") and data.get("records") else None
