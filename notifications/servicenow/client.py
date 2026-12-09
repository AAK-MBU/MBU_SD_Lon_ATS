"""Klient til ServiceNow's API"""

import logging
import time
import uuid
from enum import StrEnum

import requests

logger = logging.getLogger(__name__)

TOKEN_ENDPOINT = "/oauth_token.do"
# TODO: Bekræft stien til create_case-endpointet hos ServiceNow
CREATE_CASE_ENDPOINT = "/api/create_case"

REQUEST_TIMEOUT = 30
# Tokenet fornys, når der er færre sekunder end dette tilbage af levetiden
TOKEN_EXPIRY_MARGIN = 60


class CaseState(StrEnum):
    """Sagsstatus i ServiceNow. Værdien er statusnummeret, som API'et forventer."""

    DRAFT = "1"
    CLOSED_COMPLETE = "3"
    CLOSED_INCOMPLETE = "4"
    CANCELLED = "7"
    READY = "10"
    AWAITING_VENDOR = "22"
    SUSPENDED = "24"


class ServiceNowClient:
    """Opretter sager i ServiceNow med OAuth client credentials.

    Kaldene autentificeres med et access token, der hentes fra
    /oauth_token.do og genbruges, indtil det udløber.

    Args:
        base_url: ServiceNow-instansens URL.
        client_id: OAuth client id fra credentials-tabellen.
        client_secret: OAuth client secret fra credentials-tabellen.
    """

    def __init__(self, base_url: str, client_id: str, client_secret: str):
        self.base_url = base_url.rstrip("/")
        self.client_id = client_id
        self.client_secret = client_secret
        self.session = requests.Session()
        self._access_token: str | None = None
        self._token_expires_at = 0.0

    def _get_access_token(self) -> str:
        """Returnerer et gyldigt access token og henter et nyt, hvis det er udløbet.

        Tokenet hentes med grant_type=client_credentials sendt som
        x-www-form-urlencoded til /oauth_token.do.
        """
        if self._access_token and time.time() < self._token_expires_at:
            return self._access_token

        response = self.session.post(
            f"{self.base_url}{TOKEN_ENDPOINT}",
            data={
                "client_id": self.client_id,
                "client_secret": self.client_secret,
                "grant_type": "client_credentials",
            },
            timeout=REQUEST_TIMEOUT,
        )
        if not response.ok:
            raise RuntimeError(
                f"Kunne ikke hente access token fra ServiceNow ({response.status_code}): {response.text}"
            )

        token_data = response.json()
        access_token: str = token_data["access_token"]
        self._access_token = access_token
        expires_in = int(token_data.get("expires_in", 0))
        self._token_expires_at = time.time() + max(expires_in - TOKEN_EXPIRY_MARGIN, 0)

        return access_token

    def create_case(
        self,
        short_desc: str,
        description: str,
        assignment_group: str,
        opened_by: str,
        topic_category: str,
        topic_detail: str,
        hr_service: str,
        case_id: str | None = None,
        state: CaseState | str | None = None,
        priority: str | None = None,
    ) -> str:
        """Opretter en sag i ServiceNow.

        Valgfrie felter, der er None, sendes ikke med, så ServiceNow bruger
        sine standardværdier.

        Args:
            short_desc: Sagens overskrift.
            description: Sagens beskrivelse. Må være HTML.
            assignment_group: Navnet på en eksisterende tildelingsgruppe.
            opened_by: AZ-ident på den, sagen oprettes af.
            topic_category: Navnet på en eksisterende emnekategori.
            topic_detail: Navnet på en eksisterende emnedetalje.
            hr_service: Navnet på en eksisterende HR-service.
            case_id: Sagens UUID. Skal være unikt i ServiceNow; genereres, hvis
                det ikke angives.
            state: Sagens status, se CaseState. ServiceNow bruger Draft (1)
                som standard.
            priority: Sagens prioritet.

        Returns:
            Sagsnummeret fra ServiceNow, fx "HRC0012345". Indeholder svaret
            intet sagsnummer, returneres sagens ID i stedet.

        Raises:
            ValueError: Hvis et krævet felt er tomt.
            RuntimeError: Hvis ServiceNow afviser kaldet, fx på grund af
                manglende felter, en ukendt tildelingsgruppe eller et ID, der
                allerede er brugt.
        """
        required = {
            "short_desc": short_desc,
            "description": description,
            "assignment_group": assignment_group,
            "opened_by": opened_by,
            "topic_category": topic_category,
            "topic_detail": topic_detail,
            "hr_service": hr_service,
        }
        missing = [name for name, value in required.items() if not value]
        if missing:
            raise ValueError(
                f"Felterne {', '.join(missing)} er krævet for at oprette en ServiceNow-sag"
            )

        payload = {
            **required,
            "ID": case_id or str(uuid.uuid4()),
            "state": str(state) if state is not None else None,
            "priority": priority,
        }
        payload = {key: value for key, value in payload.items() if value is not None}

        response = self.session.post(
            f"{self.base_url}{CREATE_CASE_ENDPOINT}",
            json=payload,
            headers={
                "Authorization": f"Bearer {self._get_access_token()}",
                "Accept": "application/json",
            },
            timeout=REQUEST_TIMEOUT,
        )
        if not response.ok:
            raise RuntimeError(
                f"ServiceNow afviste oprettelse af sag {payload['ID']} "
                f"({response.status_code}): {_error_details(response)}"
            )

        # Svaret har formen {"result": {"correlation_id": ..., "number": ..., "created": ...}}
        try:
            case_number = response.json()["result"]["number"]
        except (ValueError, KeyError, TypeError):
            logger.warning(
                f"ServiceNow-sag {payload['ID']} er oprettet, men svaret har intet sagsnummer: {response.text}"
            )
            return payload["ID"]

        return case_number

def _error_details(response: requests.Response) -> str:
    """Returnerer ServiceNow's feltfejl som tekst, fx "hr_service: missing".

    ServiceNow beskriver afviste felter som
    {"result": {"valid": false, "errors": [{"key": ..., "error": ...}]}}.
    Har svaret ikke den form, returneres svarteksten uændret.
    """
    try:
        errors = response.json()["result"]["errors"]
        return ", ".join(f"{error['key']}: {error['error']}" for error in errors)
    except (ValueError, KeyError, TypeError):
        return response.text
