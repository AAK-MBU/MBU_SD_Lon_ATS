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
        case_id: str | None = None,
        state: CaseState | str | None = None,
        priority: str | None = None,
        opened_by: str | None = None,
        topic_category: str | None = None,
        topic_detail: str | None = None,
        hr_service: str | None = None,
    ) -> dict:
        """Opretter en sag i ServiceNow.

        Valgfrie felter, der er None, sendes ikke med, så ServiceNow bruger
        sine standardværdier.

        Args:
            short_desc: Sagens overskrift.
            description: Sagens beskrivelse. Må være HTML.
            assignment_group: Navnet på en eksisterende tildelingsgruppe.
            case_id: Sagens UUID. Skal være unikt i ServiceNow; genereres, hvis
                det ikke angives.
            state: Sagens status, se CaseState. ServiceNow bruger Draft (1)
                som standard.
            priority: Sagens prioritet.
            opened_by: AZ-ident på den, sagen oprettes af. ServiceNow bruger
                API-brugeren som standard.
            topic_category: Navnet på en eksisterende emnekategori.
            topic_detail: Navnet på en eksisterende emnedetalje.
            hr_service: Navnet på en eksisterende HR-service.

        Returns:
            ServiceNow's svar som dict.

        Raises:
            ValueError: Hvis et krævet felt er tomt.
            RuntimeError: Hvis ServiceNow afviser kaldet, fx fordi
                tildelingsgruppen ikke findes, eller ID'et allerede er brugt.
        """
        for name, value in (
            ("short_desc", short_desc),
            ("description", description),
            ("assignment_group", assignment_group),
        ):
            if not value:
                raise ValueError(f"Feltet {name} er krævet for at oprette en ServiceNow-sag")

        payload = {
            "short_desc": short_desc,
            "description": description,
            "assignment_group": assignment_group,
            "ID": case_id or str(uuid.uuid4()),
            "state": str(state) if state is not None else None,
            "priority": priority,
            "opened_by": opened_by,
            "topic_category": topic_category,
            "topic_detail": topic_detail,
            "hr_service": hr_service,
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
                f"ServiceNow afviste oprettelse af sag {payload['ID']} ({response.status_code}): {response.text}"
            )

        logger.info(f"ServiceNow-sag med ID {payload['ID']} oprettet")

        try:
            return response.json()
        except ValueError:
            return {"ID": payload["ID"], "response": response.text}
