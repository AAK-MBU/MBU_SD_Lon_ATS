"""Oprettelse af ServiceNow-sager som notifikation"""

import logging

from mbu_dev_shared_components.database.connection import RPAConnection

from notifications.mail import MAIL_BUILDERS
from notifications.servicenow import CASE_BUILDERS
from notifications.servicenow.client import ServiceNowClient

logger = logging.getLogger(__name__)

# TODO: Bekræft navnene i RPA-databasen
# Credential med client_id som username og client_secret som password
SERVICENOW_CREDENTIAL = "servicenow_api"
# Konstant med ServiceNow-instansens URL
SERVICENOW_URL_CONSTANT = "servicenow_base_url"


def construct_case(data: dict, process_type: str, notification_receiver: str) -> dict:
    """Bygger sagens felter for kø-elementet.

    Bruger kontrollens sagsbygger i CASE_BUILDERS, hvis den findes, og ellers
    kontrollens mailtekst som sagens overskrift og beskrivelse.

    Args:
        data: Kø-elementets data fra kvalitetskontrollen.
        process_type: Kvalitetskontrollen, fx "KV1".
        notification_receiver: Tildelingsgruppen, sagen oprettes til.

    Returns:
        Sagens felter som keyword-argumenter til ServiceNowClient.create_case.
    """
    if process_type in CASE_BUILDERS:
        case = CASE_BUILDERS[process_type](data)
    else:
        subject, body = MAIL_BUILDERS[process_type](data)
        case = {"short_desc": subject, "description": body}

    case["assignment_group"] = notification_receiver

    return case


def get_client() -> ServiceNowClient:
    """Opretter en ServiceNow-klient med URL og credentials fra RPA-databasen"""

    with RPAConnection(db_env="PROD", commit=False) as conn:
        base_url = conn.get_constant(SERVICENOW_URL_CONSTANT)["value"]
        credential = conn.get_credential(SERVICENOW_CREDENTIAL)

    return ServiceNowClient(
        base_url=base_url,
        client_id=credential["username"],
        client_secret=credential["decrypted_password"],
    )


def handle_servicenow(data: dict, process_type: str, notification_receiver: str):
    """Opretter en ServiceNow-sag for kø-elementet"""

    case = construct_case(data, process_type, notification_receiver)

    response = get_client().create_case(**case)

    logger.info(f"ServiceNow-sag oprettet til {notification_receiver}: {response}")
