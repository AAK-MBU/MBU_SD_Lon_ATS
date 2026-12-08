"""Oprettelse af ServiceNow-sager som notifikation"""

import logging

from mbu_dev_shared_components.database.connection import RPAConnection

from helpers.process_constants import PROCESS_CONSTANTS
from notifications.mail import MAIL_BUILDERS
from notifications.servicenow import CASE_BUILDERS
from notifications.servicenow.client import ServiceNowClient

logger = logging.getLogger(__name__)

# TODO: Bekræft navnene i RPA-databasen
# Credential med client_id som username og client_secret som password
SERVICENOW_CREDENTIAL = "servicenow_api"
# Konstant med ServiceNow-instansens URL
SERVICENOW_URL_CONSTANT = "servicenow_base_url"

# Felter fra kontrollens procargs (sdloen_kvN_procargs["servicenow"]), som
# sendes med på alle kontrollens sager
CASE_DEFAULT_FIELDS = (
    "opened_by",
    "topic_category",
    "topic_detail",
    "hr_service",
    "state",
    "priority",
)


def construct_case(data: dict, process_type: str, notification_receiver: str) -> dict:
    """Bygger sagens felter for kø-elementet.

    Felterne i CASE_DEFAULT_FIELDS hentes fra nøglen "servicenow" i
    kontrollens procargs, fx::

        "servicenow": {
            "opened_by": "az12345",
            "topic_category": "...",
            "topic_detail": "...",
            "hr_service": "..."
        }

    Overskrift og beskrivelse kommer fra kontrollens sagsbygger i
    CASE_BUILDERS, hvis den findes, og ellers fra kontrollens mailtekst.
    Sagsbyggerens felter går forud for felterne fra procargs.

    Args:
        data: Kø-elementets data fra kvalitetskontrollen.
        process_type: Kvalitetskontrollen, fx "KV1".
        notification_receiver: Tildelingsgruppen, sagen oprettes til.

    Returns:
        Sagens felter som keyword-argumenter til ServiceNowClient.create_case.
    """
    servicenow_args = PROCESS_CONSTANTS["kv_proc_args"].get("servicenow", {})
    # Felter uden værdi sendes med som None, så create_case kan melde,
    # hvilke krævede felter der mangler
    case = {field: servicenow_args.get(field) or None for field in CASE_DEFAULT_FIELDS}

    if process_type in CASE_BUILDERS:
        case.update(CASE_BUILDERS[process_type](data))
    else:
        subject, body = MAIL_BUILDERS[process_type](data)
        case.update({"short_desc": subject, "description": body})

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
