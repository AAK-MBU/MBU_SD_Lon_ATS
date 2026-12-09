"""Module to handle item processing"""
# from mbu_rpa_core.exceptions import ProcessError, BusinessError

import logging

from helpers.process_constants import PROCESS_CONSTANTS
from notifications import NOTIFICATION_HANDLERS

logger = logging.getLogger(__name__)

# Modtageren "AF" sender til enhedens egen AF. Feltet i item-data, der holder
# AF'en, afhænger af notifikationstypen. Felterne sættes, når fejlene lægges
# på køen (helpers/proces_helpers.py: combine_with_af_email).
AF_RECEIVER_FIELDS = {
    "Send mail": "AF_email",
    "Opret ServiceNow-sag": "AF_snow_group",
}


def resolve_receiver(notification_receiver: str, notification_type: str, item_data: dict) -> str:
    """Finder notifikationens modtager.

    Er modtageren "AF", bruges enhedens AF fra item-data: mailadressen ved
    mail og ServiceNow-gruppen ved ServiceNow-sager. Andre modtagere, fx en
    fast mailadresse eller overgruppen i ServiceNow, bruges uændret.

    Raises:
        ValueError: Hvis modtageren er "AF", og enhedens AF ikke findes i
            item-data, fx fordi AF'en mangler i rpa.MBU_AF_ServiceNow.
    """
    if (notification_receiver or "").upper() != "AF":
        return notification_receiver

    field = AF_RECEIVER_FIELDS.get(notification_type)
    if not field:
        raise ValueError(f"Modtageren AF understøttes ikke for {notification_type}")

    receiver = item_data.get(field)
    if not receiver:
        raise ValueError(
            f"Enheden med LOSID {item_data.get('LOSID')} (AF-mail {item_data.get('AF_email')}) "
            f"har ingen værdi i {field}"
        )

    return receiver


def process_item(item_data: dict, item_reference: str):
    """Function to handle item processing"""
    assert item_data, "Item data is required"
    assert item_reference, "Item reference is required"

    proc_args = PROCESS_CONSTANTS["kv_proc_args"]

    process_type = proc_args.get("process").upper()
    notification_type = proc_args.get("notification_type")
    notification_receiver = proc_args.get("notification_receiver")

    notification_receiver = resolve_receiver(notification_receiver, notification_type, item_data)

    # Find and apply worker
    worker = NOTIFICATION_HANDLERS.get(notification_type, None)
    if not worker:
        raise ValueError(f"No worker defined for process {notification_type}")

    worker(
        data=item_data,
        process_type=process_type,
        notification_receiver=notification_receiver
    )

    logger.info("Item processing finished")
