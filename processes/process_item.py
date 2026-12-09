"""Module to handle item processing"""
# from mbu_rpa_core.exceptions import ProcessError, BusinessError

import logging

from helpers.proces_helpers import AF_RECEIVER_FIELDS
from helpers.process_constants import PROCESS_CONSTANTS
from notifications import NOTIFICATION_HANDLERS

logger = logging.getLogger(__name__)

def resolve_receiver(notification_receiver: str, notification_type: str, item_data: dict) -> str:
    """Finder notifikationens modtager.

    Er modtageren "AF", bruges enhedens AF fra item-data: mailadressen ved
    mail og ServiceNow-gruppen ved ServiceNow-sager. Andre modtagere, fx en
    fast mailadresse eller overgruppen i ServiceNow, bruges uændret.

    Raises:
        ValueError: Hvis modtageren er "AF", og enhedens AF ikke findes i
            item-data, fx fordi ENHNAVN er tom i rpa.MBU_AF.
    """
    if (notification_receiver or "").upper() != "AF":
        return notification_receiver

    if notification_type not in AF_RECEIVER_FIELDS:
        raise ValueError(f"Modtageren AF understøttes ikke for {notification_type}")

    # AF-feltet er koblet på fejlene, da de blev lagt på køen
    # (helpers/proces_helpers.py: combine_with_af)
    _, field, _ = AF_RECEIVER_FIELDS[notification_type]

    receiver = item_data.get(field)
    if not isinstance(receiver, str) or not receiver.strip():
        raise ValueError(
            f"Enheden med LOSID {item_data.get('LOSID')} har ingen værdi i {field}"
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
