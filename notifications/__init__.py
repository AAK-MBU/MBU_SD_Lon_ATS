"""Notifikationsmetoder til de fundne fejl, slået op på trigger-argumentet notification_type"""

from notifications.mail.sender import handle_email
from notifications.servicenow.sender import handle_servicenow

NOTIFICATION_HANDLERS = {
    "Send mail": handle_email,
    "Opret ServiceNow-sag": handle_servicenow,
}
