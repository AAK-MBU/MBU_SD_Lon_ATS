"""Afsendelse af mails over SMTP.

Test-mode styres af miljøvariablen ``TEST_MODE``. Når den er slået til, sendes
alle mails til adressen i ``TEST_EMAIL`` i stedet for de rigtige modtagere, og
brødteksten får en linje foranstillet, der viser den modtager, mailen ville
være gået til i drift.
"""

import logging
import mimetypes
import os
import smtplib
from collections.abc import Sequence
from dataclasses import dataclass
from email.message import EmailMessage
from io import BytesIO

logger = logging.getLogger(__name__)


def test_mode() -> bool:
    """True hvis ``TEST_MODE`` i miljøet er sat til en sand værdi (true/1/yes/ja)."""
    return os.getenv("TEST_MODE", "").strip().lower() in {"true", "1", "yes", "ja"}


def _resolve_receiver(receiver: str | list[str]) -> str | list[str]:
    """Returnerer den modtager, mailen reelt skal sendes til.

    I test-mode erstattes ``receiver`` af adressen i ``TEST_EMAIL``.

    Args:
        receiver: Modtager(e) i drift.

    Returns:
        ``receiver`` uændret, eller ``TEST_EMAIL`` i test-mode.

    Raises:
        ValueError: Hvis test-mode er slået til, og ``TEST_EMAIL`` ikke er sat.
    """
    if not test_mode():
        return receiver
    test_email = os.getenv("TEST_EMAIL", "").strip()
    if not test_email:
        raise ValueError("TEST_MODE er slået til, men TEST_EMAIL er ikke sat i miljøet")
    logger.info("TEST mode: omdirigerer mail fra %s til %s", receiver, test_email)
    return test_email


@dataclass
class EmailAttachment:
    """A simple dataclass representing an email attachment."""
    file: BytesIO
    file_name: str


def send_email(receiver: str | list[str], sender: str, subject: str, body: str, smtp_server: str, smtp_port: int,
               html_body: bool = False, attachments: Sequence[EmailAttachment] | None = None) -> None:
    """Send an email using the SMTP protocol.

    Args:
        receiver: The email or list of emails to send the message to.
        sender: The sender email of the message.
        subject: The message subject.
        body: The message body.
        smtp_server: The name of the smtp server.
        smtp_port: The port of the smtp server.
        html_body: Wether the body is html or just plain text. Defaults to False.
        attachments: A list of Attachment objects. Defaults to None.

    I test-mode (se ``test_mode``) sendes mailen til ``TEST_EMAIL`` i stedet
    for ``receiver``, og brødteksten får en indledende linje med den modtager,
    mailen ville være gået til i drift.

    Raises:
        ValueError: Hvis test-mode er slået til, og ``TEST_EMAIL`` ikke er sat.
    """
    if test_mode():
        if html_body:
            body = f"<p>Modtager af mail i prod: {receiver}</p>" + body
        else:
            body = f"Modtager af mail i prod: {receiver}\n\n" + body
    receiver = _resolve_receiver(receiver)

    msg = EmailMessage()
    msg['to'] = receiver
    msg['from'] = sender
    msg['subject'] = subject

    # Set body
    if html_body:
        msg.set_content("Please enable HTML to view this message.")
        msg.add_alternative(body, subtype='html')
    else:
        msg.set_content(body)

    # Attach files
    if attachments:
        for attachment in attachments:
            mime = mimetypes.guess_type(attachment.file_name)[0]
            main, sub = mime.split("/") if mime else ("application", "octet-stream")
            attachment.file.seek(0)
            msg.add_attachment(attachment.file.read(), maintype=main, subtype=sub, filename=attachment.file_name)

    # Send message
    with smtplib.SMTP(smtp_server, smtp_port) as smtp:
        smtp.starttls()
        smtp.send_message(msg)
