"""Notifikation ved oprettelse af sager i ServiceNow gennem API'et"""

# Kontrol-specifikke sagsbyggere: {"KV1": kv1.construct_case, ...}.
# Hver construct_case(data) returnerer sagens felter som keyword-argumenter
# til ServiceNowClient.create_case (short_desc, description, state, ...).
# Kontroller uden sagsbygger får sagens tekst fra mailteksten.
CASE_BUILDERS = {}
