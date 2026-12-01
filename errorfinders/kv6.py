"""KV6: finder ændringer i lønsammensætning for medarbejdere på gammel fleksordning"""

import pandas as pd

from helpers import ats_helpers, proces_helpers
from helpers.process_constants import PROCESS_CONSTANTS

# Statuskoder i Ansættelse_mbu, der betyder at medarbejderen er ansat.
AKTIVE_STATUSKODER = frozenset({"1", "3", "5"})


def tilfoej_fratraedelse(row: dict) -> dict:
    """Markerer om en lønændring skyldes fratrædelse.

    En ændring skyldes fratrædelse, når ansættelsens aktuelle linje har en
    statuskode uden for ``AKTIVE_STATUSKODER``, eller når ansættelsen ikke har
    nogen aktuel linje.

    Args:
        row: En række fra ``compare_wages_month_prior`` med nøglerne
            ``Aktuel_Statuskode``, ``Aktuel_Statusstartdato`` og
            ``Aktuel_Statustekst``.

    Returns:
        Rækken, hvor de tre nøgler er erstattet af ``aktuel_statuskode``,
        ``aktuel_statusstartdato`` (``dd-mm-åååå``), ``aktuel_statustekst`` og
        ``fratraadt`` (bool).
        Manglende værdier er tomme strenge og ikke None, da pandas ellers gør
        dem til NaN, som ikke kan sendes som JSON til ATS.
    """
    kode = row.pop("Aktuel_Statuskode", None)
    start = row.pop("Aktuel_Statusstartdato", None)
    tekst = row.pop("Aktuel_Statustekst", None)
    kode = str(kode).strip() if kode is not None else ""

    row["aktuel_statuskode"] = kode
    row["aktuel_statusstartdato"] = start.strftime("%d-%m-%Y") if start else ""
    row["aktuel_statustekst"] = str(tekst).strip() if tekst is not None else ""
    row["fratraadt"] = kode not in AKTIVE_STATUSKODER
    return row


def kv6():
    """
    Get monthly wages for current and previous month for a group of employees, and check that wages haven't changed.

    Hver ændring markeres med, om den skyldes fratrædelse (se ``tilfoej_fratraedelse``).
    """

    conn_str_mbu = PROCESS_CONSTANTS["DBCONNECTIONSTRINGPROD"]

    tjenestenumre_df = proces_helpers.get_tjenestenumre(conn_str_mbu)

    tjenestenumre = tuple(tjenestenumre_df["Tjenestenummer"].values)

    wage_data = proces_helpers.compare_wages_month_prior(tjenestenumre=tjenestenumre)

    wage_df = pd.DataFrame([tilfoej_fratraedelse(row) for row in wage_data or []])

    wage_df = wage_df.rename(
        columns={
            "Sum_Beløb": "sum_tillægsbeløb_nu",
            "Sum_Beløb_Prev": "sum_tillægsbeløb_forrige",
            "Sum_Trin": "sum_trin_nu",
            "Sum_Trin_Prev": "sum_trin_forrige",
            "Delta_Beløb": "ændringer_beløb",
            "Delta_Trin": "ændringer_trin",
        }
    )

    items_df = wage_df[
        ((wage_df["ændringer_beløb"] != 0) | (wage_df["ændringer_trin"] != 0))
    ]

    items_df = items_df.merge(
        tjenestenumre_df[["Tjenestenummer", "Personale_gruppe", "Ansaettelsestype"]],
        on="Tjenestenummer",
        how="left",
    )

    items = ats_helpers.item_df_to_item_list(item_df=items_df)

    return items
