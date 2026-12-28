"""Abstimmungen im Nationalrat: Das genannte Gesetz kommt in den Prompt.

Anlass (28.12.2026): Die Jahreszahl im Claim war Jahresfilter und Suchwort
zugleich. „Der Nationalrat hat das Informationsfreiheitsgesetz 2024 beschlossen“
lieferte fünf andere Gesetze mit „2024“ im Titel. An 1.214 Sätzen dieser Form
stand das genannte Gesetz 461-mal unter den ersten drei, seither 1.078-mal.

Eine Zahl ist jetzt kein Treffer mehr, sie entscheidet nur bei Gleichstand.
Ausnahme: Fragt der Claim nach einem Klub, der allein stand, genügt sie weiter.

Der Prompt nimmt je Quelle drei Ergebnisse, darum zählen hier die ersten drei.
Keine Netzabfrage, kein Modell.
"""

import asyncio
import json
from pathlib import Path

import pytest

from services import abstimmungen

SEITE = "https://www.parlament.gv.at/gegenstand/"
JE_URL = {e["url"]: e for e in json.loads(
    Path(abstimmungen.STATIC_JSON_PATH).read_text(encoding="utf-8"))["entries"]}


def _suche(claim):
    r = asyncio.run(abstimmungen.search_abstimmungen({"claim": claim}))["results"]
    return [x["url"] for x in r if x["indicator"] == "parl_voting"]


# Satz und die Gegenstände, von denen einer gemeint ist. Die Reihe stand fest,
# bevor sie zum ersten Mal gegen den neuen Code lief.
GENANNT = [
    ("Der Nationalrat hat das Informationsfreiheitsgesetz 2024 beschlossen",
     ["XXVII/I/2238"]),
    ("Das Hass-im-Netz-Bekämpfungs-Gesetz wurde 2020 im Nationalrat beschlossen",
     ["XXVII/I/481"]),
    ("Die FPÖ stimmte 2025 im Nationalrat gegen das Teilpensionsgesetz",
     ["XXVIII/I/137"]),
    ("2022 wurde das Glücksspielgesetz im Nationalrat mit Mehrheit angenommen",
     ["XXVII/I/1777"]),
    ("Das Tierschutzgesetz wurde 2018 vom Nationalrat einstimmig beschlossen",
     ["XXVI/A/402"]),
    ("Die SPÖ hat 2023 gegen das ORF-Beitrags-Gesetz gestimmt", ["XXVII/I/2082"]),
    ("2018 beschlossen ÖVP und FPÖ im Nationalrat ein strengeres Waffengesetz",
     ["XXVI/I/379"]),
    ("Das Suchtmittelgesetz hat der Nationalrat 2021 gegen die Stimmen der FPÖ "
     "beschlossen", ["XXVII/A/2065", "XXVII/I/1177"]),
    ("Alle Parteien stimmten 2024 im Nationalrat für das Zivildienstgesetz",
     ["XXVII/I/2609"]),
    ("Das Digitalsteuergesetz wurde 2022 im Nationalrat beschlossen",
     ["XXVII/I/1026"]),
    ("Im Februar 2019 beschloss der Nationalrat das Arbeitsruhegesetz, die SPÖ "
     "stimmte dagegen", ["XXVI/A/606"]),
    ("Das Sterbeverfügungsgesetz wurde 2021 mit den Stimmen der Grünen beschlossen",
     ["XXVII/I/1177"]),
    ("Die NEOS stimmten 2022 gegen das Klimabonusgesetz",
     ["XXVII/A/2663", "XXVII/I/1292"]),
    ("Das Nichtraucherschutzgesetz wurde 2019 im Nationalrat gegen die FPÖ "
     "beschlossen", ["XXVI/A/859"]),
    ("Der Nationalrat hat 2025 das Stromkosten-Ausgleichsgesetz verabschiedet, die "
     "Grünen waren dagegen", ["XXVIII/A/460"]),
    ("Das Universitätsgesetz wurde 2021 mit den Stimmen von ÖVP und Grünen im "
     "Nationalrat beschlossen", ["XXVII/I/945"]),
]


@pytest.mark.parametrize("claim,gemeint", GENANNT)
def test_das_genannte_gesetz_ist_unter_den_ersten_drei(claim, gemeint):
    assert {SEITE + g for g in gemeint} & set(_suche(claim)[:3])


@pytest.mark.parametrize("claim", [
    "Der Nationalrat hat 2024 das Bargeldverbot beschlossen",
    "Die Grünen stimmten 2021 im Nationalrat für eine Vermögenssteuer",
    "Der Nationalrat hat 2025 den NATO-Beitritt abgelehnt",
    "Die FPÖ hat 2019 im Nationalrat für die Todesstrafe gestimmt",
])
def test_ein_gleiches_jahr_ist_kein_beleg(claim):
    """Zu diesen Gesetzen gibt es keinen Eintrag; ein fremdes hilft niemandem."""
    assert abstimmungen.claim_mentions_voting_cached(claim)
    assert _suche(claim) == []


def test_die_zahl_im_titel_entscheidet_bei_gleichstand():
    """Die Budgets 2025 und 2026 wurden am selben Tag beschlossen."""
    erster = _suche("Der Nationalrat hat das Bundesfinanzgesetz 2025 beschlossen")[0]
    assert JE_URL[erster]["betreff"].startswith("Bundesfinanzgesetz 2025")


@pytest.mark.parametrize("klub,jahr", [("FPÖ", 2021), ("SPÖ", 2022), ("NEOS", 2023)])
def test_einzige_gegenstimme_findet_belege_auch_ohne_gesetzesnamen(klub, jahr):
    treffer = _suche(f"Die {klub} stimmte {jahr} im Nationalrat als einzige Partei dagegen")
    assert treffer
    for u in treffer:
        assert [klub] in (JE_URL[u]["dagegen"], JE_URL[u]["dafuer"])


def test_einzige_gegenstimme_zeigt_kein_gesetz_bei_dem_der_klub_nicht_allein_war():
    """Gab es im Datensatz keinen solchen Fall, standen hier fünf beliebige Gesetze."""
    assert not any(e["dagegen"] == ["GRÜNE"] and e["datum"].endswith("2024")
                   for e in JE_URL.values())
    assert _suche("Die Grünen stimmten 2024 im Nationalrat als einzige Partei dagegen") == []


# --- Das Gesetz wurde in einem anderen Jahr beschlossen, als der Claim nennt ---
#
# Der Jahresfilter blendete es aus: „Informationsfreiheitsgesetz 2023“ (falsch,
# beschlossen 2024) und „Bundesfinanzgesetz 2024“ (richtig, beschlossen 2023)
# fanden nichts. An 492 Sätzen mit falschem Jahr kam das Gesetz 0-mal, seither
# 489-mal unter die ersten drei.

def _ergebnisse(claim):
    r = asyncio.run(abstimmungen.search_abstimmungen({"claim": claim}))["results"]
    return [x for x in r if x["indicator"] == "parl_voting"]


ANDERES_JAHR = [
    ("Der Nationalrat hat das Informationsfreiheitsgesetz 2023 beschlossen",
     "XXVII/I/2238", 2023, 2024),
    ("Der Nationalrat hat das Informationsfreiheitsgesetz am 6. Oktober 2023 "
     "beschlossen", "XXVII/I/2238", 2023, 2024),
    ("Der Nationalrat hat das Sterbeverfügungsgesetz 2022 beschlossen",
     "XXVII/I/1177", 2022, 2021),
    ("Der Nationalrat hat das Hass-im-Netz-Bekämpfungs-Gesetz 2021 beschlossen",
     "XXVII/I/481", 2021, 2020),
    ("Das Teilpensionsgesetz wurde 2024 im Nationalrat beschlossen",
     "XXVIII/I/137", 2024, 2025),
    ("Das Glücksspielgesetz wurde 2020 vom Nationalrat verabschiedet",
     "XXVII/I/1777", 2020, 2022),
]


@pytest.mark.parametrize("claim,gemeint,genannt,abgestimmt", ANDERES_JAHR)
def test_falsches_jahr_findet_den_gegenbeleg(claim, gemeint, genannt, abgestimmt):
    erster = _ergebnisse(claim)[0]
    assert erster["url"] == SEITE + gemeint
    assert erster["display_value"].startswith(
        f"Die Behauptung nennt {genannt}, abgestimmt wurde {abgestimmt}. ")
    assert "nicht ausgeschlossen" in erster["description"]


@pytest.mark.parametrize("claim,titel,abgestimmt", [
    ("Der Nationalrat hat das Bundesfinanzgesetz 2024 beschlossen",
     "Bundesfinanzgesetz 2024", 2023),
    ("Der Nationalrat hat das Bundesfinanzgesetz 2023 beschlossen",
     "Bundesfinanzgesetz 2023", 2022),
    ("Das Budgetbegleitgesetz 2023 wurde im Nationalrat beschlossen",
     "Budgetbegleitgesetz 2023", 2022),
    ("Der Nationalrat hat das Bundesfinanzgesetz 2026 beschlossen",
     "Bundesfinanzgesetz 2026", 2025),
    ("Das Buchpreisbindungsgesetz 2023 wurde im Nationalrat einstimmig beschlossen",
     "Buchpreisbindungsgesetz 2023", 2022),
])
def test_das_jahr_im_namen_ist_nicht_das_jahr_der_abstimmung(claim, titel, abgestimmt):
    """Der Hinweis darf hier nicht nach einem Widerspruch klingen."""
    e = next(x for x in _ergebnisse(claim)[:3]
             if JE_URL[x["url"]]["betreff"].startswith(titel))
    assert e["display_value"].startswith(
        f"{titel[-4:]} steht im Titel des Gesetzes, abgestimmt wurde {abgestimmt}. ")
    assert "Die Behauptung nennt" not in e["display_value"]


def test_was_im_genannten_jahr_passt_bleibt_ohne_hinweis_und_allein():
    """2022, 2023 und 2024 gab es je eine Abstimmung zum Klimabonus."""
    for jahr in (2022, 2023, 2024):
        treffer = _ergebnisse(f"Der Nationalrat hat das Klimabonusgesetz {jahr} beschlossen")
        assert treffer
        for x in treffer:
            assert x["year"] == str(jahr)
            assert "abgestimmt wurde" not in x["display_value"]


@pytest.mark.parametrize("jahr", [2017, 2026])
def test_eine_luecke_im_datensatz_wird_kein_gegenbeweis(jahr):
    """Der Snapshot beginnt im Dezember 2017 und endet im April 2026. Fehlt dort
    ein Beschluss, heißt das nichts; ein Hinweis auf ein anderes Jahr täte so."""
    tage = [abstimmungen._datum_key(e["datum"]) for e in JE_URL.values()]
    assert jahr in (min(tage)[0], max(tage)[0])
    assert _suche(f"Der Nationalrat hat das Teilpensionsgesetz {jahr} beschlossen") == []


@pytest.mark.parametrize("claim", [
    "Der Nationalrat hat 2023 ein Gesetz gegen Obdachlose beschlossen",
    "Die SPÖ stimmte 2025 im Nationalrat gegen ein Gesetz zur Erbschaftssteuer",
    "Der Nationalrat hat am 6. Oktober 2023 das Bargeldverbot beschlossen",
])
def test_allerweltswoerter_holen_nichts_aus_anderen_jahren(claim):
    jahr = "2025" if "2025" in claim else "2023"
    assert all(x["year"] == jahr for x in _ergebnisse(claim))


def test_andere_jahre_verdraengen_nichts_aus_dem_genannten():
    """Zwei Budgetrahmen aus 2023 und einer mit 2023 im Namen: alle drei bleiben."""
    drei = [JE_URL[u] for u in _suche(
        "Der Nationalrat hat das Bundesfinanzrahmengesetz 2023 beschlossen")[:3]]
    assert sorted(e["datum"][-4:] for e in drei) == ["2022", "2023", "2023"]
