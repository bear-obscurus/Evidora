"""Belege zu Volksbegehren werden gefunden, und die Erfolgszahl kommt mit.

Anlass (Live-Prüfung 28.12.2026): Zu „Die meisten Volksbegehren haben die
nötige Zahl an Unterschriften erreicht" lag „81 von 109" im Pack, der Trigger
traf aber nicht. Der Dienst „BMI Volksbegehren" nannte nur die Gesamtzahl 109,
und das Modell erfand „nur 22 von 109". „Volksbegehren kann man auch online
unterschreiben" blieb dreimal ``unverifiable``: Die Angabe stand als Punkt 6 in
einem Fakt über EU-Bürgerinitiativen.

Quellen, gelesen am 28.12.2026:

  Schwelle, online, E-Mail  parlament.gv.at/beteiligen/wissenswertes/volksbegehren
  ID Austria, eIDAS, Ausland  BMI, Volksbegehren (bmi.gv.at/411)
  Anteile, Lage vor 2018    Parlament, Fachdossier „Wie hat sich die Nutzung von
                            Volksbegehren seit 2018 verändert?"

Keine Netzabfrage, kein Modell.
"""

import asyncio
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from services import demokratie_pack, synthesizer, volksbegehren  # noqa: E402
from services._struct_marker import has_false_verdict_override  # noqa: E402

DATEN = Path(demokratie_pack.STATIC_JSON_PATH).parent
WIRKUNG = "volksbegehren_wirkung_empirie_2026"
ONLINE = "volksbegehren_online_2018"
FAKTEN = {f["id"]: f for f in json.loads(
    (DATEN / "demokratie_pack.json").read_text(encoding="utf-8"))["facts"]}
LISTE = json.loads(
    (DATEN / "volksbegehren.json").read_text(encoding="utf-8"))["entries"]

# Vor den Triggern geschrieben, so wie Menschen tippen
WIRKUNG_PROBEN = [
    "Die meisten Volksbegehren in Österreich haben die nötige Zahl an Unterschriften erreicht",
    "Die meisten Volksbegehren scheitern an den 100.000 Unterschriften",
    "Kaum ein Volksbegehren schafft es in den Nationalrat",
    "Volksbegehren bringen eh nichts",
    "Ein Volksbegehren braucht 100.000 Unterschriften, damit es im Parlament landet",
    "Das Parlament muss ein Volksbegehren umsetzen, wenn genug Leute unterschreiben",
    "Wie viele Volksbegehren haben die Hürde geschafft?",
    "Die Regierung kann Volksbegehren einfach ignorieren",
    "Volksbegehren landen in Österreich meistens in der Schublade",
    "Nur jedes fünfte Volksbegehren kommt ins Parlament",
    "Seit 1964 waren 81 Volksbegehren erfolgreich",
    "Ab wie vielen Unterschriften muss ein Volksbegehren behandelt werden?",
]
ONLINE_PROBEN = [
    "Volksbegehren kann man in Österreich auch online unterschreiben",
    "Für ein Volksbegehren muss man persönlich aufs Gemeindeamt gehen",
    "Kann ich ein Volksbegehren mit der ID Austria unterschreiben?",
    "Volksbegehren kann man mit der Handysignatur unterstützen",
    "Ein Volksbegehren darf man nur in der eigenen Gemeinde unterschreiben",
    "Auslandsösterreicher können Volksbegehren nicht unterschreiben",
    "Volksbegehren kann man vom Handy aus unterschreiben",
    "Volksbegehren unterschreiben geht nur auf Papier",
    "Die meisten Unterschriften für Volksbegehren kommen heute übers Internet",
    "Seit 2018 kann man Volksbegehren im Internet unterschreiben",
]
FREMD = [
    "Über 100.000 Menschen haben die Petition gegen das Mercosur-Abkommen unterschrieben",
    "Der Nationalrat hat das Gesetz mit großer Mehrheit beschlossen",
    "Mit der ID Austria kann man den Führerschein am Handy herzeigen",
    "In der Schweiz kann man Volksinitiativen online unterschreiben",
    "Die EU-Bürgerinitiative braucht eine Million Unterschriften",
    "Die Wahlkarte kann man online mit der ID Austria beantragen",
    "Bei der Nationalratswahl kann man online wählen",
    "Die Partei hat die nötigen Unterstützungserklärungen für die Wahl nicht erreicht",
    "Kaum ein Gesetz schafft es ohne Änderung durch den Nationalrat",
    "Den Mietvertrag kann man auch online unterschreiben",
]


def _treffer(claim):
    return [f["id"] for f in demokratie_pack._erlaubte_fakten(claim)]


def _bmi(claim):
    return asyncio.run(volksbegehren.search_volksbegehren({"claim": claim}))["results"]


def _prompt(claim):
    """Was das Modell vom ersten Ergebnis des Packs sieht."""
    ergebnisse = asyncio.run(demokratie_pack.search_demokratie(
        {"original_claim": claim}))["results"]
    terme = synthesizer._prompt_claim_terms({}, claim)
    erstes = synthesizer.nach_claim_abdeckung(ergebnisse, terme)[0]
    return " ".join(
        synthesizer._claim_centered_truncate(
            erstes[feld], terme, synthesizer.prompt_budget(feld, 0))
        for feld in ("display_value", "description"))


# ---------------------------------------------------------------- Zuordnung

@pytest.mark.parametrize("claim", WIRKUNG_PROBEN)
def test_frage_nach_der_huerde_findet_den_fakt(claim):
    assert WIRKUNG in _treffer(claim)


@pytest.mark.parametrize("claim", ONLINE_PROBEN)
def test_frage_nach_dem_unterschreiben_findet_den_online_beleg(claim):
    assert ONLINE in _treffer(claim)


@pytest.mark.parametrize("fid", [WIRKUNG, ONLINE])
def test_jede_dokumentierte_formulierung_trifft(fid):
    offen = [c for c in FAKTEN[fid]["claim_phrasings_handled"]
             if fid not in _treffer(c)]
    assert not offen


@pytest.mark.parametrize("claim", FREMD)
def test_fremde_aussage_bleibt_fremd(claim):
    assert not {WIRKUNG, ONLINE} & set(_treffer(claim))


# ------------------------------------------------- Was im Prompt ankommt

@pytest.mark.parametrize("claim, noetig", [
    (WIRKUNG_PROBEN[0], ["81 von 109", "erreichten 81 die nötige Zahl"]),
    (WIRKUNG_PROBEN[1], ["81 von 109 erreichten die nötige Zahl"]),
    (WIRKUNG_PROBEN[5], ["Umsetzen muss er es nicht"]),
    (ONLINE_PROBEN[0], ["seit 1.1.2018 auch online"]),
    (ONLINE_PROBEN[1], ["nicht persönlich auf das Gemeindeamt"]),
    (ONLINE_PROBEN[4], ["in jeder beliebigen Gemeinde"]),
    (ONLINE_PROBEN[5], ["Auch Auslandsösterreicherinnen"]),
    ("Volksbegehren kann man per E-Mail unterschreiben",
     ["Per E-Mail ist es nicht möglich"]),
    (ONLINE_PROBEN[8], ["76,9 %", "38,6 %", "61,4 %"]),
])
def test_das_modell_sieht_die_antwort(claim, noetig):
    prompt = _prompt(claim)
    for stelle in noetig:
        assert stelle in prompt, prompt


def test_kernsatz_erzwingt_kein_urteil():
    assert not has_false_verdict_override(
        FAKTEN[ONLINE]["data"]["kernsatz_fuer_synthesizer"])


def test_beide_fakten_nennen_dieselben_online_anteile():
    """Die Anteile stehen auch im Fakt zur ePartizipation; beide aus dem Dossier."""
    alt = FAKTEN["epartizipation_wirkung_2026"]["data"]["kernsatz_fuer_synthesizer"]
    neu = FAKTEN[ONLINE]["data"]["nutzung"]
    for zahl in ("76,9 %", "38,6 %", "März 2024"):
        assert zahl in alt and zahl in neu


# ------------------------------------------------------- Zählung im Dienst

def test_erfolgszahl_ist_die_des_parlaments():
    """81 von 109, Parlament, Stand 1.1.2026; gerechnet aus der BMI-Liste."""
    assert (volksbegehren._erreicht(LISTE), len(LISTE)) == (81, 109)


@pytest.mark.parametrize("zeitraum, jahr, zahl", [
    ("3.11. - 10.11.1980", 1980, 200_000),
    ("10.5. - 17.5.1982", 1982, 100_000),
    ("25.7. - 31.7.1981", 1981, 200_000),
    ("25.7. - 1.8.1981", 1981, 100_000),
    ("", 1975, 200_000),
    (None, 2020, 100_000),
])
def test_schwelle_ist_die_von_damals(zeitraum, jahr, zahl):
    assert volksbegehren._noetige_zahl({"zeitraum": zeitraum, "jahr": jahr}) == zahl


def test_anti_zwentendorf_erreichte_die_damalige_schwelle_nicht():
    """147.016 Unterschriften 1980: heute genug, damals nicht."""
    e = [x for x in LISTE if x["betreff"].startswith("Anti-Zwentendorf")]
    assert len(e) == 1 and e[0]["anzahl"] == 147016
    assert volksbegehren._erreicht(e) == 0


@pytest.mark.parametrize("claim", [
    WIRKUNG_PROBEN[0],
    "Die meisten Volksbegehren scheitern in Österreich an der Hürde",
    "Kaum ein Volksbegehren in Österreich kommt in den Nationalrat",
    "Wie viele Volksbegehren gab es in Österreich?",
])
def test_dienst_nennt_die_erfolgszahl_zuerst(claim):
    erstes = _bmi(claim)[0]
    assert erstes["indicator"] == "vbg_count_total"
    assert erstes["value"] == 109
    assert "81 davon erreichten die nötige Zahl" in erstes["indicator_name"]
    assert "81 mit der nötigen Zahl an Unterschriften, 28 ohne" in erstes["display_value"]
    # Beschreibungen kommen nur mit 400 Zeichen in den Prompt
    kopf = erstes["description"][:synthesizer.PROMPT_MAX_STR]
    assert "81 von 109" in kopf and "Behandelt heißt nicht umgesetzt" in kopf


def test_mengenaussage_bringt_die_gesamtzahl_auch_bei_titeltreffern():
    """„Asyl" trifft Titel; die Gesamtzahl muss trotzdem vorne stehen."""
    ergebnis = _bmi("Die meisten Volksbegehren in Österreich drehen sich um Asyl europagerecht umsetzen")
    assert ergebnis[0]["indicator"] == "vbg_count_total"
    assert any(e["indicator"] == "vbg_entry" for e in ergebnis)


def test_einzelnes_volksbegehren_bekommt_keine_gesamtzahl():
    ergebnis = _bmi("Das Gentechnik-Volksbegehren 1997 in Österreich hatte 1,2 Millionen Eintragungen")
    assert "vbg_count_total" not in {e["indicator"] for e in ergebnis}
