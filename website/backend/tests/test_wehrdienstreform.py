"""Wehrdienst, Zivildienst und Heeresgerät folgen den Primärquellen.

Anlass (27.12.2026): Der Nationalrat hat die Wehrdienstreform beschlossen. Ein
Fakt nannte weiter nur sechs Monate und die Reform als Vorschlag, ein zweiter
kündigte „insgesamt neun Monate“ für alle an. Beides führt in die Irre: Der
Grundwehrdienst bleibt bei sechs Monaten, neu ist ein Pflichtdienst danach, und
er trifft nur, wer ab 1.1.2027 erstmals als tauglich befunden wird.

Quellen, gelesen am 27.12.2026 (Seite = Seite im PDF):

  Wehrdienst       Wehrdienstreformgesetz, Beschluss 236/BNR (740 d.B.,
                   XXVIII. GP), Nationalrat 9.12.2026, Bundesrat 16.12.2026.
                   § 20 Abs. 2 WG: sechs Monate (S. 2); § 23: Zeitsoldat ein
                   oder drei Monate, 60 Tage Milizübungen (S. 3); § 60 Abs. 2u:
                   in Kraft mit 1.1.2027 (S. 5); § 61 Abs. 38: nur ab 1.1.2027
                   erstmals Taugliche (S. 5). Die Regierungsvorlage 735 d.B.
                   wurde am 18.11.2026 zurückgezogen
  Regelfall        11934/BR d.B., S. 8: ein Monat für die „überwiegende
                   Mehrheit“
  Zivildienst      Beschluss 238/BNR (1203/A), S. 1: § 1 Abs. 5 Z 1 ZDG;
                   11933/BR d.B.: 15.000 minus 7,5 % sind 13.875
  Abstimmung       Parlamentskorrespondenz Nr. 1211 vom 9.12.2026
  Einrückung       wehrdienst.bundesheer.at: frühestens ab September 2027
  AW169            Landesverteidigungsbericht 2026/2027 (III-360 d.B.), S. 50;
                   BMLV, Artikel 11199 (Vertrag 20.12.2021) und 11671 (Option)
  Eurofighter      ebenda, S. 52 und 54; Rechnungshof, Reihe BUND 2013/2
                   (Vergleich vom 24.6.2007). Für ein Ende des
                   Wartungsvertrags 2027 fand sich kein Beleg

Keine Netzabfrage, kein Modell.
"""

import asyncio
import json
import re
from pathlib import Path

import pytest

from services import sicherheitspolitik_pack as dienst
from services import synthesizer
from services._struct_marker import has_false_verdict_override
from services._topic_match import substring_or_composite_match

FAKTEN = {f["id"]: f for f in json.loads(
    Path(dienst.STATIC_JSON_PATH).read_text(encoding="utf-8"))["facts"]}
DAUER = "wehrpflicht_grundwehrdienst_at_2026"
DEBATTE = "wehrpflicht_reform_debatte_2026"
HEER = "bundesheer_personal_krise_2026"


def _texte(fid):
    """Alles, was der Fakt behauptet; Trigger und Formulierungen sind Eingaben."""
    f = FAKTEN[fid]
    return [f["scope"], f["headline"], f["source_label"],
            *(v for v in f["data"].values() if isinstance(v, str)),
            *f["context_notes"]]


def _treffer(claim):
    return {fid for fid, f in FAKTEN.items()
            if substring_or_composite_match(f, claim.lower())}


def _saetze(text):
    return re.split(r"(?<=[^\d]\.)\s+(?=[A-ZÄÖÜ(])", text)


@pytest.mark.parametrize("fid, alt", [
    (DAUER, "ACHTUNG Termin"),
    (DAUER, "Künftige Änderung"),
    (DAUER, "Bis dahin gilt"),
    (DAUER, "Fakt-Refresh"),
    (DAUER, "6 + 3 = 9"),
    (DEBATTE, "DEBATTEN-DISKURS 2024"),
    (DEBATTE, "Tanner ÖVP-Vorschlag"),
    (DEBATTE, "Bundesgendarmerie"),
    (DEBATTE, "KEINE neue Volksbefragung"),
    (HEER, "AW189"),
    (HEER, "Vertrag 2022"),
    (HEER, "bis 2027 —"),
    (HEER, "Bundesrechnungshof"),
    (HEER, "Investitions-Stau"),
])
def test_ueberholte_oder_unbelegte_angabe_ist_weg(fid, alt):
    assert alt not in " | ".join(_texte(fid))


@pytest.mark.parametrize("fid, feld, belegt", [
    (DAUER, "kernsatz_fuer_synthesizer",
     "in Kraft mit 1. Jänner 2027; Nationalrat 9.12.2026, Bundesrat 16.12.2026"),
    (DAUER, "kernsatz_fuer_synthesizer",
     "Der Grundwehrdienst selbst bleibt bei sechs Monaten"),
    (DAUER, "kernsatz_fuer_synthesizer", "für sie später 60 Tage Milizübungen"),
    (DAUER, "kernsatz_fuer_synthesizer", "DREI Monate für alle übrigen"),
    (DAUER, "kernsatz_fuer_synthesizer", "frühestens ab September 2027"),
    (DAUER, "kernsatz_fuer_synthesizer",
     "weniger als 13.875 Wehrpflichtige den Grundwehrdienst angetreten"),
    (DAUER, "kernsatz_fuer_synthesizer",
     "ab dem 1. Jänner des übernächsten Jahres"),
    (DEBATTE, "wehrdienst_dauer", "§ 20 Abs. 2 Wehrgesetz 2001"),
    (DEBATTE, "wehrdienst_dauer", "ab 1.1.2027 erstmals mit 'Tauglich'"),
    (DEBATTE, "kernsatz_fuer_synthesizer",
     "am 9.12.2026 mit den Stimmen von ÖVP, SPÖ, NEOS und FPÖ gegen die Grünen"),
    (DEBATTE, "kernsatz_fuer_synthesizer",
     "ÖVP, SPÖ, NEOS und Grüne zu, die FPÖ war dagegen"),
    (HEER, "kernsatz_fuer_synthesizer",
     "der Vertrag über 18 Stück ist vom 20.12.2021"),
    (HEER, "kernsatz_fuer_synthesizer", "11 waren im Juni 2026 ausgeliefert"),
    (HEER, "aufbauplan_2032", "36 Hubschrauber AW169"),
    (HEER, "eurofighter_at", "bis Mitte der 2030er-Jahre geplant"),
    (HEER, "eurofighter_at", "der Vergleich vom 24.6.2007"),
])
def test_belegte_angabe_steht_da(fid, feld, belegt):
    assert belegt in FAKTEN[fid]["data"][feld]


@pytest.mark.parametrize("fid", [DAUER, DEBATTE])
def test_pflichtdienst_steht_nie_ohne_personenkreis(fid):
    """Ohne den Stichtag liest das Modell die Reform als Pflicht für alle."""
    stellen = 0
    for text in _texte(fid):
        if re.search(r"Zeitsoldat|Pflichtdienst", text):
            stellen += 1
            assert re.search(r"ab (?:dem )?1\.(?:1\.| Jänner )2027", text), text
            assert "erstmals" in text.lower(), text
    assert stellen >= 3


@pytest.mark.parametrize("fid", [DAUER, DEBATTE])
def test_elf_monate_zivildienst_stehen_nie_ohne_bedingung(fid):
    stellen = 0
    for text in _texte(fid):
        for satz in _saetze(text):
            if re.search(r"\b(?:elf|11) Monate", satz, re.I):
                stellen += 1
                assert re.search(r"\berst,? wenn|steigt er erst", satz), satz
    assert stellen >= 1


def test_neun_monate_gelten_nie_als_dauer_des_grundwehrdienstes():
    for fid in (DAUER, DEBATTE):
        for text in _texte(fid):
            assert not re.search(
                r"Grundwehrdienst(?:es)? (?:um|auf) [^.;]*(?:neun|9) Monate",
                text), text
    assert "als Dauer des Grundwehrdienstes stimmt sie nicht" in (
        FAKTEN[DAUER]["data"]["kernsatz_fuer_synthesizer"])


def test_schwelle_folgt_aus_der_planungszahl():
    """11933/BR d.B.: 15.000 im Kalenderjahr, um mehr als 7,5 % darunter."""
    daten = FAKTEN[DAUER]["data"]
    assert daten["zivildienst_schwelle_antritte"] == 15000 * 925 // 1000
    assert "13.875" in daten["kernsatz_fuer_synthesizer"]


def test_zahlenfelder_widersprechen_dem_text_nicht():
    daten = FAKTEN[DAUER]["data"]
    assert daten["grundwehrdienst_monate"] == 6
    assert daten["zivildienst_monate"] == 9
    assert daten["zeitsoldat_monate_reform_2027"] == [1, 3]
    assert daten["miliz_uebungstage_bei_einem_monat"] == 60
    assert "grundwehrdienst_ab_2027_monate_gesamt" not in daten


@pytest.mark.parametrize("fid", [DAUER, DEBATTE, HEER])
def test_kernsatz_erzwingt_kein_urteil(fid):
    """Der Fakt soll einordnen, nicht das Urteil per Marker festlegen."""
    assert not has_false_verdict_override(
        FAKTEN[fid]["data"]["kernsatz_fuer_synthesizer"])


def test_trigger_kennt_keinen_aw189():
    assert "aw189" not in json.dumps(FAKTEN[HEER]).lower()


@pytest.mark.parametrize("claim, fid", [
    *((c, DAUER) for c in FAKTEN[DAUER]["claim_phrasings_handled"]),
    *((c, DEBATTE) for c in FAKTEN[DEBATTE]["claim_phrasings_handled"]),
    ("Muss mein Sohn jetzt länger zum Bundesheer?", DAUER),
    ("Muss ich ab 2027 länger zum Heer?", DAUER),
    ("Wird der Wehrdienst verlängert?", DAUER),
    ("Zivis müssen ab 2027 elf Monate dienen", DAUER),
    ("Der Zivildienst wird länger", DAUER),
    ("Milizübungen sind ab 2027 Pflicht", DAUER),
    ("Die Wehrdienstreform gilt auch für alle, die schon tauglich sind", DAUER),
])
def test_claim_erreicht_den_fakt(claim, fid):
    assert fid in _treffer(claim)


@pytest.mark.parametrize("claim", [
    "Die Pensionsreform gilt ab 2027",
    "Lehrer müssen ab 2027 länger arbeiten",
    "Zivilisten leiden länger unter dem Krieg",
    "Das Bundesheer fliegt länger mit Eurofightern",
    "Der Zivilschutz wird reformiert",
    "Die Impfpflicht gilt ab 2027",
])
def test_fremder_claim_zieht_den_fakt_nicht(claim):
    assert DAUER not in _treffer(claim)


@pytest.mark.parametrize("claim, noetig", [
    ("Muss mein Sohn jetzt länger zum Bundesheer?",
     ["ab 1.1.2027 erstmals als tauglich", "60 Tage Milizübungen"]),
    ("Der Wehrdienst dauert ab 2027 neun Monate",
     ["ab 1.1.2027 erstmals als tauglich", "60 Tage Milizübungen",
      "als Dauer des Grundwehrdienstes stimmt sie nicht"]),
    ("Der Zivildienst dauert jetzt elf Monate",
     ["auch nach der Reform neun Monate", "weniger als 13.875"]),
    ("Zivis müssen ab 2027 elf Monate dienen",
     ["der Zivildienst als Ersatzdienst NEUN Monate",
      "Elf Monate Zivildienst kommen erst, wenn"]),
    ("Die Wehrdienstreform gilt auch für alle, die schon tauglich sind",
     ["wer schon vorher als tauglich befunden wurde, bleibt"]),
    ("Wie lange dauert der Grundwehrdienst in Österreich?",
     ["Der Grundwehrdienst dauert SECHS Monate", "neu ist der Pflichtdienst"]),
])
def test_prompt_fenster_enthaelt_die_antwort(claim, noetig):
    """Das Modell sieht nur einen Ausschnitt, gewählt nach Claim-Wörtern.

    Ein Satz, der die Reform nennt, aber kein Wort der Frage, fällt weg. So
    fehlte sie zuerst ausgerechnet bei „Muss mein Sohn jetzt länger …“.
    """
    ergebnisse = asyncio.run(dienst.search_sicherheitspolitik(
        {"original_claim": claim}))["results"]
    terme = synthesizer._prompt_claim_terms({}, claim)
    erstes = synthesizer.nach_claim_abdeckung(ergebnisse, terme)[0]
    prompt = " ".join(
        synthesizer._claim_centered_truncate(
            erstes[feld], terme, synthesizer.prompt_budget(feld, 0))
        for feld in ("display_value", "description"))
    for stelle in noetig:
        assert stelle in prompt, prompt


def test_kopfkommentar_nennt_die_reform():
    assert "Wehrdienstreform" in dienst.__doc__
