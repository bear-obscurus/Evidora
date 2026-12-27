"""Budgetzahlen des Bundesheers stimmen mit ihren Primärquellen überein.

Anlass: Beim Korrigieren der Personalzahlen (#364, 27.12.2026) fielen im selben
Fakt Budgetangaben auf, die nicht zu den gelesenen Berichten passten. Die Zahl
für das „BIP 2024“ lag beim BIP des Jahres 2022, das genannte Budget 2024 fand
sich in keiner Quelle, beim BIP-Anteil fehlte die Zählweise (mit oder ohne
Pensionen, welches BIP-Jahr), und ein Zielwert galt als beschlossen.

Quellen, gelesen am 27.12.2026 (Seite = Seite im PDF):

  Auszahlungen 2024   Rechnungshof, Bundesrechnungsabschluss 2024, Zahlenteil
                      UG 14, S. 8: veranschlagt 4.015.000.000,00,
                      ausgezahlt 4.041.647.173,00
  Anteil am BIP 2024  Budgetdienst, UG 14 Budget 2024, S. 9, Tabelle 1:
                      4.015 + 785 Pensionen = 4.800; 0,95 % von 505 Mrd.,
                      1,07 % von 447,2 Mrd. (BIP 2022)
  Plan 2025, 2026     Budgetdienst, UG 14 Budgets 2025 und 2026, S. 10,
                      Tabelle 3: 1,13 % und 1,18 %, mit Pensionen
  BIP 2024, COFOG     Eurostat nama_10_gdp (499.949,9 Mio.), gov_10a_exp (0,7 %)
  Zeitreihe           SIPRI Milex 1949-2025, Blatt „Share of GDP“
  EU-27               Europäische Verteidigungsagentur, Defence Data
                      2024-2025, S. 4: 1,9 % (2024)
  NATO                Ausgabe Juli 2026, Tabelle 3, S. 7: 2024 gesamt 2,65 %,
                      Europa und Kanada 1,96 %
  1,5 %               Erläuterungen zu 1744 d.B. (XXVII. GP), S. 19: „in
                      Richtung 1,5%“; Landesverteidigungsbericht 2023, S. 57:
                      bis 2028. Das LV-FinG selbst nennt keine Quote (RIS,
                      Fassung vom 27.12.2026)
  2 % bis 2032        Landesverteidigungsbericht 2026/2027 (III-360 d.B.),
                      S. 84 bis 87, mit Zitat aus dem Regierungsprogramm;
                      Abbildung 28: 12.134,70 mit, 11.009,65 ohne Pensionen
  Tauglichkeit        Statistik Austria, Jahrbuch der Gesundheitsstatistik
                      2022, S. 18; Jahrbuch 2023, S. 18 (keine Daten mehr)

Keine Netzabfrage, kein Modell.
"""

import asyncio
import json
import re
from pathlib import Path

import pytest

from services import sicherheitspolitik_pack as dienst
from services._struct_marker import has_false_verdict_override
from services._topic_match import substring_or_composite_match

FAKTEN = {f["id"]: f for f in json.loads(
    Path(dienst.STATIC_JSON_PATH).read_text(encoding="utf-8"))["facts"]}
HEER = "bundesheer_personal_krise_2026"
WEHRPFLICHT = "wehrpflicht_reform_debatte_2026"
BUDGET = FAKTEN[HEER]["data"]["verteidigungsbudget_2024"]


def _texte(fid):
    """Alles, was der Fakt behauptet; Trigger und Formulierungen sind Eingaben."""
    f = FAKTEN[fid]
    return [f["scope"], f["headline"], f["source_label"],
            *f["data"].values(), *f["context_notes"]]


def _trifft(claim):
    return substring_or_composite_match(FAKTEN[HEER], claim.lower())


def _zahl(text):
    return float(text.replace(".", "").replace(",", "."))


@pytest.mark.parametrize("fid, alt", [
    (HEER, "4,4 Mrd"),
    (HEER, "445 Mrd"),
    (HEER, "6,7 Mrd"),
    (HEER, "stabilem BIP"),
    (HEER, "1,0 %"),
    (HEER, "2,2 %"),
    (HEER, "EU-NATO"),
    (HEER, "~0,6 %"),
    (HEER, "RAND"),
    (HEER, "historische Reihe Statistik Austria"),
    (HEER, "BMF Bundesvoranschlag"),
    (HEER, "2023-2032 beschlossen"),
    (WEHRPFLICHT, "78 %"),
    (WEHRPFLICHT, "Stellungs-Statistik"),
])
def test_unbelegte_angabe_ist_weg(fid, alt):
    assert alt not in " | ".join(_texte(fid))


@pytest.mark.parametrize("fid, feld, belegt", [
    (HEER, "verteidigungsbudget_2024",
     "4.041,6 Mio EUR ausgezahlt, 4.015 Mio EUR veranschlagt"),
    (HEER, "verteidigungsbudget_2024",
     "0,95 % des für 2024 erwarteten BIP (505 Mrd EUR)"),
    (HEER, "verteidigungsbudget_2024",
     "1,07 % des BIP 2022 (447,2 Mrd EUR)"),
    (HEER, "verteidigungsbudget_2024",
     "1,13 % (2025) und 1,18 % (2026)"),
    (HEER, "verteidigungsbudget_2024",
     "EU-27 1,9 % (Europäische Verteidigungsagentur)"),
    (HEER, "verteidigungsbudget_2024",
     "Kanada 1,96 %, NATO gesamt 2,65 % (NATO, Juli 2026)"),
    (HEER, "verteidigungsbudget_2024",
     "1990 1,20 %, 2000 0,98 %, 2010 0,83 %, 2020 0,89 %, "
     "2024 0,99 %, 2025 1,10 %"),
    (HEER, "aufbauplan_2032",
     "2 % des BIP bis 2032, mit Pensionen"),
    (HEER, "aufbauplan_2032",
     "zusammen 5,25 Mrd EUR mehr"),
    (HEER, "aufbauplan_2032",
     "ohne BIP-Quote"),
    (HEER, "aufbauplan_2032",
     "Landesverteidigungsbericht 2023 als Zielwert für 2028"),
    (HEER, "aufbauplan_2032",
     "12,13 Mrd EUR mit Pensionen nötig, 11,01 Mrd EUR ohne "
     "Pensionen (1,81 % des BIP)"),
    (WEHRPFLICHT, "wehrdienst_dauer",
     "79,8 % tauglich, 3,4 % vorübergehend untauglich, 16,9 % untauglich"),
])
def test_belegte_angabe_steht_mit_jahr_und_zaehlweise_da(fid, feld, belegt):
    assert belegt in FAKTEN[fid]["data"][feld]


def test_anteile_folgen_aus_den_genannten_betraegen():
    """Rechnet die Anteile aus den Beträgen nach, die im selben Text stehen."""
    ausgezahlt, voranschlag, pensionen, summe = (
        _zahl(re.search(muster, BUDGET).group(1)) for muster in (
            r"([\d.,]+) Mio EUR ausgezahlt", r"([\d.,]+) Mio EUR veranschlagt",
            r"([\d.,]+) Mio EUR Heerespensionen",
            r"kam der Voranschlag auf ([\d.,]+) Mio EUR"))
    assert voranschlag + pensionen == summe
    paare = re.findall(r"([\d,]+) % des [^()]*BIP[^()]*\(([\d,]+) Mrd EUR\)",
                       BUDGET)
    assert len(paare) == 2
    for prozent, bip in paare:
        assert round(summe / _zahl(bip) / 10, 2) == _zahl(prozent)
    bip_2024 = _zahl(re.search(r"BIP 2024 von ([\d,]+) Mrd", BUDGET).group(1))
    assert round(ausgezahlt / bip_2024 / 10, 1) == 0.8


def test_ein_prozent_steht_nie_ohne_zaehlweise():
    """„1 % des BIP“ stimmt nur mit den Heerespensionen."""
    stellen = 0
    for text in _texte(HEER):
        for m in re.finditer(r"rund 1 %", text):
            stellen += 1
            umfeld = text[max(0, m.start() - 260):m.end() + 60]
            assert "ension" in umfeld or "Aussagen wie" in umfeld, umfeld
    assert stellen >= 4


def test_zwei_prozent_sind_ueberall_ein_ziel():
    """Ohne den Zusatz liest das Modell das Ziel als Stand."""
    stellen = 0
    for text in _texte(HEER):
        for m in re.finditer(r"(?<![\d,])2 %(?! BIP)", text):
            stellen += 1
            umfeld = text[max(0, m.start() - 90):m.end() + 90]
            assert re.search(r"Ziel|ziel|wären", umfeld), umfeld
    assert stellen >= 5


def test_anderthalb_prozent_gelten_nicht_als_beschlossen():
    for text in _texte(HEER):
        if "1,5 %" in text:
            assert "Erläuterungen" in text and "Quote" in text, text[:120]


def test_kernsatz_erzwingt_kein_urteil():
    """Der Fakt soll einordnen, nicht das Urteil per Marker festlegen."""
    kernsatz = FAKTEN[HEER]["data"]["kernsatz_fuer_synthesizer"]
    assert not has_false_verdict_override(kernsatz)


@pytest.mark.parametrize("claim", [
    *FAKTEN[HEER]["claim_phrasings_handled"],
    "Wie hoch ist das Verteidigungsbudget in Österreich?",
    "Das Bundesheer kostet uns 4 Milliarden im Jahr",
    "Österreichs Verteidigungsausgaben sind zu hoch",
    # Die widerlegten Zahlen müssen den Fakt weiter erreichen.
    "Das Bundesheer bekam 2024 4,4 Milliarden Euro",
    "Der Aufbauplan 2032 plant 1,5 Prozent des BIP für das Bundesheer",
])
def test_claim_erreicht_den_fakt(claim):
    assert _trifft(claim)


@pytest.mark.parametrize("claim", [
    "Das deutsche Verteidigungsbudget beträgt 90 Milliarden Euro",
    "Die Verteidigungsausgaben der USA steigen auf eine Billion Dollar",
    "Österreich zahlt vier Milliarden Euro für Pensionen",
    "Das Budget der Stadt Wien beträgt 20 Milliarden Euro",
])
def test_fremder_claim_zieht_den_fakt_nicht(claim):
    assert not _trifft(claim)


def test_dienst_liefert_die_neuen_zahlen():
    aus = asyncio.run(dienst.search_sicherheitspolitik({
        "original_claim": "Österreich gibt 2 Prozent des BIP für das "
                          "Bundesheer aus"}))
    text = " ".join(r["display_value"] + r["description"] + r["source"]
                    for r in aus["results"])
    assert "Ziel des Regierungsprogramms, nicht der Stand" in text
    assert "4.041,6 Mio EUR ausgezahlt" in text
    assert "4,4 Mrd" not in text


def test_kopfkommentar_nennt_die_alten_angaben_nicht():
    for alt in ("1,0 % BIP", "1,5 % BIP"):
        assert alt not in dienst.__doc__
