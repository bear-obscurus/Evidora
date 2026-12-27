"""Personalzahlen des Bundesheers stimmen mit ihren Primärquellen überein.

Anlass: Im Zweiturteil der Zahlen-Messung (27.12.2026) fiel auf, dass der Fakt
46.000 Personen nannte, eine Seite des BMLV aber 47.000 in anderer Aufteilung.
Die genannte „BMLV-Personalstatistik 2024“ war nicht zu finden, und die Lücke
„55.000 minus 46.000“ verglich zwei Zählweisen: Die 55.000 gelten nach
Mobilmachung und ohne Zivilbedienstete.

Quellen, gelesen am 27.12.2026:

  Berufssoldaten   Landesverteidigungsbericht 2024/2025 (III-168 d.B.), 5.3.1:
                   Sep. 2024 2.577 + 9.236 + 2.425
                   Landesverteidigungsbericht 2026/2027 (III-360 d.B.), 5.3.1:
                   März 2026 2.583 + 9.032 + 3.427
  Zivilbedienstete ebenda, 5.3.4: Jän. 2024 7.636, Apr. 2025 8.001,
                   März 2026 8.328
  Grundwehrdiener  ebenda: „etwa 15.000 jährlich“; Parlamentarische
                   Bundesheerkommission, Jahresbericht 2024: 15.544 (2023),
                   ca. 16.000 (2024), ca. 1.000 scheiden früh aus
  Miliz            derselbe Jahresbericht: ca. 21.000 unbefristet,
                   ca. 14.000 befristet Beorderte
  55.000           Nationaler Sicherheitsrat, 23.5.2005 (von 110.000);
                   Rechnungshof, Reihe BUND 2022/39
  Besetzungsgrad   Rechnungshof, Reihe BUND 2026/40, Tabelle 2
  Soldatinnen      BMLV-Bericht III-141 d.B.: 818 am 31.12.2024, rund 6 %
  47.000           BMLV, bmlv.gv.at/sk/, ohne Stichtag: 14.000 Soldaten,
                   8.000 Zivilbedienstete, 25.000 Miliz-Soldaten

Keine Netzabfrage, kein Modell.
"""

import asyncio
import json
import re
from pathlib import Path

import pytest

from services import sicherheitspolitik_pack as dienst
from services._topic_match import substring_or_composite_match

FAKTEN = {f["id"]: f for f in json.loads(
    Path(dienst.STATIC_JSON_PATH).read_text(encoding="utf-8"))["facts"]}
PERSONAL = "bundesheer_personal_krise_2026"
WEHRPFLICHT = "wehrpflicht_reform_debatte_2026"
BEIDE = (PERSONAL, WEHRPFLICHT)


def _aussagen(fid):
    """Alles, was der Fakt behauptet; Trigger und Formulierungen sind Eingaben."""
    f = FAKTEN[fid]
    return " | ".join([f["scope"], f["headline"], f["source_label"],
                       *f["data"].values(), *f["context_notes"]])


def _treffer(claim):
    return {fid for fid, f in FAKTEN.items()
            if substring_or_composite_match(f, claim.lower())}


def _zahl(text):
    return int(text.replace(".", ""))


@pytest.mark.parametrize("fid", BEIDE)
@pytest.mark.parametrize("alt", [
    "46.000", "46k", "~16 %", "17.000", "~9.000", "~6.000 zivil",
    "~14.000 Berufssoldaten", "3,5 %", "~830", "BMLV-Personalstatistik",
    "Bundesheer-Personalstatistik", "Bundesheerreform 2014", "22.000",
    "auf Soll-Stärke 55.000", "niedrigste Quote",
])
def test_unbelegte_angabe_ist_weg(fid, alt):
    assert alt not in _aussagen(fid)


@pytest.mark.parametrize("fid, belegt", [
    (PERSONAL, "September 2024 14.238"),
    (PERSONAL, "März 2026 15.042"),
    (PERSONAL, "Jänner 2024 7.636, April 2025 8.001, März 2026 8.328"),
    (PERSONAL, "ca. 21.000 unbefristet"),
    (PERSONAL, "ca. 14.000 befristet"),
    (PERSONAL, "vom 23.5.2005: Reduktion von 110.000 auf 55.000"),
    (PERSONAL, "89,3 % (Juni 2021), 79,9 % (Juni 2025)"),
    (PERSONAL, "818 am 31.12.2024, Anteil rund 6 %"),
    (WEHRPFLICHT, "rund 15.000 Grundwehrdiener pro Jahr"),
    (WEHRPFLICHT, "2023 traten 15.544 Männer den Grundwehrdienst an"),
    (WEHRPFLICHT, "818 Soldatinnen (31.12.2023: 742)"),
])
def test_belegte_angabe_steht_mit_stichtag_da(fid, belegt):
    assert belegt in _aussagen(fid)


def test_berufssoldaten_sind_die_summe_ihrer_gruppen():
    text = FAKTEN[PERSONAL]["data"]["personal_nach_gruppe"]
    summen = re.findall(
        r"(\d+\.\d{3}) \((\d\.\d{3})(?: Offiziere)?, (\d\.\d{3})"
        r"(?: Unteroffiziere)?, (\d\.\d{3})(?: Chargen und Rekruten)?\)", text)
    assert len(summen) == 2
    for gesamt, *gruppen in summen:
        assert _zahl(gesamt) == sum(map(_zahl, gruppen))


@pytest.mark.parametrize("fid", BEIDE)
def test_55000_steht_nie_ohne_mobilmachung(fid):
    """Ohne den Zusatz liest das Modell die Zahl als Personalstand."""
    f = FAKTEN[fid]
    for text in [f["scope"], f["headline"], *f["data"].values(),
                 *f["context_notes"]]:
        if "55.000" in text:
            assert re.search(r"[Mm]obilmachung", text), text[:120]


def test_47000_steht_nie_ohne_den_hinweis_auf_die_miliz():
    """Live am 27.12.2026 nannte die Begründung die 47.000 „Friedensstand“."""
    texte = [t for t in _aussagen(PERSONAL).split(" | ") if "47.000" in t]
    assert texte
    for text in texte:
        for stelle in re.finditer(r"47\.000", text):
            umfeld = text[stelle.start():stelle.start() + 250]
            assert "kein Friedensstand" in umfeld, umfeld


def test_mehr_als_die_haelfte_der_47000_ist_miliz():
    gesamt, soldaten, zivil, miliz = map(_zahl, re.search(
        r"(\d+\.000) Personen \((\d+\.000) Soldaten, (\d+\.000) "
        r"Zivilbedienstete, (\d+\.000) Miliz-Soldaten\), ohne Stichtag\. "
        r"[^.]*mehr als die Hälfte davon sind Miliz-Soldaten\.",
        _aussagen(PERSONAL)).groups())
    assert gesamt == soldaten + zivil + miliz
    assert miliz > gesamt / 2


@pytest.mark.parametrize("claim, fid", [
    ("Das Bundesheer hat 47.000 Personen", PERSONAL),
    ("Wie viele Soldaten hat das Bundesheer?", PERSONAL),
    ("Wie viele Grundwehrdiener gibt es pro Jahr?", WEHRPFLICHT),
    ("Jedes Jahr rücken 15.000 Grundwehrdiener ein", WEHRPFLICHT),
    # Die widerlegten Zahlen müssen den Fakt weiter erreichen.
    ("Das Bundesheer hat 46.000 Personen", PERSONAL),
    ("Das Bundesheer hat 17.000 Grundwehrdiener pro Jahr", WEHRPFLICHT),
])
def test_claim_erreicht_den_fakt(claim, fid):
    assert fid in _treffer(claim)


@pytest.mark.parametrize("claim", [
    "In Wien leben 47.000 Hunde",
    "15.000 Menschen demonstrierten in Wien",
    "Wie viele Zivildiener gibt es pro Jahr beim Roten Kreuz?",
    "Die deutsche Bundeswehr hat 15.000 Rekruten",
])
def test_fremder_claim_zieht_keinen_heeres_fakt(claim):
    assert not _treffer(claim) & set(BEIDE)


def test_dienst_liefert_die_neuen_zahlen():
    aus = asyncio.run(dienst.search_sicherheitspolitik({
        "original_claim": "Das österreichische Bundesheer hat 2024 etwa "
                          "60.000 aktive Soldaten."}))
    text = " ".join(r["display_value"] + r["description"]
                    for r in aus["results"])
    assert "14.238 (September 2024)" in text
    assert "46.000" not in text


def test_kopfkommentar_nennt_die_alten_zahlen_nicht():
    for alt in ("46.000", "17.000", "-16 %"):
        assert alt not in dienst.__doc__
