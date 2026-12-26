"""Schüler- und Schulzahlen Österreichs stimmen mit der Schulstatistik überein.

Der Fakt ``nbb_2024_schueler_eckwerte`` nannte bis 26.12.2026 gerundete Werte
für 2023/24 mit dem Nationalen Bildungsbericht 2024 als Quelle. Geprüft an den
Tabellen der Statistik Austria waren fast alle falsch: Berufsschulen 440 statt
143, Sekundarstufe II rund 60.000 zu hoch, Volksschule rund 29.000 zu niedrig.

Quellen (Statistik Austria, Tabellen vom 16.12.2026, Schuljahr 2025/26):

  Schulstufen     4_Schueler25_nach_Schulstufen_Alter.ods, Tabellen 1 und 12
  Zeitreihe       2_Schueler_Zeitreihe_bis_2025.ods, Tabelle 2
  Privatschulen   1_Schueler_innen_in_Privatschulen_ab_2006.ods, Tabelle 20
  Schulen         1_-_Schulen_Zeitreihe_bis_2025.ods, 2_-_Schulen_insgesamt25.ods
  Prognose        Schulbesuchsprognose_2025.ods (27.8.2025, Hauptvariante)

Keine Netzabfrage, kein Modell.
"""

import asyncio
import json
import re
from pathlib import Path

import pytest

from services import iqs_bildung
from services.synthesizer import (_claim_centered_truncate, _prompt_claim_terms,
                                  prompt_budget)

DATEI = Path(__file__).resolve().parents[1] / "data" / "iqs_bildung.json"
FAKT = next(f for f in json.loads(DATEI.read_text(encoding="utf-8"))["facts"]
            if f["id"] == "nbb_2024_schueler_eckwerte")
DATEN = FAKT["data"]
TEXT = " ".join([FAKT["headline"], *DATEN.values(), *FAKT["context_notes"]])

GESAMT = 1_190_069
STUFEN = {"Vorschulstufe": 11_026, "1 bis 4": 376_435, "5 bis 8": 362_272,
          "ab 9": 420_244, "Gesundheitswesen": 20_092}
AHS_UNTERSTUFE, MITTELSCHULE = 125_881, 221_599
WIEN_5_BIS_8, WIEN_AHS_UNTERSTUFE, WIEN_MITTELSCHULE = 80_146, 38_528, 37_426
# Bundesland: (Schüler:innen in Privatschulen, Schüler:innen insgesamt)
PRIVAT = {
    "Wien": (45_674, 266_672), "Salzburg": (9_049, 78_787),
    "Burgenland": (3_675, 36_575), "Oberösterreich": (19_185, 207_479),
    "Niederösterreich": (19_317, 216_318), "Vorarlberg": (4_611, 57_073),
    "Steiermark": (12_290, 155_589), "Tirol": (8_000, 101_652),
    "Kärnten": (5_295, 69_924)}


def _zahl(n):
    return f"{n:,}".replace(",", ".")


def _prozent(teil, ganzes):
    return f"{100 * teil / ganzes:.1f}".replace(".", ",") + " %"


@pytest.mark.parametrize("alt", [
    "1,15 Mio", "340.000", "330.000", "480.000", "670.000", "110.000", "210.000",
    "5.700", "~440", ">60 %", "~9 %", "+5 %", "+3 %", "Geburten-Erholung", "NBB"])
def test_alte_angabe_ist_weg(alt):
    assert alt not in TEXT


def test_quelle_ist_die_schulstatistik():
    assert FAKT["source_url"].endswith("/schulbesuch/schuelerinnen")
    assert FAKT["secondary_url"].endswith("/schulbesuch/schulen-und-klassen")
    assert "Statistik Austria" in FAKT["source_label"]
    assert "Bildungsbericht" not in FAKT["source_label"]


def test_gesamtzahl_und_schulstufen():
    assert sum(STUFEN.values()) == GESAMT
    for wert in (GESAMT, STUFEN["5 bis 8"], STUFEN["ab 9"], 375_760, 1_172_406):
        assert _zahl(wert) in FAKT["headline"]
    assert _zahl(STUFEN["Gesundheitswesen"]) in DATEN["sekundarstufe_2"]


def test_volksschule_im_zehnjahresvergleich():
    feld = DATEN["volksschule"]
    assert "375.760" in feld and "329.551" in feld and "376.203" in feld
    assert f"um {_prozent(375_760 - 329_551, 329_551)} gestiegen" in feld


def test_schultypen_ab_der_neunten_schulstufe():
    for wert, typ in (("142.452", "berufsbildende höhere"), ("113.031", "Berufsschulen"),
                      ("92.268", "die AHS-Oberstufe"), ("43.272", "berufsbildende mittlere")):
        assert re.search(rf"{re.escape(wert)} Schüler:innen (?:besuchen )?{typ}",
                         DATEN["sekundarstufe_2"])


def test_anteile_der_ahs_unterstufe():
    stufen, zeit = DATEN["sekundarstufe_1"], DATEN["ahs_unterstufe_zeitvergleich"]
    assert _zahl(AHS_UNTERSTUFE) in stufen and _zahl(MITTELSCHULE) in stufen
    assert f"entfallen {_prozent(AHS_UNTERSTUFE, STUFEN['5 bis 8'])}" in stufen
    assert f"in Wien {_prozent(WIEN_AHS_UNTERSTUFE, WIEN_5_BIS_8)}" in stufen
    rest = _prozent(AHS_UNTERSTUFE - WIEN_AHS_UNTERSTUFE, STUFEN["5 bis 8"] - WIEN_5_BIS_8)
    assert f"in den übrigen Bundesländern zusammen {rest}" in stufen
    # Der Zeitvergleich hat eine andere Bezugsgröße: nur AHS-Unterstufe und
    # Haupt-/Mittelschule (jeweils mit dem Modellversuch Neue Mittelschule).
    jahre = {"2010/11": (112_330 + 1_835, 192_616 + 32_489),
             "2025/26": (AHS_UNTERSTUFE, MITTELSCHULE)}
    for jahr, (ahs, andere) in jahre.items():
        assert f"{jahr} bei {_prozent(ahs, ahs + andere)}" in zeit
    wien = _prozent(WIEN_AHS_UNTERSTUFE, WIEN_AHS_UNTERSTUFE + WIEN_MITTELSCHULE)
    assert zeit.endswith(f"in Wien 2010/11 bei 53,6 % und 2025/26 bei {wien}.")


def test_zahl_der_schulen():
    for soll in ("2025/26: 5.930", "2.995 Volksschulen", "1.130 Mittelschulen", "363 AHS",
                 "288 Sonderschulen", "143 Berufsschulen", "531 Schulen mit berufsbildenden"):
        assert soll in DATEN["anzahl_schulen"]


def test_privatschulen_nach_bundesland():
    feld = DATEN["privatschul_anteil"]
    privat = sum(p for p, _ in PRIVAT.values())
    assert sum(g for _, g in PRIVAT.values()) == GESAMT
    assert f"{_zahl(privat)} Schüler:innen, das sind {_prozent(privat, GESAMT)}" in feld
    for land, (teil, ganzes) in PRIVAT.items():
        assert f"{land} {_prozent(teil, ganzes)}" in feld


def test_prognose_nennt_quelle_und_richtung():
    notiz = next(n for n in FAKT["context_notes"] if "prognose" in n)
    assert "Statistik Austria" in notiz
    assert f"Volksschulen {_prozent(359_982 - 368_891, 368_891)}" in notiz
    assert f"Sekundarstufe II +{_prozent(405_346 - 389_443, 389_443)}" in notiz


# Die Kürzung im Prompt wählt einzelne Sätze aus. Ein Satz, der nur mit dem
# vorigen zusammen stimmt, wird dort falsch: „Wien 17,1 %" (Privatschulen)
# stand im ersten Entwurf ohne Bezug neben den Anteilen der AHS-Unterstufe.
def _im_prompt(claim):
    analyse = {"claim": claim, "original_claim": claim}
    treffer = asyncio.run(iqs_bildung.search_iqs_bildung(analyse))["results"]
    text = next(r for r in treffer if r["topic"] == FAKT["topic"])["display_value"]
    return _claim_centered_truncate(text, _prompt_claim_terms(analyse, claim),
                                    prompt_budget("display_value", 0))


@pytest.mark.parametrize("claim, soll", [
    ("Wie viele Schüler hat Österreich?", "1.190.069 Schüler:innen"),
    ("Schüler in Österreich 2024", "1.172.406 im Schuljahr 2023/24"),
    ("Österreich hat 1.190.000 Schüler", "1.190.069 Schüler:innen"),
    ("Anzahl Volksschüler Österreich", "375.760 an Volksschulen"),
    ("Wie viele Schulen gibt es in Österreich", "5.930 Schulen"),
    ("Wie viele Berufsschulen gibt es in Österreich?", "143 Berufsschulen"),
    ("Privatschul-Anteil Österreich", "10,7 % der Schüler:innen besuchen eine Privatschule"),
    ("Wie viele Schüler gehen in Wien in die AHS-Unterstufe?", "in Wien 48,1 %"),
])
def test_antwort_steht_im_prompt(claim, soll):
    text = _im_prompt(claim)
    assert soll in text
    for satz in text.split("[…]"):
        if "Wien 17,1 %" in satz:
            assert "Privatschulen" in satz.split("Wien 17,1 %")[0]
        if "113.031" in satz:
            assert "113.031 Schüler:innen Berufsschulen" in satz
