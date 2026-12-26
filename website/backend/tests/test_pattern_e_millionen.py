"""Pattern E überlässt Millionen- und Milliarden-Schwellen dem Pattern H
(26.12.2026).

    Claim:   "Österreich hat über 9,3 Millionen Einwohner"
    Summary: "In Österreich leben 9.197.213 Menschen in 94 Bezirken."
    Modell false (richtig), E verglich mit 9,3 statt 9.300.000 und las die
    94 als Bestätigung -> true.

Die Regex der Schwelle verbrauchte "Millionen" selbst, die Suche nach dem
Faktor dahinter fand deshalb nie etwas.

Den Faktor zu reparieren wäre schlechter gewesen als der Fehler: E genügt EIN
größerer Wert, und neben Millionen steht oft eine fremde Zahl ("in der EU 450
Millionen"). An 24.832 Läufen mit bekannter Antwort stiegen die falsch
gedrehten Urteile damit von 684 auf 892; schweigt E, sinken sie auf 460. H
rechnet dieselben Claims mit dem richtigen Faktor und verlangt, dass alle
Werte auf einer Seite liegen.

Dependency-light: kein Netz, kein Modell.
"""

import sys
from pathlib import Path

import pytest

BACKEND = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BACKEND))

from services import verdict_postprocess as vp  # noqa: E402


def _lauf(claim, label, summary):
    return vp.apply_verdict_postprocessing(
        {"verdict": label, "confidence": 0.85, "summary": summary,
         "evidence": [{"source": "Quelle", "url": "https://example.test/x"}]},
        [], claim)["verdict"]


# Zahlen-Satz aus einer alten Antwort, mit zwei Werten. Bei nur einem Wert
# macht Muster N eine falsche Bestätigung von E wieder rückgängig, und der
# Test sähe sie nicht.
EINWOHNER = (
    "Laut Eurostat hatte Österreich am 1. Januar 2025 9.197.213 Einwohner, "
    "die World Bank schätzt für 2025 9.206.585 Einwohner.")


# --------------------------------------------------------------------------
# Eine kleine Zahl im Text bestätigt keine Millionen-Schwelle
# --------------------------------------------------------------------------

@pytest.mark.parametrize("schwelle", [
    "über 9,3 Millionen", "über 9,3 Mio.", "über 9,3 Mio", "ueber 9,3 Millionen",
    "mehr als 9,3 Millionen", "mindestens 9,3 Millionen", "über 20 Millionen",
])
@pytest.mark.parametrize("label", ["false", "mostly_false"])
def test_bezirke_bestaetigen_keine_millionen(schwelle, label):
    s = EINWOHNER + " Das Land hat 94 Bezirke."
    assert _lauf(f"Österreich hat {schwelle} Einwohner", label, s) == label


@pytest.mark.parametrize("schwelle", ["über 500 Milliarden", "über 500 Mrd."])
def test_gemeinden_bestaetigen_keine_milliarden(schwelle):
    s = ("Die Staatsschulden betrugen 408,3 Milliarden Euro. Dazu kommen die "
         "Schulden von 940 Gemeinden.")
    assert _lauf(f"Österreichs Staatsschulden liegen {schwelle} Euro",
                 "false", s) == "false"


# --------------------------------------------------------------------------
# Fremde Millionen bestätigen auch nichts. Gegen den alten Code grün, gegen
# die naheliegende Reparatur (nur den Faktor richtigstellen) rot.
# --------------------------------------------------------------------------

@pytest.mark.parametrize("satz", [
    "In der EU leben 450 Millionen Menschen.",
    "Für 2080 werden 10,2 Millionen prognostiziert.",
    "Die Volkszählung kostete 12 Millionen Euro.",
])
def test_fremde_millionen_bestaetigen_nicht(satz):
    assert _lauf("Österreich hat über 9,3 Millionen Einwohner", "false",
                 f"{EINWOHNER} {satz}") == "false"


# --------------------------------------------------------------------------
# H korrigiert Millionen- und Milliarden-Claims weiter
# --------------------------------------------------------------------------

@pytest.mark.parametrize("schwelle,label,richtig", [
    ("über 9 Millionen", "false", "true"),
    ("mehr als 9 Mio.", "false", "true"),
    ("über 9,3 Millionen", "true", "false"),
    ("unter 9 Millionen", "true", "false"),
    ("unter 9,3 Millionen", "false", "true"),
    ("nicht über 9 Millionen", "true", "false"),
])
def test_h_korrigiert_millionen(schwelle, label, richtig):
    s = EINWOHNER + " Das Land hat 94 Bezirke."
    assert _lauf(f"Österreich hat {schwelle} Einwohner", label, s) == richtig


def test_h_korrigiert_milliarden():
    s = "Die Staatsschulden betrugen 408,3 Milliarden Euro, 81,8 % des BIP."
    assert _lauf("Österreichs Staatsschulden liegen über 400 Milliarden Euro",
                 "false", s) == "true"


# --------------------------------------------------------------------------
# Was E kann, kann es weiter: Zahlwörter und Schwellen ohne Größenordnung
# --------------------------------------------------------------------------

@pytest.mark.parametrize("claim,summary", [
    ("In Deutschland fehlen über eine Million Wohnungen",
     "Laut Pestel-Institut fehlen 1,9 Mio. Wohnungen, 2009 waren es 0,1 Mio."),
    ("Der Führerschein kostet über 1000 Euro",
     "Der Führerschein kostet 1.095 €, die Prüfung davon 300 €."),
    ("In Österreich gibt es über 1.500 Volksschulen",
     "In Österreich gibt es 2.950 Volksschulen, 940 davon einklassig."),
])
def test_e_bestaetigt_weiter(claim, summary):
    """Der zweite, kleinere Wert hält H still; die Bestätigung kommt von E."""
    assert _lauf(claim, "false", summary) == "true"
