"""Pattern E und H lesen bei Anzahl-Schwellen keine Prozentwerte (26.12.2026).

Gegenstück zu test_pattern_e_h_zeitangaben, aufgefallen im Schwellen-Sweep
dort: Zählt der Claim etwas, galt trotzdem jeder Prozentsatz der Begründung
als Kandidat.

    Claim:   "In Wien gibt es unter 20 Hallenbäder"
    Summary: "Wien betreibt zwölf Hallenbäder; 38 % der Besuche entfallen
             auf Kinder."
    Modell true (richtig), H las 38 -> false.

Ein fehlendes Prozentzeichen im Claim genügt dafür nicht: "Die Inflation liegt
über 10" meint Prozent, und dort müssen E und H weiter rechnen. Gezählt wird
nur, wenn direkt hinter der Zahl eine Größenordnung, eine Währung oder ein
Wort steht, das kein Funktionswort ist.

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


# --------------------------------------------------------------------------
# E: Ein Prozentwert bestätigt keine Anzahl. Das Label false ist richtig.
# --------------------------------------------------------------------------

BAEDER = "Wien betreibt zwölf Hallenbäder; {} der Besuche entfallen auf Kinder."


@pytest.mark.parametrize("claim,summary", [
    ("In Wien gibt es über 20 Hallenbäder", BAEDER.format("38 %")),
    ("In Wien gibt es über 20 Hallenbäder", BAEDER.format("38%")),
    ("In Wien gibt es über 20 Hallenbäder", BAEDER.format("38 Prozent")),
    ("In Wien gibt es über 20 Hallenbäder", BAEDER.format("35–40 %")),
    ("In Wien gibt es über 20 Hallenbäder", BAEDER.format("zwischen 35 und 40 %")),
    ("in wien gibt es mehr als 20 hallenbäder", BAEDER.format("38 %")),
    ("In Wien gibt es über 20 öffentliche Hallenbäder", BAEDER.format("38 %")),
    ("In Wien gibt es über hundert Hallenbäder",
     "Wien betreibt zwölf Hallenbäder; die Besuche stiegen um 138 %."),
    ("Der Kurs kostet über 50 Euro",
     "Der Kurs kostet laut Anbieter vierzig Euro, 60 % zahlt die Kasse."),
    ("Der Kurs kostet über 50 €",
     "Der Kurs kostet laut Anbieter vierzig Euro, 60 % zahlt die Kasse."),
])
def test_e_prozentwert_bestaetigt_keine_anzahl(claim, summary):
    assert _lauf(claim, "false", summary) == "false"


# --------------------------------------------------------------------------
# H: Ein Prozentwert allein entscheidet in keine Richtung
# --------------------------------------------------------------------------

@pytest.mark.parametrize("claim,label,summary", [
    ("In Wien gibt es unter 20 Hallenbäder", "true", BAEDER.format("38 %")),
    ("In Wien gibt es unter 20 Hallenbäder", "true", BAEDER.format("35–40 %")),
    ("in wien gibt es weniger als 20 hallenbäder", "true", BAEDER.format("38 %")),
    ("In Österreich gibt es über 60 Frauenhäuser", "true",
     "In Österreich gibt es siebzig Frauenhäuser, 45 % davon im Osten."),
    ("In Wien gibt es unter 20 Hallenbäder", "false",
     "Wien betreibt dreißig Hallenbäder; 15 % der Besuche entfallen auf "
     "Kinder."),
    ("In Wien gibt es nicht über 20 Hallenbäder", "false",
     "Wien betreibt dreißig Hallenbäder; 15 % der Besuche entfallen auf "
     "Kinder."),
])
def test_h_prozentwert_entscheidet_nicht_ueber_anzahl(claim, label, summary):
    assert _lauf(claim, label, summary) == label


# --------------------------------------------------------------------------
# Claims ohne Einheit meinen Prozent: Hier wird weiter gerechnet
# --------------------------------------------------------------------------

@pytest.mark.parametrize("claim,label,summary,richtig", [
    ("Die Inflation in Österreich liegt über 10", "false",
     "Die Inflation in Österreich liegt bei 12,4 %.", "true"),
    ("Die Inflation in Österreich liegt über 10", "true",
     "Die Inflation in Österreich liegt bei 3,6 %.", "false"),
    ("Die Inflation ist auf über 10 gestiegen", "false",
     "Die Inflation stieg auf 12,4 %.", "true"),
    ("Der HbA1c sollte bei Diabetes unter 6,5 liegen", "false",
     "Leitlinien nennen als Ziel 6,0 %.", "true"),
    ("Liegt die Quote über 20?", "false", "Die Quote liegt bei 23 %.", "true"),
    ("Die Preise sind um über hundert Prozent gestiegen", "false",
     "Die Preise stiegen um 120 %.", "true"),
])
def test_claims_ohne_einheit_rechnen_mit_prozent(claim, label, summary, richtig):
    assert _lauf(claim, label, summary) == richtig


# --------------------------------------------------------------------------
# Echte Anzahlen neben einem Prozentsatz werden weiter korrigiert
# --------------------------------------------------------------------------

@pytest.mark.parametrize("claim,label,summary,richtig", [
    ("In Wien gibt es über 20 Hallenbäder", "false",
     "Wien betreibt 35 Hallenbäder; 10 % der Besuche entfallen auf Kinder.",
     "true"),
    ("In Wien gibt es über 20 Hallenbäder", "true",
     "Wien betreibt 12 Hallenbäder; 8 % der Besuche entfallen auf Kinder.",
     "false"),
    ("In Wien gibt es unter 20 Hallenbäder", "true",
     "Wien betreibt 35 Hallenbäder; 38 % der Besuche entfallen auf Kinder.",
     "false"),
    ("Österreich hat unter 9 Millionen Einwohner", "true",
     "In Österreich leben 9.197.213 Menschen, 20 % davon in Wien.", "false"),
])
def test_anzahlen_werden_weiter_korrigiert(claim, label, summary, richtig):
    assert _lauf(claim, label, summary) == richtig


def test_h_schweigt_bei_prozentwert_auf_der_anderen_seite():
    """Bekannte Grenze, wie bisher und wie bei den Zeitangaben: H feuert nur
    seltener, nie öfter. Die 12 könnte hier zu Recht widerlegen."""
    assert _lauf("In Wien gibt es über 20 Hallenbäder", "true",
                 "Wien betreibt 12 Hallenbäder; 38 % der Besuche entfallen "
                 "auf Kinder.") == "true"


# --------------------------------------------------------------------------
# Die beiden Regeln
# --------------------------------------------------------------------------

@pytest.mark.parametrize("dahinter,zaehlt", [
    (" hallenbäder", True), (" millionen einwohner", True), (" mio. euro", True),
    (" euro", True), (" €", True), ("€", True), (" eier pro woche", True),
    (" mal", True), (" stunden", True), (" einwohner", True),
    ("", False), ("?", False), (" %", False), ("%", False), (" prozent", False),
    (" prozentpunkte", False), (" liegen", False), (" in wien", False),
    (" und steigt", False), (" ist hochbegabt", False), (", sagt sie", False),
    (" bis 12 prozent", False), (" nicht empfohlen", False), (" (qa50i)", False),
])
def test_zaehlt_die_schwelle(dahinter, zaehlt):
    assert bool(vp._SCHWELLE_ZAEHLT_RE.match(dahinter)) is zaehlt


@pytest.mark.parametrize("dahinter,prozent", [
    (" %", True), ("%", True), (" prozent", True), ("-prozentig", True),
    ("–40 %", True), (" bis 40 prozent", True), (" und 40,5 %", True),
    (" auf 38 %", True),
    (" bäder", False), (" bäder und 40 %", False), ("–40 bäder", False),
    (". 40 % der", False), ("", False),
])
def test_ist_die_zahl_ein_prozentwert(dahinter, prozent):
    assert bool(vp._PROZENTWERT_RE.match(dahinter)) is prozent
