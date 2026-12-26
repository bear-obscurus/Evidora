"""Pattern E und H lesen keine Zeitangaben als Messwerte (26.12.2026).

Derselbe Fehler wie in Muster N (test_muster_n_zeitangaben), nur in den beiden
Schwellen-Pattern davor. Eurostat, OECD und Statistik Austria datieren mit
"2026-10", "1.1.2026" und "2025/26", und genau diese Teile gewannen gegen den
echten Wert:

    Claim:   "Die Arbeitslosenquote in Deutschland liegt über 5 Prozent"
    Summary: "... laut Eurostat (2026-10) 4,1 %."
    Modell false (richtig), E las 10 -> true.

Was die beiden Pattern jetzt tun:

* E überspringt Zeitangaben. E kennt nur eine Richtung (false -> true),
  feuert also höchstens seltener. Bei Prozent-Schwellen zählen außerdem nur
  Zahlen mit Prozentzeichen; die 102 aus "Eurobarometer 102" bestätigte
  sonst "über 60 Prozent".
* H wertet Zeitangaben nie als Wert, lässt sich von ihnen aber weiter zum
  Schweigen bringen. Reines Überspringen machte H im Replay neu aktiv und
  drehte "Mammographie wird Frauen unter 35 nicht empfohlen" zu false.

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
# Die vier nachgestellten Fälle: Das Label ist jeweils richtig
# --------------------------------------------------------------------------

@pytest.mark.parametrize("claim,label,summary", [
    ("Die Arbeitslosenquote in Deutschland liegt über 5 Prozent", "false",
     "Die Arbeitslosenquote in Deutschland beträgt laut Eurostat (2026-10) "
     "4,1 %."),
    ("In Kärnten liegt der Ausländeranteil über 15 Prozent", "false",
     "Laut Statistik Austria (1.1.2026) liegt der Anteil der "
     "Nicht-Österreicher:innen in Kärnten bei 13,94 %."),
    ("In der Steiermark gehen über 20 Prozent der Kinder mit Förderbedarf in "
     "die Sonderschule", "false",
     "In der Steiermark gehen laut Statistik Austria 2025/26 15,6 % der "
     "Kinder mit Förderbedarf in eine Sonderschule."),
    ("In Deutschland gibt es unter 5 Atomkraftwerke", "true",
     "Deutschland hat laut IAEA (Stand 2026-10) keine Atomkraftwerke mehr in "
     "Betrieb."),
], ids=["E-2026-10", "E-1.1.2026", "E-2025/26", "H-2026-10"])
def test_nachgestellte_faelle(claim, label, summary):
    assert _lauf(claim, label, summary) == label


# --------------------------------------------------------------------------
# E: Keine Zeitangabe bestätigt eine Schwelle
# --------------------------------------------------------------------------

@pytest.mark.parametrize("zeit", [
    "2026-10", "2026-10-05", "2025/26", "2025–26", "10/2026", "1.1.2026",
    "16.09.2026", "31.12.", "15. Oktober 2026", "1. bis 31. Juli 2026",
    "3. Quartal 2026", "KW 41", "KW 41/2026", "Q3 2026", "Q3/2026",
    "Q3-2026", "2026Q3", "2026-Q3",
])
@pytest.mark.parametrize("label", ["false", "mostly_false"])
def test_e_zeitangabe_bestaetigt_keine_anzahl(zeit, label):
    s = (f"Laut DLRG (Stand {zeit}) kam in Deutschland eine einzige Frau beim "
         f"Tauchen ums Leben.")
    assert _lauf("In Deutschland sterben jedes Jahr über 2 Frauen beim Tauchen",
                 label, s) == label


def test_e_jahrhundert_ist_kein_wert():
    s = ("Die Schweiz führte im 19. und 20. Jahrhundert laut Historischem "
         "Lexikon nur einen Krieg, den Sonderbundskrieg.")
    assert _lauf("Die Schweiz hat über 10 Kriege geführt", "false", s) == "false"


# --------------------------------------------------------------------------
# E: Eine Prozent-Schwelle bestätigt nur ein Prozentwert
# --------------------------------------------------------------------------

# Text aus der Messung der Zahlen-Treue (22.12.2026), auch in
# test_muster_n_zeitangaben: 102 und 105 sind Nummern der Umfrage.
EUROBAROMETER = (
    "Laut Standard Eurobarometer 102 (Herbst 2024) vertrauten 51 % der "
    "EU-Bürger:innen der EU 'eher'. Der Claim bezieht sich auf 'heute', doch "
    "neuere Daten (Eurobarometer 105, Frühjahr 2026) zeigen 49 % Vertrauen in "
    "die EU — die Zahl 51 % ist damit nicht aktuell, aber historisch korrekt.")


@pytest.mark.parametrize("schwelle", [
    "über 60 Prozent", "über 60 %", "über 60%", "mehr als 60 Prozent",
    "mindestens 60 Prozent",
])
def test_e_umfragenummer_bestaetigt_keinen_prozentwert(schwelle):
    claim = f"Laut Eurobarometer vertrauen heute {schwelle} der EU"
    assert _lauf(claim, "false", EUROBAROMETER) == "false"


@pytest.mark.parametrize("claim,summary", [
    ("Die Arbeitslosenquote in Deutschland liegt über 3 Prozent",
     "Die Arbeitslosenquote in Deutschland beträgt laut Eurostat (2026-10) "
     "4,1 %."),
    ("Die Arbeitslosenquote in Deutschland liegt über 3 %",
     "Die Arbeitslosenquote in Deutschland beträgt laut Eurostat (2026-10) "
     "4,1 Prozent."),
    # Bei Spannen trägt nur das obere Ende das Zeichen; es entscheidet.
    ("Die EU bezog vor 2022 über 30 Prozent ihrer Düngemittel aus Russland",
     "Nach Nährstoffen differenziert waren es 35–40 % beim Stickstoff."),
    ("In Österreich leben über 60 Prozent der Schweine auf Vollspaltboden",
     "Schätzungen liegen zwischen 58 und 80 %."),
])
def test_e_bestaetigt_prozent_schwellen_weiter(claim, summary):
    assert _lauf(claim, "false", summary) == "true"


# --------------------------------------------------------------------------
# E: Echte Bestätigungen neben einer Zeitangabe bleiben
# --------------------------------------------------------------------------

@pytest.mark.parametrize("claim,summary", [
    ("Der Führerschein kostet über 1000 Euro",
     "Der Führerschein kostet laut ÖAMTC (Stand 1.1.2026) 1.095 €."),
    ("In Deutschland fehlen über eine Million Wohnungen",
     "Laut Pestel-Institut fehlten 2025/26 in Deutschland 1,9 Mio. Wohnungen."),
    ("In Österreich gibt es über 300 Volksschulen",
     "Im Oktober 2026 gab es laut Statistik Austria (Q3 2026) 2.950 "
     "Volksschulen in Österreich."),
])
def test_e_bestaetigt_anzahlen_weiter(claim, summary):
    assert _lauf(claim, "false", summary) == "true"


# --------------------------------------------------------------------------
# H: Eine Zeitangabe allein widerlegt und bestätigt nichts
# --------------------------------------------------------------------------

@pytest.mark.parametrize("schwelle,zeit", [
    ("unter 5", "2026-10"), ("unter 5", "2025/26"), ("unter 5", "10/2026"),
    ("unter 5", "31.12."), ("unter 5", "KW 41"), ("unter 5", "KW 41 2026"),
    ("unter 5", "15. Oktober 2026"), ("unter 2", "3. Quartal 2026"),
    ("unter 2", "Q3 2026"), ("unter 2", "2026Q3"),
])
def test_h_zeitangabe_widerlegt_nicht(schwelle, zeit):
    s = f"Deutschland hat laut IAEA (Stand {zeit}) keine Atomkraftwerke mehr."
    assert _lauf(f"In Deutschland gibt es {schwelle} Atomkraftwerke",
                 "true", s) == "true"


# Der Wert steht als Wort im Text, das Datum ist die einzige Ziffer.
PARKS = "In Österreich gibt es sechs Nationalparks (Stand {})."


@pytest.mark.parametrize("schwelle,label,zeit", [
    ("über 3", "true", "1. Jänner 2026"),      # las 1 -> widerlegt
    ("unter 8", "true", "2026-10"),            # las 10 -> widerlegt
    ("unter 5", "false", "1. Jänner 2026"),    # las 1 -> bestätigt
    ("nicht über 5", "false", "1. Jänner 2026"),
])
def test_h_zeitangabe_entscheidet_in_keine_richtung(schwelle, label, zeit):
    assert _lauf(f"In Österreich gibt es {schwelle} Nationalparks",
                 label, PARKS.format(zeit)) == label


# --------------------------------------------------------------------------
# H feuert nur seltener, nie öfter
# --------------------------------------------------------------------------

# Text aus QA50H (#21), auch in test_muster_n_zeitangaben. Alle Zahlen außer
# dem Datum sind Altersangaben ab 40.
MAMMOGRAPHIE = (
    "Die USPSTF empfiehlt seit 30.04.2024 Mammographie-Screening alle zwei "
    "Jahre für Frauen von 40 bis 74 Jahren (Grade B). Österreich lädt Frauen "
    "ab 45 Jahren automatisch ein, 40–44-Jährige nach einmaliger Anmeldung.")


@pytest.mark.parametrize("schwelle", ["unter 35", "unter 30", "unter 25"])
def test_h_wird_durch_die_regel_nicht_neu_aktiv(schwelle):
    """Ohne das Datum sähe H nur noch 40, 74, 45 und 44, also "alle darüber",
    und machte aus einem richtigen true ein false."""
    assert _lauf(f"Mammographie wird Frauen {schwelle} nicht empfohlen",
                 "true", MAMMOGRAPHIE) == "true"


def test_h_schweigt_bei_datum_auf_der_anderen_seite():
    """Bekannte Grenze, wie bisher: Das Datum (10) liegt über, der Wert (3)
    unter der Schwelle. H könnte hier zu Recht widerlegen, tut es aber nicht."""
    s = "Belgien betreibt (Stand 2026-10) nach der Abschaltung noch 3 Reaktoren."
    assert _lauf("Es laufen über 5 belgische Atommeiler", "true", s) == "true"


# --------------------------------------------------------------------------
# H: Echte Korrekturen neben einer Zeitangabe bleiben
# --------------------------------------------------------------------------

@pytest.mark.parametrize("claim,label,summary,richtig", [
    ("Österreich hat unter 9 Millionen Einwohner", "true",
     "Laut Eurostat lebten am 1. Januar 2025 in Österreich 9.197.213 "
     "Menschen.", "false"),
    ("Österreich hat über 9,3 Millionen Einwohner", "true",
     "Laut Eurostat lebten am 1. Januar 2025 in Österreich 9.197.213 "
     "Menschen.", "false"),
    ("Österreich hat weniger als 9,3 Millionen Einwohner", "false",
     "Laut Eurostat lebten am 1. Januar 2025 in Österreich 9.197.213 "
     "Menschen.", "true"),
    # Datum im Größenordnungs-Fenster, aber auf derselben Seite
    ("Es laufen unter 5 belgische Atommeiler", "true",
     "Belgien betreibt (Stand 2026-10) noch 7 Reaktoren.", "false"),
])
def test_h_korrigiert_anzahlen_weiter(claim, label, summary, richtig):
    assert _lauf(claim, label, summary) == richtig


@pytest.mark.parametrize("claim,label,summary,richtig", [
    ("Im Burgenland liegt der Ausländeranteil unter 10 Prozent", "true",
     "Laut Statistik Austria (1.1.2026) liegt der Anteil im Burgenland bei "
     "11,7 %.", "false"),
    ("Im Burgenland liegt der Ausländeranteil unter 15 Prozent", "false",
     "Laut Statistik Austria (1.1.2026) liegt der Anteil im Burgenland bei "
     "11,7 %.", "true"),
])
def test_h_korrigiert_prozente_weiter(claim, label, summary, richtig):
    assert _lauf(claim, label, summary) == richtig


# --------------------------------------------------------------------------
# Die gemeinsame Regel
# --------------------------------------------------------------------------

@pytest.mark.parametrize("text", [
    "2026-10", "2025/26", "1.1.2026", "31.12.", "3. quartal", "kw 41",
    "kw 41 2026", "q1 2026", "q1/2026", "q1-2025", "2026q1", "2026-q1", "q4",
    "20. jahrhundert", "19. und 20. jahrhunderts", "19./20. jahrhundert",
    "11.–13. jh",
])
def test_zeitangabe_wird_ganz_erkannt(text):
    s = f"laut quelle ({text}) gilt"
    assert [s[von:bis] for von, bis in vp._zeitangaben(s)] == [text]


@pytest.mark.parametrize("text", [
    "2025/2323", "9.197.213", "12.505", "1.095 €", "4,1 %", "35–40 %", "q5",
    "3 jahrhunderte", "16/40", "133 frauen", "2024",
])
def test_messwert_ist_keine_zeitangabe(text):
    assert vp._zeitangaben(f"laut quelle ({text}) gilt") == []
