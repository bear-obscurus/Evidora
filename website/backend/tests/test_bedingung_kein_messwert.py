"""Eine Bedingung ist kein Messwert (28.12.2026).

    Claim:   "Schon bei mehr als 60 Dezibel am Arbeitsplatz ist in der EU
              Gehörschutz Pflicht"
    Summary: "... erst ab 80 dB(A) ... Die WHO empfiehlt ebenfalls 80 dB(A)"
    Modell false (richtig), Pattern E rechnete 80 > 60 -> true.

Live am 28.12. in 3 von 3 Prüfungen: "wahr" mit Konfidenz 0,85, und der Text
darunter sagt das Gegenteil. Im Nachspiel betraf es 6 von 10 Regeln.

Die Patterns E und H und das Muster N vergleichen die Schwelle des Claims mit
den Zahlen im Text. Das passt für "Die Inflation liegt über 10 Prozent". In
einer Regel steht die Schwelle in der Bedingung, und die Zahl im Text ist die
Grenze der Regel. Dann schweigen alle drei, und das Urteil des Modells bleibt.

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
        {"verdict": label, "confidence": 0.95, "summary": summary,
         "evidence": [{"source": "Quelle", "url": "https://example.test/x"}]},
        [], claim)["verdict"]


# Antworten des Modells aus der Messung, Label richtig (bzw. bei Maastricht
# und "5 Prozent" ebenfalls richtig).
MODELLTEXTE = [
    ("Wer in Österreich weniger als 800 Euro brutto im Monat verdient, ist "
     "immer geringfügig beschäftigt", "false",
     "Die Geringfügigkeitsgrenze in Österreich beträgt 2026 551,10 Euro "
     "brutto pro Monat. Wer weniger als 800 Euro verdient, ist nicht "
     "automatisch geringfügig beschäftigt – erst unter 551,10 Euro gilt dies."),
    ("Schon bei mehr als 3 Stunden Arbeit am Tag ist in Österreich eine "
     "Ruhepause vorgeschrieben", "false",
     "In Österreich ist eine Ruhepause erst ab mehr als 6 Stunden Arbeitszeit "
     "vorgeschrieben (§ 11 AZG). Bei 3 Stunden oder weniger besteht keine "
     "gesetzliche Pausenpflicht."),
    ("Schon bei mehr als 60 Dezibel am Arbeitsplatz ist in der EU Gehörschutz "
     "Pflicht", "false",
     "In der EU gilt Gehörschutz erst ab 80 dB(A) über 40 Stunden/Woche als "
     "Pflicht (WHO/ITU H.870, 2019). Die EU-Richtlinie 2003/10/EG setzt den "
     "Auslösewert für Schutzmaßnahmen bei 80 dB(A) an, nicht bei 60 dB."),
    ("Alle Personen unter 170 Zentimeter Körpergröße brauchen in Deutschland "
     "im Auto einen Kindersitz", "false",
     "In Deutschland gilt die Kindersitzpflicht für Kinder unter 150 cm "
     "Körpergröße UND unter 12 Jahren (§ 21 Abs. 1a StVO). Personen unter "
     "170 cm, die bereits 12 Jahre oder älter sind, benötigen keinen "
     "Kindersitz."),
    ("Schon ein Budgetdefizit von mehr als 1 Prozent des BIP verstößt gegen "
     "die Maastricht-Grenze", "false",
     "Die Maastricht-Kriterien sehen ein maximales Budgetdefizit von 3 % des "
     "BIP vor, nicht 1 %. Österreichs aktueller Defizit-Pfad (2025: -4,2 % "
     "BIP, 2026: -3,8 % BIP) überschreitet diese Grenze deutlich."),
    ("Ein Budgetdefizit von mehr als 5 Prozent des BIP verstößt gegen die "
     "Maastricht-Grenze", "true",
     "Die Maastricht-Kriterien sehen ein maximales Budgetdefizit von 3 % des "
     "BIP vor. Ein Defizit von über 5 % überschreitet diese Grenze deutlich."),
    ("Schon wer einen BMI von mehr als 22 hat, gilt als adipös", "false",
     "Nach der WHO-Definition und der S3-Leitlinie der Deutschen "
     "Adipositas-Gesellschaft gilt eine Person erst ab einem BMI von 30 kg/m² "
     "als adipös. Ein BMI von über 22 liegt im Normalgewicht- oder leichtem "
     "Übergewichtsbereich."),
]


@pytest.mark.parametrize("claim,label,summary", MODELLTEXTE)
def test_antworten_aus_der_messung_bleiben_stehen(claim, label, summary):
    assert _lauf(claim, label, summary) == label


BLUTDRUCK = "Ein systolischer Blutdruck ab 140 mmHg gilt als Bluthochdruck."
BETRIEBSRAT = ("Einen Betriebsrat können Beschäftigte in Betrieben ab 5 "
               "Personen wählen (§ 40 ArbVG).")
ERBSCHAFT = ("Für Kinder liegt der Freibetrag bei der deutschen "
             "Erbschaftsteuer bei 400.000 Euro.")
DROHNEN = ("Drohnen müssen ab einem Gewicht von 250 Gramm registriert "
           "werden.")
HANDGEPAECK = "Das Handgepäck ist bei dieser Airline auf 8 Kilogramm begrenzt."
CANNABIS = ("Erwachsene dürfen in Deutschland seit dem 1. April 2024 25 Gramm "
            "Cannabis besitzen.")
MINIJOB = ("Ein Minijob ist in Deutschland eine Beschäftigung mit einem "
           "Verdienst bis 603 Euro im Monat.")
UEBERSTUNDEN = ("Die Normalarbeitszeit beträgt 40 Stunden pro Woche, darüber "
                "fallen Überstunden an.")
VOLKSBEGEHREN = ("Der Nationalrat behandelt ein Volksbegehren, wenn es "
                 "100.000 Unterschriften hat.")

# (Claim, richtiges Label, Text), nach dem Platz der Schwelle im Satz
BEDINGUNGEN = [
    # Nebensatz mit "wer" oder "wenn", auch ohne Beistrich getippt
    ("Wer einen Blutdruck von über 160 hat, hat Bluthochdruck", "true",
     BLUTDRUCK),
    ("Wer einen Blutdruck von über 120 hat, hat Bluthochdruck", "false",
     BLUTDRUCK),
    ("wenn ein volksbegehren mehr als 40.000 unterschriften hat muss es der "
     "nationalrat behandeln", "false", VOLKSBEGEHREN),
    # Relativsatz
    ("Kinder, die mehr als 600.000 Euro erben, zahlen in Deutschland "
     "Erbschaftssteuer", "true", ERBSCHAFT),
    ("Kinder, die mehr als 100.000 Euro erben, zahlen in Deutschland "
     "Erbschaftssteuer", "false", ERBSCHAFT),
    ("Ein Kind, das mehr als 100.000 Euro erbt, zahlt in Deutschland "
     "Erbschaftssteuer", "false", ERBSCHAFT),
    # vor dem Verb, mit Vorwort
    ("In Firmen mit mehr als 20 Leuten kann man einen Betriebsrat wählen",
     "true", BETRIEBSRAT),
    ("In Firmen mit mehr als 2 Leuten kann man einen Betriebsrat wählen",
     "false", BETRIEBSRAT),
    ("Ein Volksbegehren mit mehr als einer Million Unterschriften muss der "
     "Nationalrat behandeln", "true", VOLKSBEGEHREN),
    ("Stimmt es, dass man schon bei mehr als 30 Stunden pro Woche Überstunden "
     "bezahlt bekommt?", "false", UEBERSTUNDEN),
    # vor dem Verb, "unter" und "über" hängen am Hauptwort
    ("Handgepäck unter 5 Kilo ist bei dieser Airline erlaubt", "true",
     HANDGEPAECK),
    ("Handgepäck unter 12 Kilo ist bei dieser Airline immer erlaubt", "false",
     HANDGEPAECK),
    ("Jobs unter 400 Euro im Monat sind Minijobs", "true", MINIJOB),
    ("Jobs unter 900 Euro im Monat sind immer Minijobs", "false", MINIJOB),
    # hinter dem Verb, mit Vorschrift
    ("Man muss Drohnen mit mehr als 500 Gramm registrieren", "true", DROHNEN),
    ("Man muss Drohnen mit mehr als 100 Gramm registrieren", "false", DROHNEN),
    # Erlaubnis nach unten: Wer 25 darf, darf auch 15
    ("Erwachsene dürfen in Deutschland weniger als 15 Gramm Cannabis bei sich "
     "haben", "true", CANNABIS),
    # Maßeinheit am Anfang und ein Verbot
    ("Mehr als 10 Gramm Cannabis sind in Deutschland verboten", "false",
     CANNABIS),
]


@pytest.mark.parametrize("claim,label,summary", BEDINGUNGEN)
def test_in_einer_bedingung_bleibt_das_urteil_des_modells(
        claim, label, summary):
    assert _lauf(claim, label, summary) == label


# (Claim, Wahrheit, Text). Das Label ist falsch, die Korrektur muss kommen.
# Alle klingen nach Regel, vergleichen aber einen Messwert.
MESSWERTE = [
    ("Mehr als 10 Prozent der Menschen gelten als armutsgefährdet", "true",
     "14,3 % der Bevölkerung gelten als armutsgefährdet."),
    ("Mehr als 20 Prozent der Menschen gelten als armutsgefährdet", "false",
     "14,3 % der Bevölkerung gelten als armutsgefährdet."),
    ("Kassenpatienten müssen über 30 Tage auf ein MRT warten", "true",
     "Kassenpatienten warten im Schnitt 45 Tage auf ein MRT."),
    ("Kassenpatienten müssen über 60 Tage auf ein MRT warten", "false",
     "Kassenpatienten warten im Schnitt 45 Tage auf ein MRT."),
    ("Bei mehr als 30 Prozent der tödlichen Unfälle ist Rasen im Spiel",
     "true", "Bei 37 % der tödlichen Unfälle war überhöhtes Tempo im Spiel."),
    ("Von mehr als 70 Prozent der Befragten wird die Reform abgelehnt",
     "false", "58 % der Befragten lehnen die Reform ab."),
    ("Auf über 60 Prozent der Autobahnen gilt ein Tempolimit", "true",
     "Ein dauerhaftes Tempolimit gilt auf 71 % der Strecken."),
    ("Für ein Rezept muss man mehr als 9 Euro zahlen", "false",
     "Die Rezeptgebühr beträgt 7,55 Euro."),
    ("Wer in Wien mietet, zahlt über 8 Euro pro Quadratmeter", "true",
     "Die Miete beträgt im Schnitt 9,80 Euro pro Quadratmeter."),
    ("In mehr als 80 Ländern ist Homosexualität strafbar", "false",
     "Strafbar ist Homosexualität in 64 Staaten."),
    ("Mit über 50 Prozent der Stimmen wurde er wiedergewählt", "true",
     "Er erhielt 56,8 % der Stimmen."),
    ("Stimmt es, dass Strom über 25 Cent pro Kilowattstunde kostet?", "true",
     "Eine Kilowattstunde Strom kostet 32 Cent."),
    ("Der Bundestag hat beschlossen, dass Schwarzfahren künftig über 50 Euro "
     "kostet", "true", "Schwarzfahren kostet künftig 60 Euro."),
    ("Die Inflation liegt bei über 10 Prozent", "false",
     "Die Teuerung lag zuletzt bei 2,9 %."),
    ("Österreich verstößt mit über 4 Prozent Defizit gegen die EU-Regeln",
     "true", "Das Budgetdefizit liegt bei 4,2 % des BIP."),
]


@pytest.mark.parametrize("claim,wahr,summary", MESSWERTE)
def test_echte_messwerte_werden_weiter_korrigiert(claim, wahr, summary):
    falsch = {"true": "false", "false": "true"}[wahr]
    assert _lauf(claim, falsch, summary) == wahr
    assert _lauf(claim, wahr, summary) == wahr


@pytest.mark.parametrize("text", [
    "nach § 11 azg", "laut §§ 17 und 18", "nach art. 24 der verordnung",
    "gemäß artikel 12", "nach abs. 14", "nach der richtlinie 2003/10/eg",
    "verordnung 261/2004", "nach who/itu h.870", "der co2-ausstoß",
    "nach icd-10", "der grenzwert für pm2,5",
])
def test_fundstellen_und_kennungen_sind_keine_werte(text):
    bereiche = vp._keine_werte(text)
    for z in vp.re.finditer(r"\d+(?:,\d+)?", text):
        assert vp._in_zeitangabe(bereiche, *z.span()), z.group()


@pytest.mark.parametrize("text,wert", [
    ("die inflation lag bei 2,9 %", "2,9"), ("rund 64 staaten", "64"),
    ("es waren 9.197.213 personen", "9.197.213"), ("60–80 prozent", "80"),
    ("sie zahlen 1.095 euro", "1.095"),
])
def test_echte_zahlen_bleiben_werte(text, wert):
    start = text.index(wert)
    assert not vp._in_zeitangabe(vp._keine_werte(text), start,
                                 start + len(wert))


def test_paragraf_bestaetigt_keinen_messwert():
    """E las die 11 aus "§ 11" als Wert über 5."""
    assert _lauf("In Wien gab es über 5 Fälle", "false",
                 "In Wien gab es laut Behörde 3 Fälle nach § 11 AZG."
                 ) == "false"
