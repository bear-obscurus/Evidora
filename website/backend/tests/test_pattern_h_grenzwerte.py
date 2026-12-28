"""Eine Mindest- oder Höchstgrenze ist kein Messwert (28.12.2026).

    Claim:   "Wer mehr als 70 Prozent Behinderung hat, darf weiter
              dazuverdienen"
    Summary: "Personen mit mindestens 50 % Behinderung dürfen ... weiter
              dazuverdienen."
    Modell true (richtig), Pattern H las 50 < 70 -> false.

Pattern E überspringt "mindestens" und "höchstens" seit QA50D, Pattern H
kannte die Wörter nur bei Claims mit einem Ort. Gefunden beim Nachspiel von
PR 351: Muster N hatte solche Drehungen bis dahin zufällig zurückgenommen.

H schweigt jetzt bei jeder Grenze, auch wenn ihre Richtung zu passen scheint.
Zwei mildere Fassungen sind gemessen und verworfen:

- Die Grenze zählt nur in die Richtung, die sie belegt: "über 30 Prozent
  reichen" wird dann von "mindestens 50 %" bestätigt.
- Die Grenze darf widerlegen, aber nie bestätigen: "unter 3 Prozent fliegt
  eine Partei aus dem Nationalrat" wird dann von "mindestens 4 %" widerlegt.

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


BEHINDERUNG = ("Personen mit mindestens 50 % Behinderung dürfen nach einem "
               "Jahr weiter dazuverdienen.")
AMS = "Der Zuverdienst ist erlaubt, wenn mindestens 365 Tage Geld vom AMS " \
      "bezogen wurden."
VOLKSBEGEHREN = ("Das Parlament muss ein Volksbegehren behandeln, wenn es "
                 "mindestens 100.000 Unterschriften hat.")
HUERDE = ("Für den Einzug in den Nationalrat braucht eine Partei mindestens "
          "4 % der Stimmen.")
GERINGFUEGIG = ("Geringfügig beschäftigt ist, wer höchstens 551,10 Euro im "
                "Monat verdient.")
HANDGEPAECK = ("Im Handgepäck sind Behälter mit maximal 100 ml Flüssigkeit "
               "erlaubt.")
PROMILLE = "Am Steuer sind bis zu 0,49 Promille erlaubt."

# Das Label ist jeweils richtig und muss stehen bleiben.
REGELN = [
    # erfüllt die Regel locker, H las die Grenze als zu kleinen/großen Wert
    ("Wer mehr als 70 Prozent Behinderung hat, darf weiter dazuverdienen",
     "true", BEHINDERUNG),
    ("Wer über 400 Tage Geld vom AMS bezogen hat, darf dazuverdienen",
     "true", AMS),
    ("Ein Volksbegehren mit über 200.000 Unterschriften muss das Parlament "
     "behandeln", "true", VOLKSBEGEHREN),
    ("Eine Partei mit über 5 Prozent der Stimmen kommt in den Nationalrat",
     "true", HUERDE),
    ("Wer unter 400 Euro im Monat verdient, ist geringfügig beschäftigt",
     "true", GERINGFUEGIG),
    ("Im Handgepäck sind Behälter mit weniger als 80 ml Flüssigkeit erlaubt",
     "true", HANDGEPAECK),
    ("Mit unter 0,3 Promille darf man Auto fahren", "true", PROMILLE),
    # verfehlt die Regel, H las die Grenze als Bestätigung
    ("Schon mit über 30 Prozent Behinderung darf man weiter dazuverdienen",
     "false", BEHINDERUNG),
    ("Schon nach mehr als 200 Tagen Geld vom AMS ist der Zuverdienst erlaubt",
     "false", AMS),
    ("Ein Volksbegehren mit mehr als 50.000 Unterschriften muss das "
     "Parlament behandeln", "false", VOLKSBEGEHREN),
    ("Wer unter 700 Euro im Monat verdient, ist immer geringfügig "
     "beschäftigt", "false", GERINGFUEGIG),
    ("Mit unter 0,8 Promille darf man immer Auto fahren", "false", PROMILLE),
    # verneint oder verneinend gemeint: Auch widerlegen darf die Grenze nicht
    ("Mit unter 40 Prozent Behinderung darf man nicht weiter dazuverdienen",
     "true", BEHINDERUNG),
    ("Ein Volksbegehren mit weniger als 50.000 Unterschriften scheitert",
     "true", VOLKSBEGEHREN),
    ("Mit weniger als 3 Prozent der Stimmen fliegt eine Partei aus dem "
     "Nationalrat", "true", HUERDE),
    ("Wer mehr als 700 Euro im Monat verdient, verliert die geringfügige "
     "Beschäftigung", "true", GERINGFUEGIG),
    ("Im Handgepäck sind Behälter mit über 150 ml Flüssigkeit verboten",
     "true", HANDGEPAECK),
]


@pytest.mark.parametrize("claim,label,summary", REGELN)
def test_grenze_einer_regel_dreht_kein_richtiges_urteil(claim, label, summary):
    assert _lauf(claim, label, summary) == label


@pytest.mark.parametrize("wort", [
    "mindestens", "min.", "mindestens rund", "wenigstens", "zumindest", "ab"])
def test_jedes_wort_fuer_die_mindestgrenze(wort):
    assert _lauf(REGELN[0][0], "true",
                 BEHINDERUNG.replace("mindestens", wort)) == "true"


@pytest.mark.parametrize("wort", [
    "höchstens", "hoechstens", "maximal", "max.", "bis zu", "maximal etwa"])
def test_jedes_wort_fuer_die_hoechstgrenze(wort):
    assert _lauf(REGELN[4][0], "true",
                 GERINGFUEGIG.replace("höchstens", wort)) == "true"


# --- Gegenproben: Echte Messwerte korrigieren weiter -----------------------

@pytest.mark.parametrize("claim,label,summary,richtig", [
    ("Die Inflation liegt über 10 Prozent", "true",
     "Die Inflation liegt bei 2,9 %.", "false"),
    ("Die Inflation liegt unter 10 Prozent", "false",
     "Die Inflation liegt bei 2,9 %.", "true"),
    ("Österreich hat über 9 Millionen Einwohner", "false",
     "Österreich hat 9.197.213 Einwohner.", "true"),
    ("Österreich hat über 9,3 Millionen Einwohner", "true",
     "Österreich hat 9.197.213 Einwohner.", "false"),
    # "über" und "unter" stehen meist vor einem gerundeten Messwert
    ("Die Inflation liegt über 10 Prozent", "true",
     "Die Inflation liegt bei knapp unter 3 %.", "false"),
])
def test_echte_messwerte_korrigieren_weiter(claim, label, summary, richtig):
    assert _lauf(claim, label, summary) == richtig


def test_grenze_auf_derselben_seite_stoert_einen_messwert_nicht():
    """Der gemessene Wert entscheidet, die Grenze daneben nicht."""
    assert _lauf("Die Inflation liegt über 10 Prozent", "true",
                 "Die Inflation liegt bei 2,9 %, das Ziel sind höchstens "
                 "2 %.") == "false"


# --- Der Preis, damit er nicht unbemerkt größer oder kleiner wird ----------

@pytest.mark.parametrize("claim,label,summary", [
    ("In Wien gab es 2025 unter 100 Vorfälle", "true",
     "Laut Bericht gab es 2025 mindestens 130 Vorfälle in Wien."),
    ("Über 50 Prozent der Befragten sind dafür", "false",
     "Laut Studie sind mindestens 60 % der Befragten dafür."),
    ("Mit unter 40 Prozent Behinderung darf man weiter dazuverdienen", "true",
     BEHINDERUNG),
])
def test_bewusster_verlust_das_label_des_modells_bleibt(claim, label, summary):
    """Hier wäre die Korrektur richtig gewesen. Ob die Grenze eine Regel oder
    eine Messung beschreibt, sieht H nicht, deshalb schweigt es."""
    assert _lauf(claim, label, summary) == label


@pytest.mark.parametrize("text,zahl,ist_grenze", [
    ("mindestens 50 % behinderung", "50", True),
    ("maximal (rund 100 ml)", "100", True),
    ("bis zu 0,49 promille", "0,49", True),
    ("ab 50 % behinderung", "50", True),
    ("bei 50 % der befragten", "50", False),
    ("über 9 millionen einwohner", "9", False),
    ("mindestens zwei studien nennen 50 %", "50", False),
])
def test_ist_grenzwert(text, zahl, ist_grenze):
    start = text.index(zahl)
    assert vp._ist_grenzwert(text, start, start + len(zahl)) is ist_grenze
