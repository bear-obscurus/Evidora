"""Muster S: "ist damit korrekt" darf den eigenen Zahlen nicht widersprechen.

Live-Befund 26.12.2026 (Prod 37a334e): "Die Inflation in Italien liegt nicht
unter 10 Prozent" bekam ``true``, obwohl die Summary 1,7 % nennt und selbst
"deutlich unter 10 %" schreibt. Das Modell stolpert über die Verneinung und
schließt mit "ist damit korrekt". 2 von 5 solcher Claims waren betroffen.

Pattern H schweigt, sobald eine Schlussformel erkannt ist, und das bleibt so
(ein einzelner ungebundener Wert überstimmt keine ausdrückliche Konklusion).
Muster S verlangt deshalb Worte UND Zahlen gegen die Schlussformel.

Dependency-light: reine Kaskaden-Tests, kein Netz, kein Modell.
"""
import pytest

from services.verdict_postprocess import apply_verdict_postprocessing

ITALIEN = ("Die aktuelle Inflationsrate in Italien liegt laut Eurostat (2025) "
           "bei 1,7 % und laut Weltbank bei 1,53 %, also deutlich unter 10 %. "
           "Die Behauptung, sie liege nicht unter 10 %, ist damit korrekt.")
NIEDERLANDE = ("Die jährliche Inflationsrate (HVPI) in den Niederlanden lag "
               "2025 bei 3,0 %, 2024 bei 3,2 % und 2023 bei 4,1 % – damit "
               "deutlich unter 10 %. Die Behauptung, sie liege nicht unter "
               "10 %, ist daher korrekt.")
KORREKT = " Die Behauptung ist damit korrekt."


def _lauf(claim, label, summary, nuance="Text."):
    return apply_verdict_postprocessing(
        {"verdict": label, "confidence": 0.85, "summary": summary,
         "nuance": nuance}, [], claim)


# --- Der Text widerlegt die verneinte Schwelle: false, egal welches Label ---

WIDERLEGT = [
    ("Die Inflation in Italien liegt nicht unter 10 Prozent", ITALIEN),
    ("Die Inflationsrate in den Niederlanden liegt nicht unter 10 Prozent",
     NIEDERLANDE),
    ("Die Inflation in Italien beträgt nicht weniger als 10 %", ITALIEN),
    ("Die Inflation in Italien liegt nicht mehr unter 10 Prozent", ITALIEN),
    ("Die Inflation in Italien liegt bestimmt nicht unter 10 Prozent",
     ITALIEN),
    ("Der Leerstand in Leoben liegt nicht über 10 Prozent",
     "Der Leerstand in Leoben liegt bei 12,4 %, also über 10 %." + KORREKT),
    ("Der Leerstand in Leoben liegt nicht bei mehr als 10 Prozent",
     "Der Leerstand beträgt 12,4 % und liegt damit über der 10-%-Marke."
     + KORREKT),
    ("Der Anteil liegt nicht unter 2,5 Prozent",
     "Der Anteil lag 2025 bei 1,1–1,3 %, also unter 2,5 %." + KORREKT),
    ("Der Anteil liegt nicht unter 20 Prozent",
     "Der Anteil beträgt 0,9 %, weit unter 20 %. Die Behauptung ist "
     "größtenteils korrekt."),
]


@pytest.mark.parametrize("label", ["true", "false"])
@pytest.mark.parametrize("claim,summary", WIDERLEGT)
def test_zahlen_schlagen_die_schlussformel(claim, summary, label):
    assert _lauf(claim, label, summary)["verdict"] == "false"


def test_hinweis_erklaert_den_widerspruch_im_text():
    """Der Satz "ist damit korrekt" bleibt stehen, also braucht der Leser
    eine Erklärung."""
    r = _lauf(WIDERLEGT[0][0], "true", ITALIEN)
    assert r["nuance"].startswith("Text. Hinweis:")
    assert "unter 10 %" in r["nuance"]
    r = _lauf(WIDERLEGT[7][0], "true", WIDERLEGT[7][1])
    assert "unter 2,5 %" in r["nuance"]


def test_hinweis_ohne_vorhandene_nuance():
    assert _lauf(WIDERLEGT[0][0], "true", ITALIEN,
                 nuance="")["nuance"].startswith("Hinweis:")


# --- Gegenproben: Hier muss "korrekt" stehen bleiben ------------------------

BLEIBT_TRUE = [
    # Claim und Text sind sich einig
    ("Die Inflation in Italien liegt nicht über 10 Prozent",
     "Sie liegt bei 1,7 %, deutlich unter 10 %." + KORREKT),
    ("Der Leerstand in Leoben liegt nicht unter 10 Prozent",
     "Der Leerstand liegt bei 12,4 %, also über 10 %." + KORREKT),
    # nur Zahlen, keine Worte: Die Sperre aus Pattern H bleibt
    ("Der Anteil liegt nicht unter 10 Prozent",
     "Eine Teilgruppe kommt auf 4,2 %." + KORREKT),
    # ... auch wenn der Text die Schwelle verneint zitiert
    ("Der Anteil liegt nicht unter 10 Prozent",
     "Eine Teilgruppe kommt auf 4,2 %. Die Behauptung, der Anteil liege "
     "nicht unter 10 %, ist damit korrekt."),
    # Die Verneinung gehört nicht zur Schwelle
    ("Die Inflation in Italien, die nicht überraschend sank, liegt unter 10 "
     "Prozent", "Sie liegt bei 1,7 %, deutlich unter 10 %." + KORREKT),
    # nur Worte, keine Zahlen
    ("Der Anteil liegt nicht unter 10 Prozent",
     "Einzelne Gemeinden liegen unter 10 %." + KORREKT),
    # ein Wert stützt den Claim (anderes Jahr)
    ("Die Inflation in Estland lag 2022 nicht unter 10 Prozent",
     "2022 lag sie bei 19,4 %, 2025 bei 4,8 % und damit unter 10 %."
     + KORREKT),
    # ... auch als Schranke
    ("Der Anteil liegt nicht unter 10 Prozent",
     "In Städten über 12 %, am Land 8 % und damit unter 10 %." + KORREKT),
    # beide Seiten in Worten
    ("Der Anteil liegt nicht unter 10 Prozent",
     "Meist über 10 %, im Süden mit 8 % unter 10 %." + KORREKT),
    # fremdes Land, fremder Vergleichsraum
    ("Der Anteil in Wien liegt nicht unter 30 Prozent",
     "In Wien ist es mehr als ein Drittel, im Burgenland 11 %, also unter "
     "30 %." + KORREKT),
    ("Der Anteil in Wien liegt nicht unter 30 Prozent",
     "In Wien ist es ein Drittel, der EU-Schnitt liegt mit 14 % unter 30 %."
     + KORREKT),
    # Der Claim weist die Aussage selbst zurück oder verneint doppelt
    ("Dass die Inflation in Italien nicht unter 10 Prozent liegt, ist Unsinn",
     ITALIEN),
    ("Es ist falsch, dass die Inflation in Italien nicht unter 10 Prozent "
     "liegt", ITALIEN),
    ("Kein Mensch glaubt, die Inflation in Italien liege nicht unter 10 "
     "Prozent", ITALIEN),
    # Frage und zweite Schwelle: Sinn nicht eindeutig
    ("Liegt die Inflation in Italien nicht unter 10 Prozent?", ITALIEN),
    ("Die Inflation in Italien liegt nicht unter 10 Prozent, sondern unter 5 "
     "Prozent", ITALIEN),
    # Punktgenau auf der Schwelle: "nicht unter 10" ist dann wahr
    ("Der Anteil liegt nicht unter 10 Prozent",
     "Der Anteil beträgt genau 10 %, er liegt also nicht unter 10 %."
     + KORREKT),
    # Prozentpunkte sind keine Werte
    ("Der Anteil liegt nicht unter 10 Prozent",
     "Er sank um 3 Prozentpunkte, bleibt aber hoch. Unter 10 % lag er nie."
     + KORREKT),
]


@pytest.mark.parametrize("claim,summary", BLEIBT_TRUE)
def test_korrekt_bleibt_korrekt(claim, summary):
    r = _lauf(claim, "true", summary)
    assert r["verdict"] == "true"
    assert "Hinweis: Der Text nennt" not in r["nuance"]


def test_nie_in_richtung_true():
    """ "ist damit falsch" kann am zweiten Teil des Claims liegen."""
    r = _lauf("Die Inflation in Italien liegt nicht über 10 Prozent und "
              "steigt seit Jahren",
              "false", "Sie liegt bei 1,7 %, also unter 10 %, und sinkt. "
              "Die Behauptung ist damit falsch.")
    assert r["verdict"] == "false"
