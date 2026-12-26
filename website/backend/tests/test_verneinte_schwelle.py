"""Verneinte Schwelle in den Mustern E, F, H und N (26.12.2026).

Befund aus der Messung der Feldreihenfolge: "Die Inflation in Österreich
liegt nicht über 10 Prozent" ist wahr, das Modell urteilte in 6 von 6 Läufen
``true`` — und die Nachbearbeitung machte in 2 davon ``false`` daraus. Pattern F
las "über 10" im Claim und "unter 10 %" in der Begründung als Widerlegung und
übersah das "nicht".

Dieselbe Lücke steckte in Pattern E (Gegenrichtung) und in Muster N, das bei
verneinter Schwelle jedes Label auf die falsche Seite stellte. Pattern H kannte
die Verneinung schon, aber nur direkt vor der Schwelle ("nicht bei über 10"
nicht).

Dependency-light: reine Kaskaden-Tests, kein Netz, kein Modell.
"""
import pytest

from services import verdict_postprocess as vp

UNTEN = ("Die aktuelle Inflation in Österreich liegt laut Eurostat (2025) bei "
         "3,6 % und laut Statistik Austria (2024) bei 2,9 %. Beide Werte liegen "
         "deutlich unter 10 %.")
OBEN = ("Die aktuelle Inflation in Österreich liegt laut Eurostat (2025) bei "
        "12,4 %. Der Wert liegt deutlich über 10 %.")

GEBUNDEN = [
    "liegt nicht über 10 Prozent",
    "liegt nicht bei über 10 Prozent",
    "liegt nicht mehr über 10 Prozent",
    "liegt nicht mehr bei über 10 Prozent",
    "beträgt nicht mehr als 10 Prozent",
    "liegt nicht wirklich über 10 Prozent",
    "lag nie über 10 Prozent",
    "liegt keineswegs über 10 Prozent",
    "ist nicht auf über 10 Prozent gestiegen",
]


def _run(claim, verdict, summary):
    return vp.apply_verdict_postprocessing(
        {"verdict": verdict, "confidence": 0.95, "summary": summary},
        [], claim)["verdict"]


# --- Prozent: E, F und H ---------------------------------------------------

@pytest.mark.parametrize("label", ["true", "false"])
@pytest.mark.parametrize("form", GEBUNDEN)
def test_verneinte_schwelle_werte_darunter_ist_wahr(form, label):
    assert _run(f"Die Inflation in Österreich {form}", label, UNTEN) == "true"


@pytest.mark.parametrize("label", ["true", "false"])
@pytest.mark.parametrize("form", GEBUNDEN)
def test_verneinte_schwelle_werte_darueber_ist_falsch(form, label):
    assert _run(f"Die Inflation in Österreich {form}", label, OBEN) == "false"


def test_wortzahl_verneint_wird_nicht_bestaetigt():
    """Pattern E, Zweig der Zahlwörter ("eine Million")."""
    assert _run("In Wien stehen nicht über eine Million Wohnungen leer", "false",
                "In Wien stehen 1,9 Mio. Wohnungen leer.") == "false"


# --- Muster N: Anzahl statt Prozent ----------------------------------------

@pytest.mark.parametrize("label", ["true", "false"])
@pytest.mark.parametrize("schwelle,anzahl,erwartet", [
    ("nicht über 300", 133, "true"),
    ("nicht mehr als 300", 133, "true"),
    ("nicht über 300", 412, "false"),
    ("nicht weniger als 300", 133, "false"),
    ("nicht weniger als 300", 412, "true"),
])
def test_muster_n_rechnet_mit_der_verneinung(schwelle, anzahl, erwartet, label):
    claim = (f"In Deutschland sterben jedes Jahr {schwelle} Frauen durch "
             f"ihren Partner")
    summary = (f"Laut BKA starben in Deutschland {anzahl} Frauen durch ihren "
               f"Partner.")
    assert _run(claim, label, summary) == erwartet


# --- Gegenproben: Ohne gebundene Verneinung bleibt alles wie bisher ---------

@pytest.mark.parametrize("claim", [
    "Die Inflation in Österreich liegt über 10 Prozent",
    "Die Inflation in Österreich, die nicht überraschend kam, liegt über "
    "10 Prozent",
    "Die Inflation in Österreich ist nicht gesunken und liegt über 10 Prozent",
    "Die Inflation in Österreich liegt nicht nur über 10 Prozent, sie steigt "
    "weiter",
    "Die Inflation in Österreich liegt nicht selten über 10 Prozent",
])
def test_unverneinte_schwelle_wird_weiter_widerlegt(claim):
    assert _run(claim, "true", UNTEN) == "false"


def test_unverneinte_schwelle_wird_weiter_bestaetigt():
    assert _run("Die Inflation in Österreich liegt über 10 Prozent", "false",
                OBEN) == "true"


def test_muster_n_ohne_verneinung_unveraendert():
    assert _run("In Deutschland sterben jedes Jahr über 300 Frauen durch ihren "
                "Partner", "true",
                "Laut BKA starben in Deutschland 133 Frauen durch ihren "
                "Partner.") == "false"


# --- Der Helfer selbst -----------------------------------------------------

@pytest.mark.parametrize("claim,erwartet", [
    ("liegt nicht über 10", True),
    ("liegt nicht bei über 10", True),
    ("liegt nicht mehr bei über 10", True),
    ("liegt keinesfalls über 10", True),
    ("liegt über 10", False),
    ("liegt nicht nur über 10", False),
    ("liegt nicht selten über 10", False),
    ("liegt nicht ganz über 10", False),
    ("kam nicht überraschend und liegt über 10", False),
    # drei Zwischenwörter: nicht mehr gebunden
    ("liegt nicht mehr wirklich bei über 10", False),
])
def test_schwelle_verneint(claim, erwartet):
    assert vp.schwelle_verneint(claim, claim.rindex("über 10")) is erwartet
