"""Muster N liest das untere Ende einer Prozent-Spanne nicht als Anzahl
(26.12.2026).

N überspringt Prozentwerte als "andere Einheit". In "35–40 %" trägt aber nur
die 40 das Zeichen; die 35 galt als Anzahl und drehte "über 300 Frauen" von
true auf false. In 15 von 101 alten Texten, in denen N überhaupt eine Zahl
las, war es genau so ein unteres Ende.

Wie eine Zeitangabe wird sie nicht übersprungen, sondern bleibt als Kandidat
ohne Wert stehen. Beim Überspringen las N in einem alten Text zu Solarmodulen
statt der 90 aus "90–94 %" neu eine andere falsche Zahl.

Dependency-light: kein Netz, kein Modell.
"""

import sys
from pathlib import Path

import pytest

BACKEND = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BACKEND))

from services import verdict_postprocess as vp  # noqa: E402

PARTNER = "In Deutschland sterben jedes Jahr {} Frauen durch ihren Partner"
OHNE_ZAHL = ("Zu Frauen, die in Deutschland durch ihren Partner sterben, fehlt "
             "eine Zahl; {}.")


def _lauf(claim, label, summary):
    return vp.apply_verdict_postprocessing(
        {"verdict": label, "confidence": 0.85, "summary": summary,
         "evidence": [{"source": "Quelle", "url": "https://example.test/x"}]},
        [], claim)["verdict"]


def _lies(summary, claim=PARTNER.format("über 300"), schwelle="300"):
    return vp.zahl_zum_claim_gegenstand(claim.lower(), summary.lower(), schwelle)


SPANNEN = [
    "35–40 % der Taten geschehen in Trennungen",
    "35-40 % der Taten geschehen in Trennungen",
    "35 bis 40 Prozent der Taten geschehen in Trennungen",
    "zwischen 35 und 40 % der Taten geschehen in Trennungen",
    "35,5–40,2 % der Taten geschehen in Trennungen",
    "ihr Anteil stieg von 12 auf 27,5 Prozent",
]


@pytest.mark.parametrize("spanne", SPANNEN)
def test_spanne_ist_keine_anzahl(spanne):
    assert _lies(OHNE_ZAHL.format(spanne)) is None


@pytest.mark.parametrize("spanne", SPANNEN)
@pytest.mark.parametrize("schwelle,label", [
    ("über 300", "true"), ("unter 300", "false"), ("nicht über 300", "false"),
])
def test_spanne_dreht_kein_label(spanne, schwelle, label):
    """35 und 12 liegen unter 300 und entschieden damit jede Richtung."""
    assert _lauf(PARTNER.format(schwelle), label,
                 OHNE_ZAHL.format(spanne)) == label


# --------------------------------------------------------------------------
# Gegenproben: Was N kann, kann es weiter
# --------------------------------------------------------------------------

@pytest.mark.parametrize("text,wert", [
    ("133 Frauen", 133), ("133 bis 140 Frauen", None),
    ("133 Frauen und 40 % mehr Männer", 133),
    ("im Jahr 2024 133 Frauen", 133),
])
def test_anzahlen_werden_weiter_gelesen(text, wert):
    """Eine Spanne von Anzahlen bleibt wie bisher mehrdeutig."""
    treffer = _lies(f"In Deutschland starben {text} durch ihren Partner.")
    assert (treffer[0] if treffer else None) == wert


@pytest.mark.parametrize("schwelle,label,richtig", [
    ("über 300", "true", "false"), ("unter 300", "false", "true"),
])
def test_n_korrigiert_neben_einer_spanne(schwelle, label, richtig):
    """Text aus QA50F mit einem Zusatzsatz. Die 328 hält Pattern H still,
    korrigieren kann nur N; die Spanne ist schlechter verankert als die 133."""
    s = ("Laut BKA-Bundeslagebild 2024 starben in Deutschland 133 Frauen durch "
         "Tötungsdelikte im Partnerschaftskontext. Die Behauptung von 'über "
         "300' bezieht sich vermutlich auf die Gesamtzahl der weiblichen Opfer "
         "(328 vollendete Tötungsdelikte), wobei 133 davon im "
         "Partnerschaftskontext lagen. Laut Lagebild geschahen 35–40 % der "
         "Taten in Trennungen.")
    assert _lauf(PARTNER.format(schwelle), label, s) == richtig


# --------------------------------------------------------------------------
# N feuert nur seltener: Die Spanne bleibt als Kandidat ohne Wert stehen
# --------------------------------------------------------------------------

def test_spanne_macht_die_zuschreibung_mehrdeutig():
    """Ohne die Spanne wäre die 14 (eine Aktenzahl, keine Todesfälle) die
    einzige verankerte Zahl."""
    s = ("Von den Frauen, die in Deutschland durch ihren Partner sterben, "
         "waren 35–40 % getrennt; ausgewertet wurden 14 Akten.")
    assert _lies(s) is None
    assert _lauf(PARTNER.format("nicht unter 300"), "true", s) == "true"
