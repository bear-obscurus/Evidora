"""Muster N liest keine Zeitangaben und schweigt bei Prozent-Schwellen
(26.12.2026).

Anlass, live auf Prod am 26.12.2026 (Commit 37a334e):

    Claim:   "Die Arbeitslosenquote in Deutschland liegt über 5 Prozent"
    Summary: "... laut Eurostat (2026-10) bei 4,1 % ... Beide Werte liegen
             unter 5 %."
    Modell false (richtig), Muster N las 10 aus "2026-10" -> true.

Zwei Ursachen, zwei Hälften des Fixes:

1. Zeitangaben. Nackte Jahreszahlen waren ausgenommen, ihre Nachbarn nicht:
   "2026-10" ergab 10, "2025/26" ergab 26, "1. Januar 2025" ergab 1 und
   "1.1.2026" ergab 112026.
2. Prozent-Schwellen. Prozentwerte überspringt N als "andere Einheit". Trägt
   die Schwelle selbst ein Prozentzeichen, bleiben nur Zahlen übrig, die nicht
   der gesuchte Wert sind. Dafür sind die Pattern E, F und H da.

Eine Zeitangabe wird nicht übersprungen, sondern macht die Zuschreibung
mehrdeutig. Beim Überspringen wurde N im Replay an fünf Mammographie-Antworten
neu aktiv und drehte jede davon falsch.

Dependency-light: kein Netz, kein Modell.
"""

import sys
from pathlib import Path

import pytest

BACKEND = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BACKEND))

from services import verdict_postprocess as vp  # noqa: E402

PARTNER = "In Deutschland sterben jedes Jahr {} Frauen durch ihren Partner"


def _lauf(claim, label, summary):
    return vp.apply_verdict_postprocessing(
        {"verdict": label, "confidence": 0.85, "summary": summary,
         "evidence": [{"source": "Quelle", "url": "https://example.test/x"}]},
        [], claim)["verdict"]


def _lies(summary, schwelle="300"):
    return vp.zahl_zum_claim_gegenstand(
        PARTNER.format("über " + schwelle).lower(), summary.lower(), schwelle)


# --------------------------------------------------------------------------
# Die Live-Texte, wörtlich
# --------------------------------------------------------------------------

LIVE_DE = (
    "Die aktuelle Arbeitslosenquote in Deutschland liegt laut Eurostat "
    "(2026-10) bei 4,1 % und laut OECD (2026-10) bei 4,1 %. Beide Werte "
    "liegen unter 5 %.")
LIVE_IT = (
    "Die aktuelle Arbeitslosenquote in Italien liegt laut Eurostat (2026-09) "
    "bei 6,4 %, OECD (2026-10) bei 6,5 % und World Bank (2025) bei 6,39 %. "
    "Alle Werte liegen unter 7 %.")
LIVE_PL = (
    "Die Arbeitslosenquote in Polen lag laut Eurostat und OECD im Oktober "
    "2026 bei 3,6 %. Damit liegt sie deutlich unter 6 %.")


@pytest.mark.parametrize("claim,summary,richtig", [
    ("Die Arbeitslosenquote in Deutschland liegt über 5 Prozent", LIVE_DE, "false"),
    ("Die Arbeitslosenquote in Italien liegt unter 7 Prozent", LIVE_IT, "true"),
    ("Die Arbeitslosenquote in Polen liegt über 6 Prozent", LIVE_PL, "false"),
], ids=["Deutschland", "Italien", "Polen"])
@pytest.mark.parametrize("label", ["true", "false"])
def test_live_texte(claim, summary, richtig, label):
    """Ein richtiges Label bleibt, ein falsches korrigieren F und H — und N
    macht deren Korrektur nicht mehr rückgängig."""
    assert _lauf(claim, label, summary) == richtig


# --------------------------------------------------------------------------
# Prozent-Schwelle: N schweigt auch ohne Zeitangabe im Text
# --------------------------------------------------------------------------

# Text aus der Messung der Zahlen-Treue (22.12.2026). N las die Nummer der
# Umfrage (105) als Wert und machte aus "unter 60" ein false.
EUROBAROMETER = (
    "Laut Standard Eurobarometer 102 (Herbst 2024) vertrauten 51 % der "
    "EU-Bürger:innen der EU 'eher'. Der Claim bezieht sich auf 'heute', doch "
    "neuere Daten (Eurobarometer 105, Frühjahr 2026) zeigen 49 % Vertrauen in "
    "die EU — die Zahl 51 % ist damit nicht aktuell, aber historisch korrekt.")


@pytest.mark.parametrize("schwelle", [
    "unter 60 Prozent", "unter 60 %", "unter 60%", "weniger als 60 Prozent",
    "höchstens 60 Prozent",
])
def test_prozent_schwelle_liest_keine_fremden_zahlen(schwelle):
    claim = f"Laut Eurobarometer vertrauen heute {schwelle} der EU"
    assert _lauf(claim, "true", EUROBAROMETER) == "true"


# --------------------------------------------------------------------------
# Zeitangaben sind nie ein Wert
# --------------------------------------------------------------------------

ZEITANGABEN = [
    "2026-10", "2026-10-05", "2025/26", "2025–26", "10/2026",
    "1.1.2026", "16.09.2026", "1. 1. 2026", "31.12.", "31.12.26",
    "1. Jänner 2026", "1. Januar 2025", "17. Juni", "1. bis 31. Juli 2026",
    "3. Quartal 2026", "1. Halbjahr 2026", "KW 41", "Kalenderwoche 41/2026",
]


@pytest.mark.parametrize("zeit", ZEITANGABEN)
def test_zeitangabe_ist_keine_zuschreibung(zeit):
    s = (f"Zu Frauen, die in Deutschland durch ihren Partner sterben, nennt das "
         f"Bundeskriminalamt (Stand {zeit}) keine Zahl.")
    assert _lies(s) is None


@pytest.mark.parametrize("zeit", ["2026-10", "2025/26", "1. Januar 2026"])
def test_zeitangabe_dreht_kein_label(zeit):
    """10, 26 und 1 liegen unter 300 und machten aus true ein false."""
    s = (f"Zu Frauen, die in Deutschland durch ihren Partner sterben, nennt das "
         f"Bundeskriminalamt (Stand {zeit}) keine Zahl.")
    assert _lauf(PARTNER.format("über 300"), "true", s) == "true"


@pytest.mark.parametrize("text,wert", [
    ("133 Frauen", 133), ("1.500 Frauen", 1500), ("9.197.213 Frauen", 9197213),
    ("im Jahr 2024 – 12 Frauen", 12), ("im Jahr 2024 133 Frauen", 133),
    ("133 im Dezember getötete Frauen", 133),
    ("2022/2023 insgesamt 133 Frauen", 133),
    ("12,5 von 100.000 Frauen", None),
])
def test_messwerte_werden_weiter_gelesen(text, wert):
    """Die Zeitangaben-Regel verschluckt keine echten Zahlen."""
    treffer = _lies(f"In Deutschland starben {text} durch ihren Partner.")
    assert (treffer[0] if treffer else None) == wert


# --------------------------------------------------------------------------
# Gegenproben: Was N kann, kann es weiter
# --------------------------------------------------------------------------

PARTNER_133 = (
    "Laut BKA-Bundeslagebild 2024 starben in Deutschland 133 Frauen durch "
    "Tötungsdelikte im Partnerschaftskontext. Die Behauptung von 'über 300' "
    "bezieht sich vermutlich auf die Gesamtzahl der weiblichen Opfer (328 "
    "vollendete Tötungsdelikte), wobei 133 davon im Partnerschaftskontext "
    "lagen.")


@pytest.mark.parametrize("schwelle,label,richtig", [
    ("über 300", "true", "false"),
    ("mehr als 300", "mostly_true", "false"),
    ("nicht über 300", "false", "true"),
    ("unter 300", "false", "true"),
])
def test_partnertoetungen_werden_weiter_korrigiert(schwelle, label, richtig):
    assert _lauf(PARTNER.format(schwelle), label, PARTNER_133) == richtig


def test_zeitangabe_anderswo_im_text_stoert_die_zuschreibung_nicht():
    s = PARTNER_133 + (" Das Bundeslagebild erscheint einmal im Jahr, zuletzt "
                       "wurde es am 21.11.2025 veröffentlicht.")
    assert _lies(s)[0] == 133.0
    assert _lauf(PARTNER.format("über 300"), "true", s) == "false"


def test_anzahl_neben_prozent_im_claim_rechnet_weiter():
    """Nur die Einheit der Schwelle selbst zählt, nicht ein Prozent
    irgendwo im Claim."""
    claim = (PARTNER.format("über 300")
             + ", das sind 40 Prozent aller getöteten Frauen")
    assert _lauf(claim, "true", PARTNER_133) == "false"


# --------------------------------------------------------------------------
# N feuert nur seltener, nie öfter
# --------------------------------------------------------------------------

# Text aus QA50H (#21). "Unter 50" ist hier ein Alter. Bisher verhinderte nur
# das Datum neben der 40, dass N "40 < 50, also wahr" rechnete.
MAMMOGRAPHIE = (
    "Die USPSTF empfiehlt seit 30.04.2024 Mammographie-Screening alle zwei "
    "Jahre für Frauen von 40 bis 74 Jahren (Grade B). Österreich lädt Frauen "
    "ab 45 Jahren automatisch ein, 40–44-Jährige nach einmaliger Anmeldung. "
    "Die Behauptung, Mammographie werde Frauen unter 50 nicht empfohlen, ist "
    "damit überholt.")


@pytest.mark.parametrize("label", ["false", "mostly_false"])
def test_zeitangabe_macht_die_zuschreibung_mehrdeutig(label):
    assert _lauf("Mammographie wird Frauen unter 50 nicht empfohlen",
                 label, MAMMOGRAPHIE) == label


def test_zahl_und_zeitangabe_gleich_gut_verankert_entscheidet_nichts():
    """Bekannte Grenze: Steht das Datum direkt neben der Zahl, schweigt N —
    wie bisher."""
    s = "In Deutschland starben 2025/26 133 Frauen durch ihren Partner."
    assert _lies(s) is None
