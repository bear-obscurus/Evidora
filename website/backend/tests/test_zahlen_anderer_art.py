"""Zahlen, die nicht zur Frage gehören, drehen kein Urteil (27.12.2026).

Zwei Live-Befunde, beide in der Nachbearbeitung, nicht im Modell:

    Claim:   "In Österreich sind weniger Haushalte mit Wohnkosten überlastet
              als im EU-Schnitt"
    Summary: "9,1 % der Haushalte mit Wohnkosten überlastet (>40 % des
              Einkommens), während der EU-Schnitt bei 9,5 % lag"
    Modell true (richtig), Pattern G2 las 40 gegen 9,5 -> false.

    Claim:   "Langzeitarbeitslose über 50 dürfen ... dazuverdienen"
    Summary: "... Personen mit 365 Tagen AMS-Bezug ..."
    Modell mostly_false, Pattern E las 365 > 50 -> true.

Die 40 ist die Schwelle einer Definition, die 50 ein Lebensalter, die 365
eine Zahl von Tagen. Pattern E allein zu reparieren genügt nicht: H liest
danach dieselbe Zahl, und Muster P rechnet weiter, wenn G schweigt. Deshalb
prüfen E, H, N und P gemeinsam, G und G2 über den Entitäts-Wert.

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


WENIGER = ("In Österreich sind weniger Haushalte mit Wohnkosten überlastet "
           "als im EU-Schnitt")
MEHR = ("In Österreich sind mehr Haushalte mit Wohnkosten überlastet "
        "als im EU-Schnitt")


# --------------------------------------------------------------------------
# Die Schwelle einer Definition ist kein Wert
# --------------------------------------------------------------------------

DEFINITIONEN = [
    "(>40 % des Einkommens)",                       # Wortlaut live
    "(Schwelle >40 % des Einkommens)",              # Wortlaut live
    "(≥ 40 % des Einkommens)",
    "(ab 40 % des Einkommens)",
    "(40 % oder mehr des Einkommens)",
    "(Wohnkosten, die 40 % des Einkommens übersteigen)",
    "(40-%-Schwelle)",
    "(Schwelle: 40 % des Einkommens)",
]


@pytest.mark.parametrize("definition", DEFINITIONEN)
def test_g2_definition_dreht_das_richtige_urteil_nicht(definition):
    summary = (f"In Österreich waren 2023 9,1 % der Haushalte mit Wohnkosten "
               f"überlastet {definition}, während der EU-Schnitt bei 9,5 % "
               f"lag.")
    # Heute wird aus true ein mostly_true: Pattern D findet "wenig" in
    # "weniger". Das ist ein eigener Fehler, hier zählt die Richtung.
    assert _lauf(WENIGER, "true", summary) in ("true", "mostly_true")
    assert _lauf(MEHR, "false", summary) == "false"


@pytest.mark.parametrize("claim,label,summary", [
    ("Über 20 Prozent der Haushalte sind mit Wohnkosten überlastet", "false",
     "2023 waren 9,1 % der Haushalte mit Wohnkosten überlastet (>40 % des "
     "Einkommens)."),
    ("Unter 20 Prozent der Haushalte sind mit Wohnkosten überlastet", "true",
     "Der Anteil lag im einstelligen Bereich; überlastet heißt >40 % des "
     "Einkommens."),
    ("Über 30 Prozent der Beschäftigten haben eine Behinderung", "false",
     "Dazu fehlen Zahlen. Begünstigt ist, wer eine Behinderung ab 50 % hat."),
])
def test_e_und_h_lesen_die_definition_nicht(claim, label, summary):
    assert _lauf(claim, label, summary) == label


def test_g_laendervergleich_liest_die_definition_nicht():
    assert _lauf(
        "In Kärnten ist die Quote der Überlasteten niedriger als in Tirol",
        "true",
        "In Kärnten gelten mit Wohnkosten ab 40 % des Einkommens weniger "
        "Haushalte als überlastet, in Tirol sind es 9,5 %.") == "true"


def test_muster_p_rechnet_nicht_mit_der_definition():
    assert _lauf(
        "Die ÖBB ist pünktlicher als die Deutsche Bahn", "mostly_false",
        "Für die ÖBB fehlt ein Wert, als pünktlich gilt ein Netz ab 80 %. "
        "Die Deutsche Bahn erreichte 62,5 %.") == "mostly_false"


@pytest.mark.parametrize("text,zahl,erwartet", [
    ("überlastet (>40 % des einkommens)", "40", True),
    ("betriebe mit ≥ 50 betten", "50", True),
    ("behinderung ab 50 %", "50", True),
    ("behinderung ab etwa 50 %", "50", True),
    ("die 80-%-schwelle", "80", True),
    ("wer 40 % und mehr zahlt", "40", True),
    ("kosten, die 40 % des einkommens übersteigen, gelten", "40", True),
    ("wien überschreitet mit 24 % den grenzwert", "24", False),
    ("24 % überschreitet den grenzwert deutlich", "24", False),
    ("die quote stieg -> 24 %", "24", False),          # Pfeil
    ("9,1 % < 9,5 %", "9,5", False),                   # Vergleich
    ("9,1 % der haushalte", "9,1", False),
    ("es ging bergab 5 %", "5", False),
    ("133 frauen und 40 % mehr männer", "40", False),
])
def test_definitionsschwelle_erkennen(text, zahl, erwartet):
    start = text.rindex(zahl)
    assert vp._ist_definitionsschwelle(
        text, start, start + len(zahl)) is erwartet


# --------------------------------------------------------------------------
# "über 50" ist ein Alter
# --------------------------------------------------------------------------

_AUSNAHME = ("Seit 1. Jänner 2026 dürfen Langzeitarbeitslose in Österreich nur "
             "noch in Ausnahmefällen geringfügig dazuverdienen. Eine dieser "
             "Ausnahmen gilt für Personen mit 365 Tagen AMS-Bezug UND einem "
             "Alter von 50+ oder einer Behinderung ab 50 %. ")


@pytest.mark.parametrize("schluss", [
    "Die Behauptung suggeriert eine generelle Erlaubnis für alle "
    "Langzeitarbeitslosen über 50, was nicht zutrifft.",
    "Ohne diese Voraussetzungen ist ein Zuverdienst nicht erlaubt.",
])
def test_live_zuverdienst_bleibt_beim_urteil_des_modells(schluss):
    assert _lauf("Langzeitarbeitslose über 50 dürfen in Österreich 2026 weiter "
                 "geringfügig dazuverdienen", "mostly_false",
                 _AUSNAHME + schluss) == "mostly_false"


@pytest.mark.parametrize("claim", [
    "Langzeitarbeitslose über 50 dürfen weiter dazuverdienen",
    "Arbeitslose Personen über 50 Jahre dürfen dazuverdienen",
    "Über 50-Jährige dürfen als Langzeitarbeitslose dazuverdienen",
    "Pensionistinnen über 60 dürfen dazuverdienen",
    "wer über 55 ist, darf weiter dazuverdienen",
])
@pytest.mark.parametrize("zusatz", [
    "nach 365 Tagen Bezug.",
    "nach 78 Wochen Bezug.",
    "nach einer 365-tägigen Wartefrist.",
    "bei einer Grenze um 551,10 Euro im Monat.",
    "in derzeit 120 Betrieben.",
])
def test_keine_zahl_bestaetigt_ein_alter(claim, zusatz):
    assert _lauf(claim, "mostly_false", "Das ist nur in Ausnahmefällen erlaubt, "
                 "etwa " + zusatz) == "mostly_false"


def test_h_widerlegt_keine_altersgruppe():
    """Echter Text, verschobene Schwelle: H sah 40, 74 und 45, alle unter 80."""
    assert _lauf(
        "Mammographie wird Frauen über 80 nicht empfohlen", "true",
        "Die USPSTF empfiehlt Mammographie-Screening alle zwei Jahre für "
        "Frauen von 40 bis 74 Jahren, Österreich lädt Frauen ab 45 "
        "automatisch ein.") == "true"


@pytest.mark.parametrize("claim,erwartet", [
    ("langzeitarbeitslose über 50 dürfen dazuverdienen", True),
    ("mammographie wird frauen unter 50 nicht empfohlen", True),
    ("patient:innen über 65 zahlen weniger", True),
    ("menschen im alter von über 80 sind betroffen", True),
    ("über 50-jährige finden schwer arbeit", True),
    ("die arbeitslosenquote über 5 ist selten", False),
    ("die inflation liegt über 10", False),
    ("frauen über 20 prozent schlechter bezahlt", False),
    ("beschäftigte über 40 stunden im einsatz", False),
    ("in wien leben menschen über 100.000 an der zahl", False),
    ("es sterben frauen, über 300 pro jahr", False),
])
def test_alter_erkennen(claim, erwartet):
    m = vp._N_SCHWELLE_RE.search(claim)
    assert vp.schwelle_ist_alter(claim, *m.span()) is erwartet


# --------------------------------------------------------------------------
# Tage sind keine Hallenbäder und Wochen keine Tage
# --------------------------------------------------------------------------

@pytest.mark.parametrize("claim,label,summary", [
    ("In Wien gibt es über 20 Hallenbäder", "false",                    # E
     "Wien betreibt zwölf Hallenbäder. Die Frist für den Umbau beträgt "
     "90 Tage."),
    ("In Wien gibt es unter 20 Hallenbäder", "true",                    # H
     "Wien betreibt zwölf Hallenbäder. Die Frist für den Umbau beträgt "
     "90 Tage."),
    ("In Wien gibt es unter 20 Hallenbäder", "true",                    # H
     "Wien betreibt zwölf Hallenbäder, die ältesten seit 95 Jahren."),
    ("Die Karenz dauert über 50 Tage", "true",                          # H
     "Die Karenz dauert 12 Wochen."),
    ("In Deutschland sterben jedes Jahr über 300 Frauen durch ihren Partner",
     "true",                                                           # N
     "Wie viele Frauen durch ihren Partner sterben, ist offen; die Frauen "
     "warten im Schnitt 14 Tage auf Schutz vor dem Partner."),
])
def test_andere_zeiteinheit_dreht_nichts(claim, label, summary):
    assert _lauf(claim, label, summary) == label


@pytest.mark.parametrize("text,einheit", [
    (" tagen ams-bezug", "tag"), ("-tägige frist", "tag"),
    (" krankenstandstage", "tag"), (" bis 74 jahren", "jahr"),
    ("-stunden-woche", "stunde"), (" monate", "monat"), ("-wöchig", "woche"),
    (" täglich", None), (" tagesgäste", None), (" pro jahr", None),
    (" % der tage", None), (" frauen", None),
])
def test_zeiteinheit_erkennen(text, einheit):
    assert vp._zeiteinheit("12" + text, 2) == einheit


# --------------------------------------------------------------------------
# Gegenprobe: Echte Widersprüche werden weiter korrigiert
# --------------------------------------------------------------------------

@pytest.mark.parametrize("claim,label,summary,erwartet", [
    # G2, auch mit einer Definition hinter den Werten
    (WENIGER, "false",
     "Haushalte mit hohen Wohnkosten: Österreich 9,1 %, EU-Schnitt 9,5 %.",
     "true"),
    ("Photovoltaik liefert in Österreich mehr Strom als Windkraft", "true",
     "Windkraft kam auf 13,8 %, Photovoltaik auf 7,5 % (Ziel: >50 %).",
     "false"),
    # E und H, der Messwert steht neben der Definition
    ("Über 5 Prozent der Haushalte sind mit Wohnkosten überlastet", "false",
     "2023 waren 9,1 % der Haushalte mit Wohnkosten überlastet (>40 % des "
     "Einkommens).", "true"),
    ("Das KlimaTicket kostet über 1000 Euro", "false",
     "Das KlimaTicket kostet 1.095 € und gilt 365 Tage.", "true"),
    ("In Wien gibt es über 20 Hallenbäder", "true",
     "Wien betreibt 12 Hallenbäder, die Umbaufrist beträgt 10 Tage.",
     "false"),
    # Dieselbe Einheit bleibt vergleichbar
    ("Der Krankenstand dauert im Schnitt über 10 Tage", "false",
     "Im Schnitt waren es 14,8 Tage je Person.", "true"),
    ("Der Krankenstand dauert im Schnitt unter 10 Tage", "true",
     "Im Schnitt waren es 14,8 Tage je Person.", "false"),
    ("Das Gesetz gilt seit über 30 Jahren", "true",
     "Es gilt seit 27 Jahren.", "false"),
    # Der Schwelle fehlt die Einheit, aber der Claim misst eine Zeit
    ("Die Krankenstandstage liegen im Schnitt über 10", "false",
     "Im Schnitt waren es 14,8 Tage je Person.", "true"),
    ("Die Lebenserwartung liegt in Österreich über 80", "false",
     "Sie beträgt 81,5 Jahre.", "true"),
    ("Das Pensionsantrittsalter der Frauen liegt über 62", "true",
     "Es lag zuletzt bei 60,9 Jahren.", "false"),
])
def test_echte_widersprueche_werden_korrigiert(claim, label, summary, erwartet):
    assert _lauf(claim, label, summary) == erwartet


# --------------------------------------------------------------------------
# Der Preis: Hier unterbleibt eine Korrektur, die vorher stimmte
# --------------------------------------------------------------------------

@pytest.mark.parametrize("claim,summary", [
    ("Das KlimaTicket kostet über 1000 Euro",
     "Das KlimaTicket gibt es ab 1.095 €."),
    ("Beim Einsatz waren über 10.000 Menschen dabei",
     "Gezählt wurden >11.000 Menschen."),
    ("Der Krankenstand dauert über 2 Wochen",
     "Er dauert im Schnitt 20 Tage."),
    ("Auf den Bescheid wartet man über 50", "Im Schnitt sind es 60 Tage."),
    ("In Österreich nehmen Senioren über 5 Medikamente",
     "Im Schnitt sind es 7 Medikamente."),
    ("Windkraft liefert mehr Strom als Photovoltaik",
     "Windkraft (Anlagen ab 50 % Förderung) kam auf 13,8 %, Photovoltaik auf "
     "7,5 %."),
])
def test_im_zweifel_bleibt_das_urteil_des_modells(claim, summary):
    assert _lauf(claim, "false", summary) == "false"
