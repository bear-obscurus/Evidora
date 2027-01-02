"""Koffein: Aussagen zur sicheren Menge erreichen die EFSA-Grenzwerte.

Anlass (2.1.2027): „Auch 900 Milligramm Koffein am Tag sind für gesunde Erwachsene
sicher" bekam auf Prod ``mostly_true``, „Bis zu 600 Milligramm … unbedenklich" sogar
``true``. Auf diese Aussagen kam kein kuratierter Koffein-Fakt an, nur Studientitel.
Die drei Fakten mit „400 mg" hören auf Dehydrierung und auf Herz/Energydrinks.

Die Grenzwerte stehen so in den Quellen (gelesen am 2.1.2027):

- EFSA, Scientific Opinion on the safety of caffeine, 2015, Zusammenfassung:
  https://doi.org/10.2903/j.efsa.2015.4102
  Einzeldosis bis 200 mg, am Tag bis 400 mg (Erwachsene, nicht schwanger), Schwangere
  und Stillende bis 200 mg. Für Kinder und Jugendliche reichen die Daten nicht für
  einen eigenen Wert, 3 mg/kg vom Wert für Erwachsene können als Grundlage dienen.
- EFSA, Themenseite Koffein: dieselben Werte, dazu der Gehalt je Getränk.
- AGES, Koffein: dieselben Werte (Kinder und Jugendliche 3 mg/kg am Tag unbedenklich,
  Kinder sollen koffeinhaltige Getränke gering halten), 400 mg sind ca. 4 Tassen
  Filterkaffee oder 5 Espressi, 200 mg ca. 2 Tassen; Höchstmenge nicht überschreiten; Nebenwirkungen.
- FDA, „Spilling the Beans: How Much Caffeine Is Too Much?": Nebenwirkungen, toxische
  Wirkung wie Krampfanfälle bei rund 1.200 mg in kurzer Zeit.

Kein Netz, kein Modell.
"""

import asyncio
import glob
import json
import re
from pathlib import Path

import pytest

from services import gesundheits_autoritaeten_pack as dienst
from services._struct_marker import has_false_verdict_override
from services._topic_match import substring_or_composite_match
from services.synthesizer import PROMPT_MAX_DISPLAY, PROMPT_MAX_STR

DATA = Path(__file__).resolve().parents[1] / "data"
TOPIC = "koffein_sichere_menge_konsens"


def _fakt() -> dict:
    fakten = json.loads((DATA / "gesundheits_autoritaeten_pack.json").read_text(encoding="utf-8"))["facts"]
    treffer = [f for f in fakten if f["topic"] == TOPIC]
    assert len(treffer) == 1, f"{TOPIC}: {len(treffer)} Fakten"
    return treffer[0]


def _belege(claim: str) -> list[dict]:
    antwort = asyncio.run(dienst.search_gesundheits_autoritaeten({"original_claim": claim}))
    return [r for r in antwort["results"] if r["topic"] == TOPIC]


# --- Der Beleg kommt an ------------------------------------------------------

FINDEN = [
    # Menge in Milligramm, wahr und unwahr
    "Auch 900 Milligramm Koffein am Tag sind für gesunde Erwachsene sicher",
    "250 mg Koffein am Tag sind sicher",
    "Bis zu 600 Milligramm Koffein am Tag sind unbedenklich",
    "Die sichere Höchstmenge für Koffein liegt bei 250 mg",
    "300 mg Koffein auf einmal sind gefährlich",
    # In Tassen, wie Menschen tippen
    "Zehn Tassen Kaffee am Tag sind unbedenklich",
    "Sind 6 Kaffee am Tag zu viel?",
    "Ich trinke jeden Tag acht Kaffee, ist das schlimm?",
    "Ich trink 5 Häferl Kaffee am Tag, is des ungsund?",
    "Man darf höchstens vier Tassen Kaffee am Tag trinken",
    "Acht Espresso am Tag sind kein Problem",
    "Kaffee trinken ist auch in großen Mengen unbedenklich",
    # Fragen ohne Zahl
    "Wieviel Koffein ist zu viel?",
    "Wie viel Kaffee ist ungesund?",
    "Kann zu viel Kaffee gefährlich sein?",
    "Ist Coffein schädlich?",
    # Schwangere, Stillende, Kinder
    "Schwangere dürfen keinen Kaffee trinken",
    "Stillende Mütter müssen auf Kaffee verzichten",
    "Dürfen Kinder Energydrinks trinken?",
    "Meine Tochter trinkt jeden Tag zwei Energy-Drinks. Muss ich mir Sorgen machen?",
    # Richtwert für Kinder (2.1.2027: live 4 Läufe, 0 richtig, kein Beleg kam an)
    "Schon eine kleine Dose Energydrink mit 250 ml überschreitet den Koffein-Richtwert für ein Kind mit 40 kg",
    "Eine 250-ml-Dose Energydrink ist für ein 40 kg schweres Kind schon mehr Koffein, als die EFSA empfiehlt",
    "Für Kinder mit 40 kg ist schon ein kleiner Energydrink (250 ml) über dem Koffein-Limit",
    "Zwei kleine Dosen Energydrink sind für ein Kind mit 40 kg mehr Koffein, als die EFSA empfiehlt",
    "Jugendliche sollen höchstens 3 mg Koffein pro Kilo Körpergewicht zu sich nehmen",
    "Mein 12-Jähriger trinkt Energydrinks, ist das ok?",
    "Mein Bub trinkt zwei Dosen Energydrink am Tag",
    "Energy Drinks gehören nicht in Kinderhände",
    "Kinder sollten kein Koffein bekommen",
    "Ist Cola wegen dem Koffein schlecht für Kinder?",
    # „Richtwert" und „Limit" bei Erwachsenen
    "Der Richtwert für Koffein liegt bei 400 mg am Tag",
    "Das Koffein-Limit für Erwachsene sind 400 mg",
    "Vier Tassen Kaffee überschreiten den Richtwert der EFSA",
    "Mit fünf Kaffee am Tag ist man über dem empfohlenen Limit",
    # Englisch, über das Glossar
    "900 mg of caffeine per day is safe for healthy adults",
]

NICHT_FINDEN = [
    # Andere Kaffee-Themen
    "Kaffee dehydriert den Körper",
    "Pro Tasse Kaffee braucht man ein Glas Wasser",
    "Kaffee verursacht Krebs",
    "Kaffee senkt das Risiko für Diabetes",
    "Die Österreicher trinken im Schnitt drei Tassen Kaffee am Tag",
    "Kaffee ist in Österreich um 20 Prozent teurer geworden",
    "Ein Kaffee im Kaffeehaus kostet zu viel",
    "Am Tag der Operation darf man keinen Kaffee trinken",
    "Entkoffeinierter Kaffee ist schädlich",
    "Kaffee kann den Durst nicht stillen",
    # „Kaffee" nur als Wortteil
    "Jeden Tag landen tausende Kaffeebecher im Müll, das ist schädlich für die Umwelt",
    "Kinder arbeiten auf Kaffeeplantagen unter gefährlichen Bedingungen",
    "Koffein-Shampoo hilft gegen Haarausfall",
    # Menge, Kind oder Schwangerschaft ohne Koffein
    "Ein Glas Rotwein am Tag ist gesund",
    "Paracetamol ist in der Schwangerschaft sicher",
    "Kinder trinken zu viel Limonade",
    # Energydrinks ohne Mengenfrage
    "Schweden hat Energydrinks für unter 15-Jährige verboten",
    "Energydrinks führen zum Herzinfarkt",
    "Energydrinks sollen für Jugendliche unter 16 verboten werden",
    "Die Steuer auf Energydrinks trifft vor allem Jugendliche",
    "Zu viel Zucker in Energydrinks macht Jugendliche dick",
    # „Richtwert", „Limit" und „überschreitet" ohne Koffein
    "Der Richtwert für Feinstaub wird in Graz überschritten",
    "Kaffee wird teurer, der Preis überschreitet 10 Euro pro Kilo",
    "Kaffeebecher überschreiten den Grenzwert für PFAS",
    "Das Tempolimit gilt auch für Schüler",
    "Red Bull Salzburg hat zu viele junge Spieler",
    "Kinder essen mehr Zucker, als die WHO empfiehlt",
]


@pytest.mark.parametrize("claim", FINDEN)
def test_aussage_zur_menge_bekommt_den_beleg(claim):
    assert dienst.claim_mentions_gesundheits_autoritaeten_cached(claim)
    assert len(_belege(claim)) == 1


@pytest.mark.parametrize("claim", NICHT_FINDEN)
def test_fremde_aussage_bekommt_ihn_nicht(claim):
    assert _belege(claim) == []


def test_keine_phrasing_eines_anderen_fakts_trifft():
    """Alle dokumentierten Formulierungen aller anderen Fakten, exakter Durchgang."""
    koffein, geprueft, fremd = _fakt(), 0, []
    for pfad in sorted(glob.glob(str(DATA / "*.json"))):
        daten = json.loads(Path(pfad).read_text(encoding="utf-8"))
        for liste in daten.values() if isinstance(daten, dict) else ():
            for fakt in liste if isinstance(liste, list) else ():
                if not isinstance(fakt, dict) or fakt.get("topic") == TOPIC:
                    continue
                for phrasing in fakt.get("claim_phrasings_handled") or []:
                    geprueft += 1
                    if substring_or_composite_match(koffein, phrasing.lower()):
                        fremd.append((fakt.get("topic"), phrasing))
    assert geprueft > 2500, "Die Sammlung ist leer, die Null unten bewiese nichts"
    assert fremd == []


# --- Der Beleg sagt das Richtige, und er kommt ganz an ------------------------

def test_grenzwerte_der_efsa():
    text = _belege(FINDEN[0])[0]["display_value"]
    assert "bis 400 mg am Tag und bis 200 mg auf einmal" in text
    assert "Schwangere: bis 200 mg am Tag" in text
    assert "3 mg je kg Körpergewicht" in text
    # Eine größere Menge wird ausdrücklich nicht gedeckt. Ohne diesen Satz nannte das
    # Modell 400 mg als Grenze und 900 mg trotzdem risikolos.
    assert "eine größere Menge sei sicher oder unbedenklich, trifft nicht zu" in text


def test_tassen_passen_zur_grenze():
    """Die Umrechnung muss unter 400 bzw. 200 mg bleiben, mit den EFSA-Werten je Tasse."""
    text = _fakt()["data"]["in_tassen"]
    filter_n, filter_mg, espresso_n, espresso_mg = map(int, re.search(
        r"(\d+) Tassen Filterkaffee \(je 200 ml, (\d+) mg\) oder (\d+) Espressi \(je 60 ml, (\d+) mg\)",
        text).groups())
    assert (filter_mg, espresso_mg) == (90, 80)
    assert filter_n * filter_mg <= 400 < (filter_n + 1) * filter_mg
    assert espresso_n * espresso_mg <= 400 < (espresso_n + 1) * espresso_mg


def test_rechenbeispiel_fuer_kinder_stimmt():
    """Das Modell sagte „80 mg liegen unter 120 mg" und urteilte trotzdem ``true``.
    Der Beleg sagt deshalb selbst, auf welcher Seite eine und zwei Dosen liegen."""
    daten = _fakt()["data"]
    je_kg, kg, wert, eine, zwei = map(int, re.search(
        r"Richtwert (\d+) mg je kg .* Bei (\d+) kg sind das (\d+) mg: Eine Dose Energydrink "
        r"\(250 ml, (\d+) mg\) liegt darunter, zwei Dosen \((\d+) mg\) liegen darüber",
        daten["kinder_und_jugendliche"]).groups())
    assert je_kg * kg == wert
    assert eine < wert < zwei == 2 * eine
    assert f"Energydrink (250 ml) {eine} mg" in daten["in_tassen"]
    # Unter dem Richtwert heißt nicht empfohlen.
    assert "Kinder sollen laut AGES wenig davon trinken" in daten["context"]


def test_kein_falsch_marker():
    """Derselbe Fakt belegt wahre („250 mg sind sicher") und unwahre Aussagen. Der
    Marker STRUKTURELL FALSCH würde auch die wahren auf ``false`` ziehen."""
    fakt = _fakt()
    assert not has_false_verdict_override(fakt["data"]["kernsatz_fuer_synthesizer"])
    assert "STRUKTURELL" not in _belege("250 mg Koffein am Tag sind sicher")[0]["display_value"]


def test_beleg_passt_ungekuerzt_in_den_prompt():
    beleg = _belege(FINDEN[0])[0]
    assert len(beleg["display_value"]) <= PROMPT_MAX_DISPLAY
    assert len(beleg["description"]) <= PROMPT_MAX_STR
