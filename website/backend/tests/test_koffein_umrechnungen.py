"""Koffein: Umrechnungen und Studienangaben in drei älteren Fakten.

Anlass (2.1.2027): „400 mg … entspricht 8-10 Espressi" (das wären 640 bis 800 mg),
„400 mg … entspricht 2-3 Energy-Drinks" (es sind 5) und „schon EINE Dose übersteigt"
120 mg (sie enthält 80). Die Tests rechnen nach, statt Sätze zu vergleichen.

Gelesen am 2.1.2027:

- EFSA 2015, Scientific Opinion on the safety of caffeine, Volltext,
  https://doi.org/10.2903/j.efsa.2015.4102. Zusammenfassung: 400 mg am Tag, 200 mg
  auf einmal, 3 mg/kg für Kinder und Jugendliche. S. 13: Koffein ist kein
  essenzieller Nährstoff, „thus ULs cannot be derived". S. 44: Killer 2014 mit drei Tagen.
- EFSA, Themenseite Koffein: Gehalt je Getränk.
- Killer 2014, https://doi.org/10.1371/journal.pone.0084154: drei Tage je Phase plus
  Kontrolltag, im Mittel 308 mg (204,4 bis 453,0), Universität Birmingham, Gewöhnung
  kann nach 4 Tagen ohne Koffein verschwinden, harntreibend ab 500 mg.
- BfR, Stellungnahme 018/2019: nach 1 Liter Energy-Drink Herzklopfen und EKG-Änderungen.
- Higgins 2010, https://doi.org/10.4065/mcp.2010.0381: Nebenwirkungen über 200 mg.
- Poole 2017, https://doi.org/10.1136/bmj.j5024: größter Nutzen bei 3 bis 4 Tassen.
- Jagim 2019, https://doi.org/10.3390/nu11020254: Pre-Workout-Pulver 254 mg im Mittel.

Kein Netz, kein Modell.
"""

import asyncio
import json
import re
from pathlib import Path

import pytest

from services import alltags_mythen_pack, ernaehrungs_pack, substanzen_pack
from services.synthesizer import PROMPT_MAX_DISPLAY

DATA = Path(__file__).resolve().parents[1] / "data"

AM_TAG, AUF_EINMAL, KIND_JE_KG = 400, 200, 3
FILTER, ESPRESSO, ENERGY, TEE, COLA = 90, 80, 80, 50, 40

KAFFEE = ("alltags_mythen_pack", "glas_kaffee_dehydrierung_mythos")
ENERGYDRINK = ("substanzen_pack", "energy_drinks_herz_mythos")
DEHYDRATION = ("ernaehrungs_pack", "kaffee_dehydration_mythos")


def _fakt(pack_topic) -> dict:
    pack, topic = pack_topic
    fakten = json.loads((DATA / f"{pack}.json").read_text(encoding="utf-8"))["facts"]
    treffer = [f for f in fakten if f["topic"] == topic]
    assert len(treffer) == 1, f"{topic}: {len(treffer)} Fakten"
    return treffer[0]


def _zahlen(muster: str, text: str) -> list[int]:
    treffer = re.search(muster, text)
    assert treffer, f"nicht gefunden: {muster}"
    return [int(z) for z in treffer.groups()]


def _hoechstens(anzahl: int, mg: int, grenze: int) -> bool:
    """``anzahl`` Portionen bleiben unter der Grenze, eine mehr nicht."""
    return anzahl * mg <= grenze < (anzahl + 1) * mg


# --- Umrechnungen -------------------------------------------------------------

def test_400_mg_in_tassen_und_espressi():
    text = _fakt(KAFFEE)["data"]["moderate_dosis_definition"]
    filter_n, filter_mg, espresso_n, espresso_mg = _zahlen(
        r"(\d+) Tassen Filterkaffee je 200 ml mit (\d+) mg oder (\d+) Espressi je 60 ml mit (\d+) mg", text)
    assert (filter_mg, espresso_mg) == (FILTER, ESPRESSO)
    assert _hoechstens(filter_n, filter_mg, AM_TAG)
    assert _hoechstens(espresso_n, espresso_mg, AM_TAG)


def test_400_und_200_mg_in_energydrinks():
    text = _fakt(ENERGYDRINK)["data"]["kernsatz_fuer_synthesizer"]
    tag, dosen_tag, mg, einmal, dosen_einmal = _zahlen(
        r"bis (\d+) mg Koffein/Tag aus allen Quellen \((\d+) Energy-Drinks 250 ml mit je (\d+) mg\)"
        r" bzw\. bis (\d+) mg auf einmal \((\d+) Dosen\)", text)
    assert (tag, einmal, mg) == (AM_TAG, AUF_EINMAL, ENERGY)
    assert _hoechstens(dosen_tag, mg, tag)
    assert _hoechstens(dosen_einmal, mg, einmal)


def test_kind_mit_40_kg():
    """Die erste kleine Dose liegt unter der Grenze, erst die zweite darüber."""
    text = _fakt(ENERGYDRINK)["data"]["kernsatz_fuer_synthesizer"]
    kg, grenze, eine, zwei = _zahlen(
        r"bei einem (\d+)-kg-Kind also (\d+) mg: EINE Energy-Drink-Dose 250 ml \((\d+) mg\) liegt darunter,"
        r" zwei Dosen oder eine 500-ml-Dose \((\d+) mg\) übersteigen das", text)
    assert grenze == kg * KIND_JE_KG
    assert (eine, zwei) == (ENERGY, 2 * ENERGY)
    assert eine <= grenze < zwei


def test_mehr_als_500_mg_in_getraenken():
    text = _fakt(DEHYDRATION)["data"]["ausnahme_hochdosis"]
    grenze, tassen, dosen = _zahlen(
        r">(\d+) mg/Tag, ab ca\. (\d+) Tassen Filterkaffee oder (\d+) Energydrinks je 250 ml", text)
    assert _hoechstens(tassen - 1, FILTER, grenze)
    assert _hoechstens(dosen - 1, ENERGY, grenze)

    akut, tassen = _zahlen(r"ab (\d+) mg akut \(rund (\d+) Tassen Filterkaffee",
                           _fakt(KAFFEE)["data"]["wann_diuretika_relevant"])
    assert _hoechstens(tassen - 1, FILTER, akut)


def test_gesunde_tassenzahl_bleibt_unter_der_tagesgrenze():
    von, bis = _zahlen(r"Bei Kaffee-Liebhabern: (\d)-(\d) Tassen pro Tag", " ".join(_fakt(KAFFEE)["context_notes"]))
    assert (von, bis) == (3, 4)
    assert bis * FILTER <= AM_TAG


# --- Gehalt je Getränk ---------------------------------------------------------

def test_gehalt_je_getraenk():
    text = _fakt(KAFFEE)["data"]["vergleich_andere_getraenke"]
    assert _zahlen(r"Schwarztee \((\d+) mg Koffein je Tasse 220 ml\)", text) == [TEE]
    assert _zahlen(r"Cola \((\d+) mg Koffein je Dose 355 ml\)", text) == [COLA]
    assert _zahlen(r"Energy-Drinks \((\d+) mg Koffein je Dose 250 ml, (\d+) mg je Dose 500 ml\)", text) == [
        ENERGY, 2 * ENERGY]

    notiz = " ".join(_fakt(ENERGYDRINK)["context_notes"])
    assert _zahlen(r"Espresso \((\d+) ml\) ca\. (\d+) mg Koffein, 1 Filterkaffee \((\d+) ml\) ca\. (\d+) mg", notiz) == [
        60, ESPRESSO, 200, FILTER]


def test_einzeldosis_bei_staerkeren_produkten():
    text = _fakt(ENERGYDRINK)["data"]["monstertruck_red_bull_kontext"]
    assert "200 mg Koffein als positive Eigenschaft präsentiert, ist das genau die EFSA-Einzeldosis-Grenze" in text
    assert "im Mittel rund 250 mg pro Portion (Jagim 2019" in text


# --- Was die Quellen sagen und was nicht -----------------------------------------

def test_kein_ul_fuer_koffein():
    """Die EFSA leitet für Koffein ausdrücklich keinen UL ab."""
    text = _fakt(ENERGYDRINK)["data"]["efsa_2015_opinion"]
    stellen = [m.start() for m in re.finditer(r"Tolerable Upper Intake Level|\bUL\b", text)]
    assert stellen and all(text[:i].endswith("kein ") for i in stellen)
    assert "tolerable obere Aufnahme" not in json.dumps(_fakt(ENERGYDRINK), ensure_ascii=False)


def test_schwelle_fuer_das_herz():
    """„>500 mg/Tag" und „>5 Dosen/Tag" stehen in keiner der genannten Quellen."""
    fakt = _fakt(ENERGYDRINK)
    text = json.dumps(fakt, ensure_ascii=False)
    assert ">500 mg" not in text and ">5 Dosen" not in text
    liter, mg = _zahlen(r"ab (\d) Liter auf einmal, (\d+) mg Koffein", fakt["headline"])
    assert mg == liter * 4 * ENERGY
    assert "BfR 2019" in fakt["headline"]
    assert "(a) mehr als 200 mg Koffein," in fakt["data"]["higgins_2010_review"]


@pytest.mark.parametrize("pack_topic, feld, muster", [
    (KAFFEE, "kernsatz_fuer_synthesizer",
     r"(?P<tage>\d) Tage 4 Tassen Kaffee/Tag \(im Mittel (?P<mg>\d+) mg Koffein\) vs\. (?P=tage) Tage Wasser"),
    (KAFFEE, "killer_2014_studie",
     r"(?P<tage>\d) Tage Kaffee-Phase .*?im Mittel (?P<mg>\d+) mg, Spanne 204 bis 453 mg\) vs\. (?P=tage) Tage Wasser"),
    (DEHYDRATION, "killer_2014",
     r"4 Tassen Kaffee \(im Mittel (?P<mg>\d+) mg Koffein\) vs 4 Tassen Wasser pro Tag über (?P<tage>\d) Tage"),
])
def test_killer_2014_ueberall_gleich(pack_topic, feld, muster):
    treffer = re.search(muster, _fakt(pack_topic)["data"][feld])
    assert treffer, f"{pack_topic[1]}.{feld}"
    assert (int(treffer["tage"]), int(treffer["mg"])) == (3, 308)


def test_killer_2014_ort_und_messgroesse():
    text = _fakt(DEHYDRATION)["data"]["killer_2014"]
    assert "University of Birmingham" in text and "Loughborough" not in text
    assert "Gesamtkörperwasser" in text and "Plasma-Volumen" not in text


def test_gewoehnung_geht_nach_vier_tagen_verloren():
    """Killer nennt 4 Tage für den Verlust der Gewöhnung, nicht für ihren Aufbau."""
    text = _fakt(DEHYDRATION)["data"]["diuretisch_aber_kompensiert"]
    assert "nach 4 Tagen ohne Koffein wieder verschwinden" in text
    assert "binnen 4-5 Tagen" not in text


# --- Der Beleg kommt an ------------------------------------------------------------

def test_grenze_und_rat_fuer_kinder_passen_in_den_prompt():
    """Der Prompt schneidet den Fakt ab. Die berichtigten Zahlen dürfen den Satz zu
    Kindern nicht hinausschieben."""
    antwort = asyncio.run(substanzen_pack.search_substanzen({"original_claim": "Energy-Drinks sind völlig harmlos"}))
    text = [r for r in antwort["results"] if r["topic"] == ENERGYDRINK[1]][0]["display_value"][:PROMPT_MAX_DISPLAY]
    assert "(5 Energy-Drinks 250 ml mit je 80 mg) bzw. bis 200 mg auf einmal (2 Dosen)" in text
    assert "American Academy of Pediatrics empfiehlt KEINE Energy-Drinks für Kinder/Jugendliche." in text


@pytest.mark.parametrize("dienst, suche, pack_topic", [
    (alltags_mythen_pack, "search_alltags_mythen", KAFFEE),
    (substanzen_pack, "search_substanzen", ENERGYDRINK),
    (ernaehrungs_pack, "search_ernaehrung", DEHYDRATION),
])
def test_jede_phrasing_findet_ihren_fakt(dienst, suche, pack_topic):
    for phrasing in _fakt(pack_topic)["claim_phrasings_handled"]:
        antwort = asyncio.run(getattr(dienst, suche)({"original_claim": phrasing}))
        assert pack_topic[1] in [r["topic"] for r in antwort["results"]], phrasing
