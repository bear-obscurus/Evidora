"""Energydrinks und Herz: Der Fakt sagt nur, was in den genannten Quellen steht.

Anlass (2.1.2027): Der Fakt schrieb Higgins 2010 Vorhofflimmern, Long-QT,
hypertensive Krisen und plötzlichen Herztod „primär bei jungen Männern mit
Pre-existing Conditions" zu, dazu kam ein Fallbericht „Sangaroon 2022 Cureus". Das
Modell übernahm beides. Dabei wird dieser Fakt wegen des Markers STRUKTURELL FALSCH
im Prompt nie gekürzt: Jedes Feld kommt an.

Gelesen am 2.1.2027:

- Higgins 2010, Volltext, https://pmc.ncbi.nlm.nih.gov/articles/PMC2966367/: kein
  Treffer für „fibrillation", „long QT", „cardiomyopathy", „hypertensive" und
  „sudden". Nebenwirkungen „typically" über 200 mg (Herzrasen, Arrhythmie …). Zwei
  Fälle am Herzen, beide als gesund beschrieben: Herzstillstand mit 28 nach einem Tag
  Motocross, Tod mit 18 beim Basketball nach 2 Dosen. Eine Dose ist für die meisten
  Gesunden sicher, Herzkranke sollen vorher fragen. Der Fakt nennt Higgins nicht
  mehr, das BfR 2026 deckt dasselbe ab.
- „Sangaroon 2022": in PubMed 32 Arbeiten mit diesem Autorennamen, keine zu
  Energydrinks, in PMC keine. Nicht auffindbar.
- BfR, Stellungnahme 037/2026 (7.7.2026, aktualisiert 018/2019),
  https://doi.org/10.17590/20260707-104801-0. S. 1 und 2: bis 200 mg auf einmal nichts
  zu erwarten, darüber Herzklopfen, Kurzatmigkeit, Übelkeit, EKG. S. 24: nach 1 Liter
  in drei von vier Studien längere QTc-Zeit, bei Long-QT-Syndrom schon bei moderatem
  Konsum möglich. S. 6 und 30: Fallberichte, keine Kausalität. Tabelle 2: u. a.
  Vorhofflimmern. EDKAR: keine negativen Auswirkungen auf die Herzwerte, knapp die
  Hälfte mit Beschwerden.

Kein Netz, kein Modell.
"""

import asyncio
import json
import re
from pathlib import Path

import pytest

import services.synthesizer as S
from services.gesundheits_autoritaeten_pack import search_gesundheits_autoritaeten
from services.substanzen_pack import search_substanzen

DATA = Path(__file__).resolve().parents[1] / "data"
HERZ, MENGE = "energy_drinks_herz_mythos", "koffein_sichere_menge_konsens"


def _fakt() -> dict:
    fakten = json.loads((DATA / "substanzen_pack.json").read_text(encoding="utf-8"))["facts"]
    treffer = [f for f in fakten if f["topic"] == HERZ]
    assert len(treffer) == 1
    return treffer[0]


def _topics(claim: str) -> set[str]:
    return {r["topic"] for suche in (search_substanzen, search_gesundheits_autoritaeten)
            for r in asyncio.run(suche({"original_claim": claim}))["results"]}


def _prompt(claim: str, monkeypatch) -> str:
    """Die Nachricht, die das Modell bekäme, gebaut vom echten Synthesizer."""
    class Fertig(BaseException):
        pass

    gesehen = []

    async def fang(messages, **_):
        gesehen.append(messages[-1]["content"])
        raise Fertig

    monkeypatch.setattr(S, "rerank_results", lambda _claim, q: q)
    monkeypatch.setattr(S, "chat_completion", fang)
    analyse = {"claim": claim, "original_claim": claim, "entities": []}
    quellen = [asyncio.run(suche(analyse)) for suche in (search_substanzen, search_gesundheits_autoritaeten)]
    with pytest.raises(Fertig):
        asyncio.run(S.synthesize_results(claim, analyse, [q for q in quellen if q["results"]]))
    return gesehen[0]


# --- Was nicht belegt ist, steht nirgends mehr -----------------------------------

@pytest.mark.parametrize("wort", ["Sangaroon", "hypertroph", "Hypertensive", "jungen Männern", "Pre-existing"])
def test_unbelegtes_ist_weg(wort):
    assert wort.lower() not in json.dumps(_fakt(), ensure_ascii=False).lower()


def test_keine_einzelnen_fallberichte():
    """Im Modelltest (2.1.2027) wanderten Angaben zwischen den Quellen: Mit Higgins im
    Label stand Vorhofflimmern wieder bei Higgins (3 von 3), und aus einem überlebten
    Kammerflimmern (Molitor 2024) wurde ein tödliches (3 von 3)."""
    text = json.dumps(_fakt(), ensure_ascii=False)
    for name in ("Higgins", "Molitor"):
        assert name not in text, name


def test_fallberichte_gelten_nicht_als_beweis():
    """Wo ein Feld Fallberichte nennt, sagt es im selben Feld, dass sie nichts beweisen."""
    fakt = _fakt()
    felder = [f for f in fakt["data"].values() if "Fallbericht" in f]
    assert len(felder) == 2
    for text in felder:
        assert re.search(r"beweisen aber nicht|keine Ursache", text), text[:80]
    assert "Vorhofflimmern" in fakt["data"]["bfr_2026_stellungnahme"]


# --- Die neue Quelle -------------------------------------------------------------

def test_bfr_2026_traegt_die_herzangaben():
    fakt = _fakt()
    assert "BfR Stellungnahme 037/2026" in fakt["source_label"]
    assert fakt["secondary_url"].startswith("https://www.bfr.bund.de/stellungnahme/energydrinks-bfr-aktualisiert")
    assert "BfR 2026" in fakt["headline"] and "BfR 2019" not in json.dumps(fakt, ensure_ascii=False)
    kernsatz = fakt["data"]["kernsatz_fuer_synthesizer"]
    assert "ABER laut BfR 2026: Nach rund 1 Liter auf einmal" in kernsatz
    assert "in drei von vier Studien veränderte sich das EKG" in kernsatz
    assert "Bei angeborenem Long-QT-Syndrom kann schon eine moderate Menge riskant sein" in kernsatz


def test_bfr_und_aap_stehen_nicht_als_einig_da():
    """AAP: gar keine Energydrinks. BfR: bis 3 mg/kg keine Hinweise auf Schäden."""
    text = _fakt()["data"]["pediatric_kontext"]
    assert "ähnliche Position" not in text
    assert "BfR 2026: Bis 3 mg Koffein je kg gibt es bei Kindern keine Hinweise" in text


# --- Was beim Modell ankommt --------------------------------------------------------

def test_herzfakt_kommt_ungekuerzt_an(monkeypatch):
    prompt = _prompt("Energydrinks sind für das Herz völlig harmlos", monkeypatch)
    daten = _fakt()["data"]
    for feld in ("kernsatz_fuer_synthesizer", "bfr_2026_stellungnahme"):
        assert daten[feld] in prompt, feld
    assert "Sangaroon" not in prompt


@pytest.mark.parametrize("claim, stelle", [
    ("Energydrinks sind für das Herz völlig harmlos",
     "bei einem 40-kg-Kind also 120 mg: EINE Energy-Drink-Dose 250 ml (80 mg) liegt darunter,"
     " zwei Dosen oder eine 500-ml-Dose (160 mg) übersteigen das"),
    ("Ein halber Liter Energydrink überschreitet den Koffein-Richtwert für ein Kind mit 40 kg",
     "Bei 40 kg sind das 120 mg: Eine Dose Energydrink (250 ml, 80 mg) liegt darunter,"
     " zwei Dosen (160 mg) liegen darüber"),
])
def test_umrechnung_fuer_40_kg_kommt_ungekuerzt_an(claim, stelle, monkeypatch):
    assert stelle in _prompt(claim, monkeypatch)


# --- Suchwörter ------------------------------------------------------------------------

@pytest.mark.parametrize("claim, topic", [
    ("Energydrinks sind für das Herz völlig harmlos", HERZ),
    ("Kann mein Sohn von Energydrinks Herzrasen bekommen?", HERZ),
    ("Von Energydrinks bekommt man Vorhofflimmern", HERZ),
    ("Energydrinks sind tödlich", HERZ),
    ("Kann man von Energydrinks sterben?", HERZ),
    ("Drei Dosen Red Bull sind tödlich", HERZ),
    ("Energydrinks verändern das EKG", HERZ),
    ("Energydrinks vor dem Fußballtraining sind für Jugendliche riskant", HERZ),
    ("Ein halber Liter Energydrink ist für einen Zehnjährigen zu viel", MENGE),
    ("Sind zwei Energydrinks für meine Tochter zu viel?", MENGE),
    ("Schon eine kleine Dose Energydrink mit 250 ml überschreitet den Koffein-Richtwert für ein Kind mit 40 kg", MENGE),
])
def test_elternsatz_findet_den_fakt(claim, topic):
    assert topic in _topics(claim)


@pytest.mark.parametrize("claim", [
    "Vorhofflimmern erhöht das Schlaganfallrisiko",
    "Plötzlicher Herztod ist bei Sportlern häufig",
    "Kammerflimmern wird mit einem Defibrillator behandelt",
    "Red-Bull-Gründer Dietrich Mateschitz ist 2022 gestorben",
    "Max Verstappen fährt für Red Bull riskant",
    "Energydrinks machen dick",
    "Der Richtwert für CO2 im Klassenzimmer liegt bei 1000 ppm",
    "Energy-Drinks dürfen in Polen nicht an Minderjährige verkauft werden",
])
def test_fremde_aussage_bekommt_keinen_koffein_fakt(claim):
    assert not _topics(claim) & {HERZ, MENGE}
