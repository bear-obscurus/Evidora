"""EU-Lieferkettengesetz (CSDDD): Schwellen, Beginn und Österreichs Stimme.

Bis 2.1.2027 stand im DACH Factbook: mehr als 1.000 Beschäftigte, Anwendung ab
26.7.2027, „ÖVP/SPÖ haben gegen die Richtlinie gestimmt“. Nichts davon stimmt.

Quellen, gelesen am 2.1.2027:

  Richtlinie (EU) 2026/470 (Omnibus I), ABl. L vom 26.2.2026, Art. 4 und 6:
    EU-Unternehmen       mehr als 5.000 Beschäftigte UND mehr als 1,5 Mrd. Euro
                         Nettoumsatz weltweit (neuer Art. 2 Abs. 1 lit. a)
    Drittstaaten         mehr als 1,5 Mrd. Euro Nettoumsatz in der EU, keine
                         Beschäftigtenzahl (Art. 2 Abs. 2 lit. a)
    Franchise, Lizenzen  eigene Grenzen (Art. 2 Abs. 1 lit. c, Abs. 2 lit. c)
    Umsetzung            bis 26.7.2028, Anwendung ab 26.7.2029 (Art. 37 Abs. 1)
    in Kraft             20. Tag nach der Veröffentlichung = 18.3.2026
  Richtlinie (EU) 2024/1760, Fassung vom 5.7.2024, Art. 2 und 37: mehr als
    1.000 Beschäftigte und 450 Mio. Euro, gestaffelt ab 26.7.2027
  Rat, 24.5.2024: Dokument 10263/24, 17 Ja, 0 Nein, 10 Enthaltungen, darunter
    Österreich
  Rat, 24.2.2026: Protokoll 6803/26, Tschechien dagegen, Österreich, Belgien und
    Bulgarien enthalten

Zum Stimmverhalten der Parteien im Europaparlament steht nichts im Fakt: Die
namentlichen Listen waren am 2.1.2027 nicht abrufbar.

Geprüft werden die Daten und die fertigen Prompt-Felder. Ob das Modell sie
richtig verwendet, prüft diese Datei nicht. Keine Netzabfrage, kein Modell.
"""

import asyncio
import json
from pathlib import Path

import pytest

from services import dach_factbook as D
from services import synthesizer as S

DATEN = Path(__file__).resolve().parents[1] / "data"
FAKT = next(f for f in json.loads(
    (DATEN / "dach_factbook.json").read_text(encoding="utf-8"))["facts"]
    if f["id"] == "eu_schluessel_beschluesse_2024_2026")
CSDDD = next(b for b in FAKT["data"]["beschluesse"]
             if b["id"] == "eu_csrd_lieferketten_2024")


def _im_prompt(claim):
    """display_value und description des CSDDD-Treffers, so wie sie ankommen."""
    analyse = {"claim": claim, "original_claim": claim, "entities": []}
    treffer = asyncio.run(D.search_dach_factbook(analyse))["results"]
    terme = S._prompt_claim_terms(analyse, claim)
    for rang, r in enumerate(S.nach_claim_abdeckung(treffer, terme)[:3]):
        if "CSDDD" in r["indicator_name"]:
            return {k: S._claim_centered_truncate(
                        r[k], terme, S.prompt_budget(k, rang))
                    for k in ("display_value", "description")} | {"url": r["url"]}
    return None


NAHELIEGEND = [
    "Das EU-Lieferkettengesetz gilt ab 2027 für Unternehmen ab 1.000 Mitarbeitern",
    "Das Lieferkettengesetz gilt für alle Firmen in der EU",
    "Das Lieferkettengesetz belastet den Mittelstand",
    "muss meine firma mit 50 leuten das lieferkettengesetz einhalten",
    "Ab wann gilt das Lieferkettengesetz in Österreich?",
    "Die EU hat das Lieferkettengesetz abgeschafft",
    "Omnibus I hat das Lieferkettengesetz entschärft",
    "Österreich hat gegen das Lieferkettengesetz gestimmt",
    "Die SPÖ hat gegen das EU-Lieferkettengesetz gestimmt",
    "Die EU-Lieferkettenrichtlinie gilt auch für Firmen aus den USA",
    "Die Sorgfaltspflichtenrichtlinie wurde verschoben",
    "Die EU-Sorgfaltspflichten-Richtlinie wurde gelockert",
    "Deutschland hat sich beim Lieferkettengesetz der EU enthalten",
]


@pytest.mark.parametrize("claim", NAHELIEGEND)
def test_heutige_rechtslage_steht_im_prompt(claim):
    felder = _im_prompt(claim)
    assert felder, "Fakt nicht gefunden"
    for soll in ("mehr als 5.000 Beschäftigte und zugleich mehr als 1,5 Milliarden Euro",
                 "außerhalb der EU zählt allein der Umsatz in der EU",
                 "2029-07-26", "bis 2028-07-26", "2026/470",
                 "nicht abgeschafft",
                 "Österreich hat sich im Rat enthalten", "24. Mai 2024",
                 "24. Februar 2026", "6803/26"):
        assert soll in felder["display_value"], soll
    assert "[…]" not in felder["display_value"]
    assert "erst ab 26. Juli 2029" in felder["description"]


def test_beleg_fuehrt_zur_geltenden_fassung():
    assert _im_prompt(NAHELIEGEND[0])["url"].endswith("CELEX:02024L1760-20260318")


def test_andere_beschluesse_behalten_ihren_link():
    r = asyncio.run(D.search_dach_factbook({"claim": "EU Methan-Verordnung"}))["results"]
    assert r[0]["url"] == FAKT["source_url"]


# Gleiches Wort, anderes Gesetz: LkSG (Deutschland), Volksbegehren 2023.
@pytest.mark.parametrize("claim", [
    "Deutschland hat sein Lieferkettengesetz abgeschafft",
    "Das deutsche Lieferkettengesetz gilt ab 1.000 Beschäftigten",
    "Das LkSG ist ein Lieferkettengesetz mit Bußgeldern",
    "Das Volksbegehren zum Lieferkettengesetz hatte 120.397 Unterschriften",
    "Chinas Lieferketten sind für Europa unverzichtbar",
    "Die Inflation kam von gestörten Lieferketten",
    "Die EU-Verordnung schreibt Sorgfaltspflichten für Batterien vor",
])
def test_fremde_lieferketten_ziehen_den_fakt_nicht(claim):
    assert _im_prompt(claim) is None


@pytest.mark.parametrize("alt", [
    "2027-07-26 (große Unternehmen)",
    "Unternehmen mit >1.000 Mitarbeitern müssen",
    "für Unternehmen > 1.000 MA",
    "ÖVP/SPÖ haben gegen die Richtlinie",
    "oft gegen Richtlinien gestimmt (CSDDD",
])
def test_alte_angabe_ist_weg(alt):
    for datei in DATEN.glob("*.json"):
        assert alt not in datei.read_text(encoding="utf-8"), datei.name


def test_keine_partei_ohne_beleg():
    text = json.dumps(CSDDD, ensure_ascii=False)
    for partei in ("ÖVP", "SPÖ", "FPÖ", "NEOS", "Grüne"):
        assert partei not in text


def test_ueberholte_schwelle_nur_neben_der_geltenden():
    """Allein in einer Notiz würde die Kürzung genau sie ausschneiden
    (test_korrekturnotiz_ohne_alte_zahlen)."""
    assert "die Fassung von 2024 sah noch mehr als 1.000" in CSDDD["kerninhalt"]
    for notiz in FAKT["context_notes"]:
        if "CSDDD" in notiz:
            assert "1.000" not in notiz and "450" not in notiz


@pytest.mark.parametrize("phrasing", FAKT["claim_phrasings_handled"])
def test_jedes_dokumentierte_phrasing_trifft(phrasing):
    assert "eu_schluessel_beschluesse" in D._claim_matches_any_topic(phrasing)
