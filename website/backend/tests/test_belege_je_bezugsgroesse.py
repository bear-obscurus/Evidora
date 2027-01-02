"""Drei Fragen bekommen einen eigenen Beleg mit genau einer Bezugsgröße.

Anlass: In der Messung zur Zahlen-Treue (22.12.2026, Zweiturteil 27.12.) gab das
Modell Zahlen richtig wieder, bezog sie aber auf das Falsche:

  Asyl           gestellte Anträge als „abgelehnt“. Eine Zahl der Ablehnungen
                 stand in keinem Beleg.
  Atomwaffen     Gesamtbestand (5.420 / 5.042) als „einsatzbereit“. Die richtigen
                 Zahlen standen im Fakt, die Kürzung nahm sie immer weg.
  Eurobarometer  49 % (Österreich) als EU-Wert. Beide standen in einer Zeile:
                 „Europäische Union 49 % (51 %)“.

Quellen, gelesen am 27.12.2026:

  BAMF           Aktuelle Zahlen, Ausgaben Dezember 2024 (Jahr 2015), Dezember 2025
                 (2016 bis 2025) und September 2026, Tabelle „Entscheidungen und
                 Entscheidungsquoten“, Spalte „Ablehnungen (unbegründet abgel. /
                 offens. unbegr. abgel.)“
  SIPRI          Yearbook 2026, Tabelle 8A.1; FAS nennt dieselben Zahlen
  Eurobarometer  Welle 106: Kommissionsvertretungen Wien (17. und 22.12.2026) und
                 Berlin (21.12.2026)

Geprüft wird der fertige Prompt aus dem echten ``synthesize_results``. Ob das
Modell die Zahlen dann richtig verwendet, prüft diese Datei nicht.
Keine Netzabfrage, kein Modell.
"""

import asyncio
import json
import re
from pathlib import Path

import pytest

from services import dach_factbook, demokratie_pack, eurobarometer, sicherheitspolitik_pack
from services import synthesizer as S
from services.reranker import _AUTHORITATIVE_INDICATORS

DATEN = Path(__file__).resolve().parents[1] / "data"
DIENSTE = (dach_factbook.search_dach_factbook, eurobarometer.search_eurobarometer,
           sicherheitspolitik_pack.search_sicherheitspolitik, demokratie_pack.search_demokratie)

# Jahr: (Entscheidungen insgesamt, Ablehnungen, Anteil laut BAMF)
BAMF = {
    2015: (282_726, 91_514, 32.4), 2016: (695_733, 173_846, 25.0),
    2017: (603_428, 232_307, 38.5), 2018: (216_873, 75_395, 34.8),
    2019: (183_954, 54_034, 29.4), 2020: (145_071, 46_586, 32.1),
    2021: (149_954, 35_071, 23.4), 2022: (228_673, 49_330, 21.6),
    2023: (261_601, 61_778, 23.6), 2024: (301_350, 91_940, 30.5),
    2025: (310_930, 145_561, 46.8)}
GESTELLT = ("168.543", "250.945", "351.915")


def _fakt(datei, kennung):
    fakten = json.loads((DATEN / datei).read_text(encoding="utf-8"))["facts"]
    return next((f for f in fakten if f["id"] == kennung), None)


def _zahl(n):
    return f"{n:,}".replace(",", ".")


def _belege(claim, monkeypatch):
    """Die Belege, wie sie im Prompt stehen: gekürzt, geordnet, je Quelle höchstens drei."""
    analyse = {"claim": claim, "original_claim": claim, "entities": []}
    quellen = [asyncio.run(suche(analyse)) for suche in DIENSTE]
    halt = {}

    class Fertig(BaseException):
        pass

    async def fang(messages, **_):
        halt["text"] = messages[-1]["content"]
        raise Fertig

    monkeypatch.setattr(S, "rerank_results", lambda _claim, q: q)
    monkeypatch.setattr(S, "chat_completion", fang)
    with pytest.raises(Fertig):
        asyncio.run(S.synthesize_results(claim, analyse, [q for q in quellen if q["results"]]))
    return [json.loads(z) for z in halt["text"].splitlines() if z.startswith('{"')]


def _text(beleg):
    return " ".join(str(beleg.get(k) or "") for k in ("indicator_name", "display_value", "description"))


# --- Asyl ----------------------------------------------------------------------

@pytest.mark.parametrize("claim,soll", [
    ("In Deutschland wurden über eine Million Asylanträge abgelehnt",
     ["1.057.362 von 2015 bis 2025", "430.266 von 2020 bis 2025"]),
    ("Wie viele Asylanträge wurden 2023 in Deutschland abgelehnt?",
     ["61.778 (2023)", "23,6 % von 261.601 (2023)"]),
    ("Das BAMF lehnt fast jeden zweiten Asylantrag ab",
     ["46,8 % von 310.930 (2025)", "145.561 (2025)"]),
])
def test_asyl_ablehnungen_stehen_vorn_und_ohne_gestellte_antraege(claim, soll, monkeypatch):
    erster = _belege(claim, monkeypatch)[0]
    assert "abgelehnte Asylanträge" in erster["indicator_name"]
    for teil in soll:
        assert teil in erster["display_value"], teil
    for zahl in GESTELLT:
        assert zahl not in _text(erster), f"{zahl} ist eine Zahl gestellter Anträge"


def test_asyl_gestellte_antraege_heissen_auch_so(monkeypatch):
    belege = _belege("Asylanträge Deutschland 2025", monkeypatch)
    beleg = next(b for b in belege if "168.543" in b["display_value"])
    assert "gestellte Asylanträge" in beleg["display_value"]
    assert not any("abgelehnte Asylanträge" in _text(b) for b in belege)


def test_asyl_zahlen_stimmen_mit_der_tabelle_ueberein():
    d = _fakt("dach_factbook.json", "bamf_asylentscheidungen_de_2015_2026")["data"]
    ist = {e["jahr"]: (e["entscheidungen"], e["abgelehnt"], e["abgelehnt_pct"])
           for e in d["entscheidungen_je_jahr"]}
    assert ist == BAMF
    for jahr, (alle, ab, pct) in BAMF.items():
        assert round(100 * ab / alle, 1) == pct, jahr
    assert d["abgelehnt_summe_2015_2025"] == sum(v[1] for v in BAMF.values())
    assert d["abgelehnt_summe_2020_2025"] == sum(v[1] for j, v in BAMF.items() if j >= 2020)
    assert round(100 * d["abgelehnt_jan_sep_2026"] / d["entscheidungen_jan_sep_2026"], 1) \
        == d["abgelehnt_jan_sep_2026_pct"]
    assert round(BAMF[2025][2] + d["gesamtschutzquote_2025_pct"]
                 + d["formelle_entscheidungen_2025_pct"], 1) == 100.0


@pytest.mark.parametrize("claim", [
    "In Österreich wurden 2025 mehr Asylanträge abgelehnt als bewilligt",
    "Die AfD lehnt den EU-Asylpakt ab",
    "Der Bundestag hat den Antrag der Union abgelehnt",
    "168.543 Asylanträge Deutschland",
])
def test_asyl_beleg_bleibt_bei_anderen_fragen_weg(claim):
    assert "bamf_asylentscheidungen_de" not in dach_factbook._claim_matches_any_topic(claim)


def test_asyl_beleg_gilt_als_kuratiert():
    r = asyncio.run(dach_factbook.search_dach_factbook(
        {"claim": "Asylanträge in Deutschland abgelehnt"}))["results"]
    assert r[0]["indicator"] in _AUTHORITATIVE_INDICATORS


# --- Atomwaffen ----------------------------------------------------------------

@pytest.mark.parametrize("claim", [
    "Die USA haben mehr einsatzbereite Atomwaffen als Russland",
    "Russland hat mehr stationierte Atomsprengköpfe als die USA",
])
def test_atomwaffen_einsatzbereit_steht_vorn_und_ohne_gesamtbestand(claim, monkeypatch):
    erster = _belege(claim, monkeypatch)[0]
    assert "Russland 1.796, USA 1.770, weltweit 4.012" in erster["display_value"]
    for gesamt in ("5.420", "5.042", "12.187"):
        assert gesamt not in _text(erster), f"{gesamt} ist ein Gesamtbestand"


def test_atomwaffen_gesamtbestand_sagt_was_er_zaehlt(monkeypatch):
    for beleg in _belege("Die USA haben mehr einsatzbereite Atomwaffen als Russland", monkeypatch):
        if "5.420" in beleg["display_value"]:
            assert "Gesamtbestand samt ausgemusterter Sprengköpfe" in beleg["display_value"]
            break
    else:
        pytest.fail("Der Beleg zum Gesamtbestand fehlt")


def test_atomwaffen_zahlen_in_beiden_fakten_gleich():
    """Eine Zahl in zwei Kopien driftet sonst unbemerkt."""
    neu = _fakt("sicherheitspolitik_pack.json", "atomwaffen_einsatzbereit_2026")
    alt = _fakt("sicherheitspolitik_pack.json", "atomwaffen_faktoide_2026")
    tabelle = alt["data"]["sipri_2026_bestand"]
    for zahl in ("1.796", "1.770", "4.012"):
        assert zahl in neu["headline"] and f"{zahl} stationiert" in tabelle
    for zahl in ("4.400", "3.700"):
        assert zahl in neu["context_notes"][0] and f"{zahl} militärischer Bestand" in tabelle
    assert neu["source_url"] == alt["source_url"] == "https://www.sipri.org/yearbook/2026/08"
    assert "2024" not in alt["scope"] + alt["source_label"].split("+")[0]


@pytest.mark.parametrize("claim", [
    "In Deutschland sind Atomwaffen stationiert",
    "Die Bundeswehr ist nicht einsatzbereit",
    "9 Staaten haben Atomwaffen",
])
def test_atomwaffen_beleg_bleibt_bei_anderen_fragen_weg(claim):
    treffer = sicherheitspolitik_pack._claim_matches_facts(claim.lower(), full_claim=claim)
    assert "atomwaffen_einsatzbereit_2026" not in [f["id"] for f in treffer]


# --- Eurobarometer -------------------------------------------------------------

def test_eu_vertrauen_eu_weit(monkeypatch):
    belege = _belege("Laut Eurobarometer vertrauen heute 51 Prozent der EU", monkeypatch)
    erster = belege[0]
    assert "EU-27 vertrauen der Europäischen Union" in erster["display_value"]
    assert "49 %" in erster["display_value"] and "Eurobarometer 106" in erster["display_value"]
    assert "Frühjahr 2026 (51 %)" in erster["display_value"]
    assert "Österreich" not in _text(erster)


def test_eu_vertrauen_in_oesterreich(monkeypatch):
    erster = _belege("Die Mehrheit der Österreicher vertraut der EU", monkeypatch)[0]
    assert "55 % der Befragten in Österreich" in erster["display_value"]
    assert "EU-27" not in _text(erster) and "51 % im" not in _text(erster)
    treffer = asyncio.run(eurobarometer.search_eurobarometer(
        {"claim": "Die Mehrheit der Österreicher vertraut der EU"}))["results"]
    assert {r["topic"]: r["country"] for r in treffer} == {
        "eb_eu_vertrauen": "EU", "eb_eu_vertrauen_at": "AT"}


@pytest.mark.parametrize("datei,kennung,feld,parlament", [
    ("demokratie_pack.json", "at_demokratie_zufriedenheit_2026",
     "vertrauen_institutionen_oesterreich", "Parlament 61 %"),
    ("demokratie_pack.json", "at_demokratie_zufriedenheit_2026",
     "vertrauen_institutionen_eu_schnitt", "Parlament 34 %"),
    ("eurobarometer.json", "eb_demokratie_2024",
     "vertrauen_vs_zufriedenheit", "nationales Parlament 34 %"),
])
def test_eu_vertrauen_steht_in_keiner_institutionen_liste(datei, kennung, feld, parlament):
    """In diesen Listen stand das EU-Vertrauen neben einem Dutzend anderer Werte.
    Seit Welle 106 hat der Österreich-Fakt je Bezugsgröße ein eigenes Feld."""
    text = _fakt(datei, kennung)["data"][feld]
    assert "Europäische Union" not in text and " EU 51 %" not in text
    assert "49 %" not in text and "55 %" not in text, "EU-Vertrauen der Welle 106 (EU-27, AT)"
    assert parlament in text, "die nationalen Werte bleiben"


@pytest.mark.parametrize("claim", [
    "Die Menschen vertrauen der EU mehr als der eigenen Regierung",
    "Der EU vertrauen weniger Leute als der nationalen Regierung",
])
def test_vergleich_mit_nationalen_institutionen_steht_ganz_im_prompt(claim, monkeypatch):
    """Beide Seiten des Vergleichs kommen aus derselben Welle, und die Kürzung
    schneidet den Satz nicht ab (er steht fast am Ende des Belegs)."""
    satz = _fakt("eurobarometer.json", "eb_eu_vertrauen_2024")["data"]["national_vs_eu"]
    assert "Herbst 2026" in satz and "Frühjahr" not in satz
    text = _belege(claim, monkeypatch)[0]["display_value"]
    assert "Der EU vertrauen 49 %, dem eigenen Parlament 34 %, der eigenen Regierung 31 %" in text


@pytest.mark.parametrize("claim,platz", [
    ("In Österreich vertrauen mehr Menschen der Regierung als der EU", 0),
    ("Die Österreicher vertrauen der eigenen Regierung mehr als der EU", 0),
    ("Die Österreicher vertrauen der EU mehr als dem eigenen Parlament", 0),
    ("In Österreich vertrauen mehr Menschen der EU als dem Parlament", 0),
    ("Stimmt es, dass in Österreich das Vertrauen in die EU höher ist als jenes in den Nationalrat?", 0),
    ("Bei uns vertraut man der EU eh mehr als der eigenen Regierung", 0),
    # Hier steht der EU-Beleg vorn. Der Satz muss auch mit 400 Zeichen ganz bleiben.
    ("Das österreichische Parlament genießt bei uns weniger Vertrauen als die Europäische Union", 1),
])
def test_vergleich_fuer_oesterreich_steht_ganz_im_prompt(claim, platz, monkeypatch):
    """Live am 28.12.2026: Das Modell gab die 31 % der EU-27 als Vertrauen der
    Österreicher in ihre Regierung aus. In Österreich ist die Reihenfolge
    umgekehrt, und der Beleg nannte die österreichischen Werte nicht."""
    beleg = _belege(claim, monkeypatch)[platz]
    assert beleg["country"] == "AT"
    assert ("dem eigenen Parlament (61 %) und der eigenen Regierung (59 %) mehr als der EU (55 %)"
            in beleg["display_value"])
    assert "31 %" not in _text(beleg) and "34 %" not in _text(beleg)


def test_nationale_werte_sind_in_beiden_fakten_dieselben():
    def wert(institution, text):
        return re.search(rf"{institution} \(?(\d+ %)", text).group(1)

    for kennung, datei, fakt, feld in (
            ("eb_eu_vertrauen_2024", "eurobarometer.json", "eb_demokratie_2024",
             "vertrauen_vs_zufriedenheit"),
            ("eb_eu_vertrauen_at_2026", "demokratie_pack.json", "at_demokratie_zufriedenheit_2026",
             "vertrauen_institutionen_oesterreich")):
        vergleich = _fakt("eurobarometer.json", kennung)["data"]["national_vs_eu"]
        liste = _fakt(datei, fakt)["data"][feld]
        for institution in ("Parlament", "Regierung"):
            assert wert(institution, vergleich) == wert(institution, liste), (kennung, institution)


def test_eu_vertrauen_ohne_ueberholte_und_unbelegte_angaben():
    text = json.dumps(_fakt("eurobarometer.json", "eb_eu_vertrauen_2024"), ensure_ascii=False)
    for alt in ("nicht aktuell", "2024 FALSE", "-8 PP", "Statistischen Amt", "35-40 %"):
        assert alt not in text, alt


def test_eu_vertrauen_oesterreich_bleibt_beim_vergleich_der_parlamente_weg():
    claim = "In Österreich vertrauen die Menschen dem Parlament mehr als im EU-Schnitt"
    treffer = eurobarometer._claim_matches_facts(claim.lower(), full_claim=claim)
    assert "eb_eu_vertrauen_at_2026" not in [f["id"] for f in treffer]


# --- Zuordnung -----------------------------------------------------------------

@pytest.mark.parametrize("datei,kennung,suche", [
    ("dach_factbook.json", "bamf_asylentscheidungen_de_2015_2026", dach_factbook.search_dach_factbook),
    ("sicherheitspolitik_pack.json", "atomwaffen_einsatzbereit_2026",
     sicherheitspolitik_pack.search_sicherheitspolitik),
    ("eurobarometer.json", "eb_eu_vertrauen_2024", eurobarometer.search_eurobarometer),
    ("eurobarometer.json", "eb_eu_vertrauen_at_2026", eurobarometer.search_eurobarometer),
])
def test_jede_formulierung_bringt_ihren_beleg_an_die_erste_stelle(datei, kennung, suche):
    fakt = _fakt(datei, kennung)
    assert fakt, f"{kennung} fehlt"
    # Der Asyl-Dienst baut seinen Titel selbst, die anderen nehmen die Überschrift.
    titel = "BAMF: abgelehnte Asylanträge in Deutschland je Jahr" if "bamf" in kennung else fakt["headline"]
    for claim in fakt["claim_phrasings_handled"]:
        analyse = {"claim": claim, "original_claim": claim}
        treffer = S.nach_claim_abdeckung(asyncio.run(suche(analyse))["results"],
                                         S._prompt_claim_terms(analyse, claim))
        assert treffer and treffer[0]["indicator_name"] == titel, claim
