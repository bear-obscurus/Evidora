"""Abstimmungen im Nationalrat: `datum` ist der Tag der dritten Lesung.

Anlass (28.12.2026): Das Feld trug den Tag, an dem der Gegenstand im Nationalrat
eingelangt war, und der Dienst gab ihn als „Nationalrats-Abstimmung <Tag>“ in den
Prompt. Gemessen an allen 1.260 Einträgen: 1.260-mal der Tag des Einlangens, nur
viermal zugleich der Tag der Abstimmung; Abstand im Median 27 Tage, bis zu 566.
Die Aufhebung der Stichwahl 2016 trug dazu eine fremde Aktenzahl.

Quellen, gelesen am 28.12.2026:

  Tage          parlament.gv.at/gegenstand/<Pfad>, „Plenarberatungen NR“, Schritt
                „Gesetzesvorschlag in dritter Lesung angenommen/abgelehnt“;
                Gegenprobe: Datensatz „Beschluss des Nationalrates“ (…/BNR/…)
                oder, wo es keinen gibt, der Tag der Plenarsitzung
  Stichwahl     VfGH 1.7.2016, W I 6/2016 (RIS JFT_20160701_16W_I00006_00),
                Spruch und Punkt IV; Ergebnisse: BMI, Bundespräsidentenwahl 2016

Keine Netzabfrage, kein Modell.
"""

import asyncio
import datetime
import importlib.util
import json
from pathlib import Path

import httpx
import pytest

from services import abstimmungen
from services.at_courts import search_at_courts
from services.synthesizer import PROMPT_MAX_STR

BACKEND = Path(__file__).resolve().parent.parent
SEITE = "https://www.parlament.gv.at/gegenstand/"
EINTRAEGE = json.loads(
    (BACKEND / "data" / "abstimmungen.json").read_text(encoding="utf-8"))["entries"]
JE_URL = {e["url"]: e for e in EINTRAEGE}


def _tag(text):
    return datetime.datetime.strptime(text, "%d.%m.%Y").date()


def _suche(claim):
    r = asyncio.run(abstimmungen.search_abstimmungen({"claim": claim}))["results"]
    return [x for x in r if x["indicator"] == "parl_voting"]


# --------------------------------------------------------------------------
# Daten
# --------------------------------------------------------------------------

# (Gegenstand, dritte Lesung, eingelangt); je Periode und Art der erste aus der
# Stichprobe, danach Fälle mit eigener Tücke.
BELEGT = [
    ("XXVI/I/353", "12.12.2018", "14.11.2018"),
    ("XXVI/A/965", "25.09.2019", "02.07.2019"),
    ("XXVI/I/415", "13.12.2018", "30.11.2018"),
    ("XXVI/III/160", "26.09.2018", "29.06.2018"),
    ("XXVII/I/68", "08.07.2020", "04.03.2020"),
    ("XXVII/A/2065", "15.12.2021", "18.11.2021"),
    ("XXVII/I/1679", "12.10.2022", "30.09.2022"),
    ("XXVII/III/654", "21.09.2022", "30.06.2022"),
    ("XXVIII/I/96", "16.06.2025", "21.05.2025"),
    ("XXVIII/A/322", "11.07.2025", "16.06.2025"),   # zweite Lesung am 9.7.
    ("XXVIII/I/101", "16.06.2025", "03.06.2025"),
    ("XXVIII/III/179", "24.09.2025", "27.06.2025"),
    ("XXVI/A/859", "02.07.2019", "12.06.2019"),     # Rauchverbot in der Gastronomie
    ("XXVI/A/14", "21.12.2017", "09.11.2017"),      # Sitzung vom 20.12., nach Mitternacht
    ("XXVII/I/474", "10.12.2020", "18.11.2020"),    # abgelehnt, Zweidrittelmehrheit fehlte
    ("XXVII/I/2238", "31.01.2024", "06.10.2023"),   # Informationsfreiheitsgesetz, anderes Jahr
    ("XXVII/A/1195", "21.12.2020", "21.12.2020"),   # eingelangt und beschlossen am selben Tag
]


@pytest.mark.parametrize("pfad,dritte_lesung,eingelangt", BELEGT)
def test_tag_der_abstimmung_und_tag_des_einlangens(pfad, dritte_lesung, eingelangt):
    e = JE_URL[SEITE + pfad]
    assert e["datum"] == dritte_lesung
    assert e["eingelangt"] == eingelangt


def test_jeder_eintrag_hat_beide_tage_in_der_richtigen_reihenfolge():
    for e in EINTRAEGE:
        assert _tag(e["eingelangt"]) <= _tag(e["datum"]), e["url"]


def test_die_beiden_tage_sind_nicht_dasselbe_feld():
    """Fällt ein Refresh auf das Feld „Datum“ der Filter-API zurück, sind sie
    überall gleich. Belegt gleich sind 4 von 1.260."""
    gleich = sum(e["eingelangt"] == e["datum"] for e in EINTRAEGE)
    assert gleich < len(EINTRAEGE) * 0.05


# --------------------------------------------------------------------------
# Dienst
# --------------------------------------------------------------------------

def _einer(pfad, claim):
    return next(r for r in _suche(claim) if r["url"] == SEITE + pfad)


def test_prompt_nennt_die_dritte_lesung_und_das_einlangen_beim_namen():
    r = _einer("XXVI/A/859",
               "Der Nationalrat hat 2019 das Tabak- und Nichtraucherinnen- bzw. "
               "Nichtraucherschutzgesetz beschlossen")
    assert r["indicator_name"].startswith("Nationalrats-Abstimmung 02.07.2019: Tabak")
    assert "dritte Lesung im Nationalrat am 02.07.2019" in r["display_value"]
    assert "eingelangt am 12.06.2019" in r["display_value"]
    assert r["year"] == "2019"


def test_ohne_belegten_tag_steht_keiner_als_abstimmungstag():
    r = abstimmungen._format_entry(
        {**JE_URL[SEITE + "XXVI/A/859"], "datum": None})
    assert r["indicator_name"].startswith("Nationalrats-Abstimmung: ")
    assert "Tag der Abstimmung nicht belegt" in r["display_value"]
    assert "dritte Lesung im Nationalrat am" not in r["display_value"]
    assert r["year"] == ""


def test_beide_tage_passen_ungekuerzt_in_den_prompt():
    for e in EINTRAEGE:
        d = abstimmungen._format_entry(e)["display_value"]
        assert e["datum"] in d and e["eingelangt"] in d
        assert len(d) <= PROMPT_MAX_STR, e["url"]



@pytest.mark.parametrize("jahr", [2018, 2020, 2022, 2024, 2026])
def test_jahr_im_claim_waehlt_nach_dem_jahr_der_abstimmung(jahr):
    """Auch das jüngste Jahr im Snapshot; bis Dezember 2026 endete der Filter 2025."""
    treffer = _suche(f"Der Nationalrat hat {jahr} die Gewerbeordnung, das "
                     "Schulorganisationsgesetz oder das Einkommensteuergesetz geändert "
                     "und die Änderung beschlossen")
    assert treffer
    for r in treffer:
        assert _tag(JE_URL[r["url"]]["datum"]).year == jahr
        assert r["indicator_name"].split(":")[0].endswith(str(jahr))


def test_eintrag_mit_jahreswechsel_steht_unter_dem_jahr_der_abstimmung():
    claim = ("Der Nationalrat hat {} das Informationsfreiheitsgesetz und dazu eine "
             "Änderung im Bundes-Verfassungsgesetz beschlossen")
    url = SEITE + "XXVII/I/2238"
    assert url in [r["url"] for r in _suche(claim.format(2024))]
    # Unter dem Jahr des Einlangens nur mit dem Hinweis, dass es 2024 war.
    unter_2023 = next(r for r in _suche(claim.format(2023)) if r["url"] == url)
    assert unter_2023["display_value"].startswith(
        "Die Behauptung nennt 2023, abgestimmt wurde 2024. ")


def test_bei_gleichstand_steht_die_juengste_abstimmung_vorne():
    claim = "Der Nationalrat hat die Gewerbeordnung geändert, das wurde so beschlossen"
    worte = abstimmungen._significant_words(claim)
    treffer = [JE_URL[r["url"]] for r in _suche(claim)]
    rang = [(abstimmungen._score_entry(worte, e), _tag(e["datum"])) for e in treffer]
    assert len(rang) == 5 and rang == sorted(rang, reverse=True)
    alle = sorted(((abstimmungen._score_entry(worte, e), _tag(e["datum"]))
                   for e in EINTRAEGE), reverse=True)
    assert rang == alle[:5]


# --------------------------------------------------------------------------
# Refresh-Skript
# --------------------------------------------------------------------------

@pytest.fixture
def skript():
    spec = importlib.util.spec_from_file_location(
        "refresh_abstimmungen", BACKEND / "scripts" / "refresh_abstimmungen.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def _phase(name, *schritte):
    return {"name": name, "stages": [{"date": d, "text": t} for d, t in schritte]}


# Aufbau wie auf der Seite zu 322/A, XXVIII. GP: zweite und dritte Lesung an
# verschiedenen Tagen; danach ein Bundesrat, wie ihn die meisten Seiten haben.
SEITE_322A = {"phase": [
    _phase("Einbringung NR", ("16.06.2025", "Einbringung im Nationalrat")),
    _phase("Plenarberatungen NR",
           ("09.07.2025", 'Auf der <a href="/x">Tagesordnung</a> der 35. Sitzung'),
           ("09.07.2025", "35. Sitzung des Nationalrates: Gesetzesvorschlag in zweiter "
                          "Lesung<br><b>angenommen</b><br>Dafür: FPÖ, ÖVP"),
           ("11.07.2025", "39. Sitzung des Nationalrates: Gesetzesvorschlag in dritter "
                          "Lesung<br><b>angenommen</b><br>Dafür: FPÖ, ÖVP"),
           ("14.07.2025", "Übermittlung des Beschlusses an den Bundesrat")),
    _phase("Plenarberatungen BR",
           ("17.07.2025", "Antrag, keinen Einspruch zu erheben: angenommen")),
]}


def test_skript_liest_die_dritte_lesung_im_nationalrat(skript):
    assert skript.tag_der_dritten_lesung(SEITE_322A) == "11.07.2025"


def test_skript_erkennt_auch_eine_ablehnung(skript):
    seite = {"phase": [_phase("Plenarberatungen NR", (
        "10.12.2020", "69. Sitzung des Nationalrates: Gesetzesvorschlag in dritter "
                      "Lesung<br><b>abgelehnt</b><br>Dafür: ÖVP, GRÜNE"))]}
    assert skript.tag_der_dritten_lesung(seite) == "10.12.2020"


@pytest.mark.parametrize("seite", [
    {}, {"phase": None},
    {"phase": [_phase("Einbringung NR", ("16.06.2025", "Einbringung im Nationalrat"))]},
    {"phase": [_phase("Plenarberatungen NR", ("09.07.2025", "Zweite und dritte Lesung"))]},
])
def test_skript_erfindet_keinen_tag(skript, seite):
    assert skript.tag_der_dritten_lesung(seite) is None


KOPF = ["Datum", "Betreff", "DOKTYP", "GP_CODE", "Abstimmung 3. Lesung", "Dafür",
        "Dagegen", "Abstimmungstext", "HIS_URL"]
ZEILE = ["16.06.2025", "Geschäftsordnungsgesetz, Änderung", "A", "XXVIII", "1",
         '["FPÖ","ÖVP"]', None, "Dafür: F, V", "/gegenstand/XXVIII/A/322"]


def _lauf(skript, monkeypatch, ziel, seite_status):
    """Ein ganzer Lauf des Skripts gegen ein nachgestelltes Parlament."""
    def parlament(req):
        if req.method == "POST":
            return httpx.Response(200, json={
                "header": [{"label": k} for k in KOPF], "rows": [ZEILE]})
        return httpx.Response(seite_status, json={"content": SEITE_322A})

    echt = httpx.AsyncClient
    monkeypatch.setattr(skript.httpx, "AsyncClient",
                        lambda **k: echt(transport=httpx.MockTransport(parlament)))
    monkeypatch.setattr(skript, "PERIODS", ["XXVIII"])
    monkeypatch.setattr(skript, "DATA_PATH", str(ziel))

    async def sofort(_):
        return None
    monkeypatch.setattr(skript.asyncio, "sleep", sofort)
    return asyncio.run(skript.main())


ALT = {"refresh_kadenz": "ereignisgetrieben", "kadenz_begruendung": "von Hand",
       "entries": []}


def test_skript_schreibt_beide_tage_und_behaelt_die_kadenz(skript, monkeypatch, tmp_path):
    ziel = tmp_path / "abstimmungen.json"
    ziel.write_text(json.dumps(ALT), encoding="utf-8")
    assert _lauf(skript, monkeypatch, ziel, 200) == 0
    neu = json.loads(ziel.read_text(encoding="utf-8"))
    assert [(e["datum"], e["eingelangt"]) for e in neu["entries"]] == [
        ("11.07.2025", "16.06.2025")]
    assert neu["refresh_kadenz"] == "ereignisgetrieben"
    assert neu["kadenz_begruendung"] == "von Hand"


def test_skript_laesst_den_alten_stand_wenn_eine_seite_fehlt(skript, monkeypatch, tmp_path):
    ziel = tmp_path / "abstimmungen.json"
    ziel.write_text(json.dumps(ALT), encoding="utf-8")
    assert _lauf(skript, monkeypatch, ziel, 503) == 1
    assert json.loads(ziel.read_text(encoding="utf-8")) == ALT


# --------------------------------------------------------------------------
# VfGH, Stichwahl 2016
# --------------------------------------------------------------------------

@pytest.fixture(scope="module")
def stichwahl():
    r = asyncio.run(search_at_courts(
        {"original_claim": "Die Stichwahl 2016 war manipuliert"}))["results"]
    assert len(r) == 1
    return r[0]


def test_aktenzahl_und_link_fuehren_zur_entscheidung(stichwahl):
    assert stichwahl["case_number"] == "W I 6/2016"
    assert "W I 6/2016 (2016)" in stichwahl["display_value"]
    assert stichwahl["url"].endswith("Dokumentnummer=JFT_20160701_16W_I00006_00")


def test_beide_quellen_nennen_dieselbe_aktenzahl(stichwahl):
    """Das Demokratie-Pack zitiert dieselbe Entscheidung."""
    pack = (BACKEND / "data" / "demokratie_pack.json").read_text(encoding="utf-8")
    assert f"VfGH {stichwahl['case_number']} hob die BPräs-Stichwahl" in pack


@pytest.mark.parametrize("angabe", [
    "am 1.7.2016", "vom 22.5.2016",
    "Keiner der vernommenen Zeugen hatte Anhaltspunkte",
    "In 14 Stimmbezirken",
    "Teilergebnisse vor Wahlschluss",
    "mehr als 77.769 Stimmen", "30.863",
    "am 4.12.2016", "53,79 %", "50,35 %",
])
def test_kerninhalt_folgt_dem_erkenntnis(stichwahl, angabe):
    assert angabe in stichwahl["description"]


def test_die_wiederholung_hatte_nicht_dasselbe_ergebnis(stichwahl):
    """Derselbe Sieger, aber 53,79 statt 50,35 Prozent."""
    assert "selben Ergebnis" not in stichwahl["description"]
