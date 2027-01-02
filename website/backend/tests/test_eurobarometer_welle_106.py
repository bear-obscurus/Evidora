"""Eurobarometer-Fakten: jede Zahl steht so in der amtlichen Tabelle.

Anlass: PR 366 hat nur das Vertrauen in die EU auf Welle 106 gezogen. Die fünf
übrigen Fakten wurden am 27.12.2026 an den Tabellen (Volume A) nachgelesen.
Dabei stellte sich heraus:

  Top-Themen      41 % und 35 % sind aus der EP-Umfrage vom November 2025, Frage
                  „Welche Themen soll das Parlament vorrangig behandeln?“, nicht
                  „größte Sorge“ vom Herbst 2024. Auch die Sorgen-Werte
                  (72/67/66/66/65 %) sind vom November 2025.
  Klimawandel     77 % „sehr ernst“ ist der Wert von 2023, nicht von 2024.
  Mitgliedschaft  „Gute Sache“ wurde im Herbst 2024 in den EU-Ländern nicht
                  gefragt. 76 % stehen dort bei einer anderen Frage. Österreich
                  liegt unter dem EU-Schnitt, nicht klar darüber.
  Einwanderung    65 % sind vom November 2025; 60 % für den Asylpakt, 45/55 % zur
                  Integration und je 70 % zu Asylrecht und Fachkräften stehen in
                  keiner der gelesenen Tabellen.

Quellen, gelesen am 27.12.2026:

  STD106  Standard-Eurobarometer 106.2, 29.10.–22.11.2026, Volume A
  STD102  Standard-Eurobarometer 102.2, 10.10.–5.11.2024, Volume A
  SP565   Spezial-Eurobarometer 565, 18.2.–16.3.2025, Volume A
  EP25    EP-Herbstumfrage 2025 (EB 104.2), November 2025, Datenanhang
  EP26    EP-Herbstumfrage 2026 (EB 106.1), September/Oktober 2026, Datenanhang

Geprüft werden die Daten und der fertige Prompt. Ob das Modell die Zahlen dann
richtig verwendet, prüft diese Datei nicht. Keine Netzabfrage, kein Modell.
"""

import asyncio
import json
import re
from pathlib import Path

import pytest

from services import demokratie_pack, eurobarometer
from services import synthesizer as S
from services._struct_marker import has_false_verdict_override
from services._topic_match import substring_or_composite_match as trifft

DATEN = Path(__file__).resolve().parents[1] / "data"
FAKTEN = {f["id"]: f for f in json.loads(
    (DATEN / "eurobarometer.json").read_text(encoding="utf-8"))["facts"]}
AT_DEMOKRATIE = next(
    f for f in json.loads((DATEN / "demokratie_pack.json").read_text(encoding="utf-8"))["facts"]
    if f["id"] == "at_demokratie_zufriedenheit_2026")
FAKTEN[AT_DEMOKRATIE["id"]] = AT_DEMOKRATIE

THEMEN, KLIMA, MITGLIED = "eb_top_themen_2024", "eb_klimawandel_2024", "eb_eu_mitgliedschaft_2024"
EINWANDERUNG, DEMOKRATIE = "eb_einwanderung_2024", "eb_demokratie_2024"
VERTRAUEN, VERTRAUEN_AT = "eb_eu_vertrauen_2024", "eb_eu_vertrauen_at_2026"
KLIMA_AT, KLIMA_DE = "eb_klimawandel_at_2026", "eb_klimawandel_de_2026"
MITGLIED_AT, MITGLIED_DE = "eb_eu_mitgliedschaft_at_2026", "eb_eu_mitgliedschaft_de_2026"
LAENDER_FAKTEN = (KLIMA_AT, KLIMA_DE, MITGLIED_AT, MITGLIED_DE)
KOPF = "headline"

# (Fakt, Feld, alle Prozentwerte des Feldes in ihrer Reihenfolge, Quelle)
TABELLE = [
    (THEMEN, KOPF, [22, 21, 19, 19, 10], "STD106 QA5 EU27"),
    (THEMEN, "probleme_der_eu", [22, 21, 19, 19, 16, 16, 15, 12, 12, 10], "STD106 QA5 EU27"),
    (THEMEN, "persoenliche_probleme", [54, 17, 13, 9, 5], "STD106 QA4 EU27"),
    (THEMEN, "probleme_des_eigenen_landes", [40, 20, 17, 14, 8], "STD106 QA3 EU27"),
    (THEMEN, "probleme_der_eu_herbst_2024", [31, 28, 22, 16, 15], "STD102 QA5 EU27"),
    (THEMEN, "persoenliche_probleme_herbst_2024", [47, 19], "STD102 QA4 EU27"),
    (THEMEN, "sicherheitssorgen_november_2025", [72, 67, 66, 66, 65], "EP25 QA11 EU27"),
    (KLIMA, KOPF, [74, 22], "STD106 QB1.11 EU27"),
    (KLIMA, "klimawandel_als_problem", [85, 37, 48, 14], "SP565 QD2 EU27"),
    (KLIMA, "klimaneutralitaet_2050", [81, 14], "SP565 QD10 EU27"),
    (KLIMA, "erneuerbare_energie", [88, 10], "SP565 QD8.3 EU27"),
    (KLIMA, "aelterer_wert_2023", [77], "Zusammenfassung SP538"),
    (KLIMA_AT, KOPF, [65, 33], "STD106 QB1.11 AT"),
    (KLIMA_AT, "klimawandel_als_problem", [74, 25, 49, 24], "SP565 QD2 AT"),
    (KLIMA_AT, "klimaneutralitaet_2050", [79, 19], "SP565 QD10 AT"),
    (KLIMA_DE, KOPF, [74, 23], "STD106 QB1.11 DE"),
    (KLIMA_DE, "klimawandel_als_problem", [84, 33, 51, 15], "SP565 QD2 DE"),
    (KLIMA_DE, "klimaneutralitaet_2050", [80, 16], "SP565 QD10 DE"),
    (MITGLIED, KOPF, [56, 13, 29], "STD106 QA9 EU27"),
    (MITGLIED, "nutzen", [71, 23], "STD106 QA10 EU27"),
    (MITGLIED, "zukunft_ausserhalb_der_eu", [35, 59, 30], "STD106 QA14.2, STD102 QA10.2 EU27"),
    (MITGLIED, "zukunft_ausserhalb_nach_laendern", [49, 48, 45, 9], "STD106 QA14.2 PL, IT, beide, DK"),
    (MITGLIED, "umfrage_des_parlaments", [60, 12], "EP26 QA3 EU27"),
    (MITGLIED_AT, KOPF, [51, 27, 22], "STD106 QA9 AT"),
    (MITGLIED_AT, "zukunft_ausserhalb_der_eu", [44, 52, 39], "STD106 QA14.2, STD102 QA10.2 AT"),
    (MITGLIED_AT, "nutzen", [63, 33], "STD106 QA10 AT"),
    (MITGLIED_AT, "umfrage_des_parlaments", [48, 23], "EP26 QA3 AT"),
    (MITGLIED_DE, KOPF, [64, 9, 24], "STD106 QA9 DE"),
    (MITGLIED_DE, "zukunft_ausserhalb_der_eu", [22, 71, 21], "STD106 QA14.2, STD102 QA10.2 DE"),
    (MITGLIED_DE, "nutzen", [71, 21], "STD106 QA10 DE"),
    (MITGLIED_DE, "umfrage_des_parlaments", [67, 8], "EP26 QA3 DE"),
    (EINWANDERUNG, KOPF, [58, 37], "STD106 QB3.1 EU27"),
    (EINWANDERUNG, "gefuehl_zu_einwanderung", [54, 42], "STD102 QB4.2 EU27"),
    (EINWANDERUNG, "sorge", [65], "EP25 QA11.8 EU27"),
    (EINWANDERUNG, "fluechtlinge", [71, 25], "STD106 QB3.2 EU27"),
    (EINWANDERUNG, "migrationspolitik", [67, 29], "STD106 QB1.4 EU27"),
    (VERTRAUEN, "national_vs_eu", [49, 34, 31], "STD106 QA6.9, QA6.8, QA6.7 EU27"),
    (VERTRAUEN_AT, "national_vs_eu", [61, 59, 55], "STD106 QA6.8, QA6.7, QA6.9 AT"),
    (DEMOKRATIE, KOPF, [57, 42, 60], "STD106 SD18a EU27, Frühjahr 2026"),
    (DEMOKRATIE, "demokratie_in_der_eu", [57, 39], "STD106 SD18b EU27"),
    (DEMOKRATIE, "vertrauen_vs_zufriedenheit", [80, 75, 71, 60, 54, 53, 50, 34, 31, 25], "STD106 QA6 EU27"),
    (AT_DEMOKRATIE["id"], "vertrauen_institutionen_oesterreich",
     [86, 85, 83, 83, 79, 61, 59, 54, 48, 48], "STD106 QA6 AT"),
    (AT_DEMOKRATIE["id"], "vertrauen_institutionen_eu_schnitt",
     [80, 75, 71, 60, 54, 53, 50, 34, 31, 25], "STD106 QA6 EU27"),
]


def _feld(kennung, feld):
    fakt = FAKTEN[kennung]
    return fakt["headline"] if feld == KOPF else fakt["data"][feld]


def _prozente(text):
    return [int(z) for z in re.findall(r"(\d+)\s?%", text)]


def _aussagen(fakt):
    """Was der Fakt aussagt. Korrektur-Notizen gehören nicht dazu."""
    return [fakt["headline"], *fakt["data"].values()]


# --- Zahlen --------------------------------------------------------------------

@pytest.mark.parametrize("kennung,feld,werte,quelle", TABELLE,
                         ids=[f"{k}-{f}" for k, f, _, _ in TABELLE])
def test_werte_stimmen_mit_der_amtlichen_tabelle(kennung, feld, werte, quelle):
    assert _prozente(_feld(kennung, feld)) == werte, quelle


@pytest.mark.parametrize("kennung", [THEMEN, KLIMA, MITGLIED, EINWANDERUNG, *LAENDER_FAKTEN])
def test_kein_prozentwert_ohne_eintrag_in_der_tabelle(kennung):
    """Eine neue Zahl braucht eine Zeile in TABELLE, sonst ist sie unbelegt."""
    belegt = {f for k, f, _, _ in TABELLE if k == kennung}
    offen = {f for f, text in FAKTEN[kennung]["data"].items() if _prozente(text)} - belegt
    assert not offen and KOPF in belegt, offen


@pytest.mark.parametrize("kennung", [THEMEN, KLIMA, MITGLIED, EINWANDERUNG, DEMOKRATIE, *LAENDER_FAKTEN])
def test_fakt_nennt_welle_und_quelle(kennung):
    fakt = FAKTEN[kennung]
    assert fakt["headline"].startswith("STAND HERBST 2026 (Standard-Eurobarometer 106")
    assert fakt["year"] == 2026
    assert fakt["source_url"] == "https://europa.eu/eurobarometer/surveys/detail/3683"


@pytest.mark.parametrize("kennung,stand", [
    (THEMEN, {"probleme_der_eu_herbst_2024": "Herbst 2024", "persoenliche_probleme_herbst_2024": "Herbst 2024",
              "sicherheitssorgen_november_2025": "November 2025"}),
    (KLIMA, {"klimawandel_als_problem": "Februar/März 2025", "klimaneutralitaet_2050": "Februar/März 2025",
             "erneuerbare_energie": "Februar/März 2025", "aelterer_wert_2023": "Mai/Juni 2023"}),
    (EINWANDERUNG, {"gefuehl_zu_einwanderung": "Herbst 2024", "sorge": "November 2025"}),
])
def test_aeltere_werte_behalten_ihr_datum(kennung, stand):
    """Die Kürzung wählt einzelne Sätze aus. Das Datum muss im selben Feld stehen."""
    for feld, datum in stand.items():
        assert datum in FAKTEN[kennung]["data"][feld], feld


# --- Eine Bezugsgröße ----------------------------------------------------------

@pytest.mark.parametrize("kennung", sorted(FAKTEN))
def test_eu_und_laenderwert_nie_in_derselben_zeile(kennung):
    for text in _aussagen(FAKTEN[kennung]):
        if "EU-27" in text:
            assert "Österreich" not in text and "Deutschland" not in text, text


@pytest.mark.parametrize("kennung", LAENDER_FAKTEN)
def test_laenderfakt_nennt_nur_sein_land(kennung):
    fakt = FAKTEN[kennung]
    text = " ".join(_aussagen(fakt))
    eigenes, fremdes = (("Österreich", "Deutschland") if fakt["country"] == "AT"
                        else ("Deutschland", "Österreich"))
    assert eigenes in fakt["headline"]
    assert "EU-27" not in text and fremdes not in text


# --- Was sich nicht belegen ließ, ist weg --------------------------------------

@pytest.mark.parametrize("kennung,alt", [
    (THEMEN, ["41 %", "35 %", "34 %", "26 %", "Platz 4", "Italienische", "2014-2017", "Asyl-Pakt"]),
    (KLIMA, ["64 %", "87 %", "78 %", "40 %", "Heizungsgesetz", "Bruegel", "Skandinavische"]),
    (MITGLIED, ["76 %", "72 %", "seit 2007", "<30 %", "undemokratisch", "Tschechien (~", "1973"]),
    (EINWANDERUNG, ["60 %", "45 %", "55 %", "70 %", "Fachkräfte", "Frontier"]),
])
def test_unbelegte_angaben_sind_gestrichen(kennung, alt):
    text = " ".join(_aussagen(FAKTEN[kennung]))
    for angabe in alt:
        assert angabe not in text, angabe


@pytest.mark.parametrize("kennung", sorted(FAKTEN))
def test_kein_fakt_schreibt_ein_urteil_vor(kennung):
    kern = FAKTEN[kennung]["data"]["kernsatz_fuer_synthesizer"]
    assert "FALSE" not in kern and not has_false_verdict_override(kern)


# --- Fertiger Prompt -----------------------------------------------------------

def _belege(claim, monkeypatch):
    """Die Belege, wie sie im Prompt stehen: gekürzt, geordnet, je Quelle höchstens drei."""
    analyse = {"claim": claim, "original_claim": claim, "entities": []}
    quellen = [asyncio.run(suche(analyse)) for suche in
               (eurobarometer.search_eurobarometer, demokratie_pack.search_demokratie)]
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


@pytest.mark.parametrize("claim,soll", [
    ("Mehrheit der Deutschen will die EU verlassen",
     "22 % meinen, Deutschland könnte die Zukunft außerhalb der EU besser meistern, 71 % widersprechen"),
    ("Bei uns in Österreich will doch eh jeder raus aus der EU",
     "44 % meinen, Österreich könnte die Zukunft außerhalb der EU besser meistern, 52 % widersprechen"),
    ("Die Mehrheit der EU-Bürger sieht die EU-Mitgliedschaft als gute Sache",
     "56 % der Menschen in der EU-27 halten die EU-Mitgliedschaft ihres Landes für eine gute Sache"),
    ("Die Mehrheit der Österreicher hält den Klimawandel für übertrieben",
     "74 % der Österreicher halten ihn für ein ernstes Problem"),
    ("Die Mehrheit der Deutschen hält den Klimawandel für übertrieben",
     "84 % der Deutschen halten ihn für ein ernstes Problem"),
    ("Mehrheit der Europäer hält Klimawandel für übertrieben",
     "85 % der Europäer halten ihn für ein ernstes Problem"),
    ("Inflation ist die größte Sorge der Europäer",
     "ist die Teuerung (Inflation) im Herbst 2026 die größte Sorge"),
    ("Migration ist Top-Anliegen der EU-Bürger", "Einwanderung (19 %)"),
    ("Mehrheit der Bürger lehnt Einwanderung komplett ab", "Bei 54 % weckt sie ein negatives Gefühl"),
    ("Mehrheit der Bürger lehnt Einwanderung komplett ab", "58 % der Menschen in der EU-27 stimmen zu"),
    ("Bürger sind unzufrieden mit der Demokratie", "57 % der Menschen in der EU-27"),
])
def test_erster_beleg_traegt_die_passende_zahl(claim, soll, monkeypatch):
    erster = _belege(claim, monkeypatch)[0]
    assert soll in erster["indicator_name"] + " " + erster["display_value"]


def test_vergleich_oesterreich_mit_dem_eu_schnitt_bekommt_beide_werte(monkeypatch):
    belege = _belege("In Österreich vertrauen die Menschen dem Parlament mehr als im EU-Schnitt", monkeypatch)
    text = next(b["display_value"] for b in belege if b["indicator_name"] == AT_DEMOKRATIE["headline"][:400])
    assert "Parlament 61 %" in text and "Parlament 34 %" in text


@pytest.mark.parametrize("kennung", [KLIMA, EINWANDERUNG, MITGLIED, *LAENDER_FAKTEN])
def test_kurze_fakten_kommen_ungekuerzt_an(kennung):
    """Über dem Budget bleiben nur Sätze mit Wörtern aus der Frage. Bei „Mehrheit der
    Deutschen will die EU verlassen“ war das ein Satz ohne eine einzige Zahl."""
    fakt = FAKTEN[kennung]
    text = f"{fakt['headline']}. {eurobarometer._data_lines(fakt['data'])}"
    assert len(text) <= S.PROMPT_MAX_DISPLAY


@pytest.mark.parametrize("kennung", [k for k in FAKTEN if k.startswith("eb_")])
def test_jede_formulierung_bringt_ihren_fakt_an_die_erste_stelle(kennung):
    for claim in FAKTEN[kennung]["claim_phrasings_handled"]:
        analyse = {"claim": claim, "original_claim": claim}
        treffer = S.nach_claim_abdeckung(
            asyncio.run(eurobarometer.search_eurobarometer(analyse))["results"],
            S._prompt_claim_terms(analyse, claim))
        assert treffer and treffer[0]["topic"] == FAKTEN[kennung]["topic"], claim


# --- Fremde Claims -------------------------------------------------------------

def _fremde_formulierungen():
    for datei in sorted(DATEN.glob("*.json")):
        if datei.name == "eurobarometer.json":
            continue
        inhalt = json.loads(datei.read_text(encoding="utf-8"))
        for fakt in (inhalt.get("facts") or [] if isinstance(inhalt, dict) else []):
            yield from (fakt.get("claim_phrasings_handled") or [])


def test_laenderfakten_ziehen_keine_fremden_claims_an():
    fremde = list(_fremde_formulierungen())
    assert len(fremde) > 1000
    treffer = {(k, c) for k in LAENDER_FAKTEN for c in fremde if trifft(FAKTEN[k], c.lower())}
    # Gesichtet: gleiches Thema, die Meinung der Befragten gehört dazu.
    assert treffer == {(MITGLIED_AT, "Österreich EU verlassen")}


@pytest.mark.parametrize("claim", [
    "B1-Deutsch ist Voraussetzung für Einbürgerung",
    "Österreich ist EU-Nettozahler",
    "Österreich verfehlt seine Klimaziele",
    "Deutschland hat 2024 weniger CO2 ausgestoßen",
    "Großbritannien hat die EU verlassen",
])
def test_laenderfakten_bleiben_bei_anderen_fragen_weg(claim):
    assert not [k for k in LAENDER_FAKTEN if trifft(FAKTEN[k], claim.lower())]
