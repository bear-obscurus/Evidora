"""EASIE: Die Länderwerte stehen so im Originalbericht.

Anlass (25.12.2026): ``easie.json`` behauptete, die offiziell publizierten
Werte aus dem EASIE-Bericht 2018/2019 zu enthalten. Beim Vergleich mit dem
Bericht stimmte keine einzige Inklusionsquote: Österreich 60,8 statt 55,13 %,
Finnland 84,7 statt 42,92 %, Dänemark 88,3 statt 6,11 %. Für Deutschland und
Italien weist der Bericht gar keine Quote aus, Frankreich, Portugal, Irland,
Luxemburg, Malta, Rumänien, Kroatien und Kosovo kommen in ihm nicht vor.

Jetzt gilt der Bericht 2022/2023 (veröffentlicht 2025). ``BERICHT`` unten ist
direkt aus seinen Word-Tabellen 12, 14, 16 und 23 bis 26 ausgelesen, nicht aus
``easie.json``. ``None`` heißt NC (nicht berechenbar).

Kein Netz, kein Modell.
"""

import asyncio
import json
import re
from itertools import combinations
from pathlib import Path

import pytest

from services import easie, iqs_bildung

ROH = (Path(__file__).resolve().parents[1] / "data" / "easie.json").read_text(encoding="utf-8")
DATEN = json.loads(ROH)
LAENDER = DATEN["country_data"]

FELDER = ("identified_sen_rate_pct", "inclusive_enrolment_pct", "mainstream_enrolment_pct",
          "separate_classes_pct", "outside_mainstream_pct",
          "inclusive_all_pupils_pct", "outside_mainstream_all_pupils_pct")
STUFEN = ("primarstufe", "sekundarstufe_1")

# Reihenfolge je Stufe: 2A.1, 2B.2, 2B.1, 2B.3, 2B.4, 2A.3, 2A.5
BERICHT = {
    "AUT": ((3.47, 53.40, 53.40, None, 46.60, 1.85, 1.62),
            (4.26, 66.26, 66.26, None, 33.74, 2.82, 1.44)),
    "DEU": ((None, None, None, None, None, 2.86, 2.90),
            (None, None, None, None, None, 3.55, 3.06)),
    "CHE": ((3.80, 46.76, 54.80, 8.03, 49.39, 1.78, 1.88),
            (4.08, 29.83, 37.55, 7.72, 59.17, 1.22, 2.41)),
    "ITA": ((None, None, None, None, None, 5.15, 0.03),
            (None, None, None, None, None, 5.04, 0.01)),
    "PRT": ((8.04, 88.95, 99.52, 10.57, 0.48, 7.15, 0.04),
            (9.31, 83.62, 97.48, 13.86, 2.52, 7.79, 0.23)),
    "ESP": ((4.21, 85.34, 85.34, None, 14.66, 3.59, 0.62),
            (3.68, 83.61, 83.61, None, 16.39, 3.07, 0.60)),
    "FRA": ((4.38, 67.95, 97.75, 29.80, 20.64, 2.98, 0.90),
            (5.61, 51.49, 85.46, 33.98, 2.43, 2.89, 0.14)),
    "SWE": ((6.96, None, 81.56, None, 18.42, None, 1.28),
            (9.47, None, 79.23, None, 20.72, None, 1.96)),
    "NOR": ((6.84, 92.16, 97.42, 5.26, 2.58, 6.30, 0.18),
            (9.98, 88.85, 96.03, 7.18, 3.97, 8.87, 0.40)),
    "DNK": ((6.66, 10.84, 59.09, 48.25, 30.71, 0.72, 2.05),
            (9.53, 8.63, 63.67, 55.04, 28.33, 0.82, 2.70)),
    "FIN": ((9.35, 35.42, 99.64, 64.22, 5.00, 3.31, 0.47),
            (10.78, 35.71, 99.73, 64.02, 6.90, 3.85, 0.74)),
    "NLD": ((2.66, None, None, None, 100.00, None, 2.66),
            (5.05, None, None, None, 100.00, None, 5.05)),
    "BEL": ((12.07, 51.69, 51.69, None, 48.31, 6.24, 5.83),
            (16.99, 28.88, 28.88, None, 71.12, 4.91, 12.09)),
    "IRL": ((None, None, None, None, None, None, 0.92),
            (None, None, None, None, None, None, 1.56)),
    "ISL": ((14.59, 90.86, 96.95, 6.09, 3.05, 13.26, 0.45),
            (16.57, 85.56, 97.27, 11.70, 2.73, 14.17, 0.45)),
    "LUX": ((2.13, 49.33, 49.33, None, 58.22, 1.05, 1.24),
            (1.43, 71.35, 71.35, None, 44.99, 1.02, 0.64)),
    "MLT": ((10.39, None, 96.37, None, 3.63, None, 0.38),
            (12.74, None, 96.80, None, 3.20, None, 0.41)),
    "GRC": ((6.73, 88.35, 88.52, 0.17, 11.48, 5.95, 0.77),
            (9.19, 86.73, 87.72, 0.99, 12.28, 7.97, 1.13)),
    "HUN": ((7.23, 65.83, 65.83, None, 34.17, 4.76, 2.47),
            (9.56, 72.34, 72.34, None, 27.66, 6.92, 2.64)),
    "POL": ((4.57, 69.45, 72.21, 2.76, 27.79, 3.17, 1.27),
            (6.08, 58.16, 60.95, 2.79, 39.05, 3.54, 2.38)),
    "CZE": ((None, None, None, None, None, 7.60, 2.28),
            (None, None, None, None, None, 10.78, 2.85)),
    "SVK": ((None, None, None, None, None, 9.74, 2.50),
            (None, None, None, None, None, 14.15, 3.36)),
    "SVN": ((9.43, 70.28, 74.00, 3.72, 26.00, 6.63, 2.45),
            (11.89, 86.17, 88.50, 2.32, 11.50, 10.25, 1.37)),
    "EST": ((7.61, 36.65, 71.18, 34.54, 28.82, 2.79, 2.19),
            (9.03, 34.15, 66.76, 32.61, 33.24, 3.08, 3.00)),
    "LVA": ((None, None, None, None, None, 4.51, 2.11),
            (None, None, None, None, None, 1.32, 3.01)),
    "LTU": ((20.23, 96.78, 99.04, 2.27, 4.30, 19.57, 0.87),
            (9.95, 88.21, 92.27, 4.06, 10.90, 8.78, 1.08)),
    "BGR": ((None, None, None, None, None, 3.49, 0.40),
            (None, None, None, None, None, 3.33, 0.40)),
    "HRV": ((6.32, 89.51, 89.51, 10.35, 10.49, 5.66, 0.66),
            (11.00, 95.00, 95.00, 6.82, 5.00, 10.45, 0.55)),
    "CYP": ((10.84, 88.96, 97.45, 8.49, 2.55, 9.64, 0.28),
            (11.62, 96.33, 101.58, 5.25, 3.67, 11.20, 0.43)),
    "SRB": ((3.47, None, 83.15, None, 16.85, None, 0.58),
            (4.75, None, 85.72, None, 14.28, None, 0.68)),
}


def _suche(claim):
    return asyncio.run(easie.search_easie({"claim": claim, "original_claim": claim}))["results"]


def _karte(claim, land):
    return next(r for r in _suche(claim) if r["country"] == land)


# --------------------------------------------------------------------------
# Die Werte
# --------------------------------------------------------------------------

def test_genau_die_laender_des_berichts():
    """Rumänien und Kosovo standen mit Zahlen da, ohne im Bericht vorzukommen."""
    assert set(LAENDER) == set(BERICHT)
    assert set(DATEN["country_aliases"]) == set(BERICHT)


@pytest.mark.parametrize("iso", sorted(BERICHT))
def test_laenderwerte_wie_im_bericht(iso):
    for stufe, soll in zip(STUFEN, BERICHT[iso]):
        ist = LAENDER[iso][stufe]
        for feld, wert in zip(FELDER, soll):
            if iso == "NLD" and feld == "outside_mainstream_pct":
                # Der Bericht sagt 100 %, weil Kinder an Regelschulen nicht
                # erfasst sind. Der Wert steht nur im Hinweis, nicht als Zahl.
                assert wert == 100.0 and ist[feld] is None and "100 %" in LAENDER[iso]["note"]
                continue
            assert ist[feld] == wert, (iso, stufe, feld)


def test_abschrift_stimmt_mit_dem_bericht_in_sich():
    """Der Bericht nennt dieselbe Quote zweimal: direkt (2B.2, 2B.4) und als
    Verhältnis zweier Anteile an allen Kindern (2A.3 / 2A.1, 2A.5 / 2A.1).
    Ein Ablesefehler in einer der Tabellen fiele hier auf."""
    geprueft = 0
    for iso, stufen in BERICHT.items():
        for sen, inkl, _, _, aus, inkl_alle, aus_alle in stufen:
            for quote, teil in ((inkl, inkl_alle), (aus, aus_alle)):
                if None in (sen, quote, teil):
                    continue
                assert 100 * teil / sen == pytest.approx(quote, abs=0.6), (iso, quote, teil, sen)
                geprueft += 1
    assert geprueft > 70


def test_durchschnitt_ist_die_zeile_des_berichts():
    p, s = (DATEN["eu_average"][x] for x in STUFEN)
    assert p["inclusive_enrolment_pct"] == {"wert": 70.18, "laender": 21}
    assert p["identified_sen_rate_pct"] == {"wert": 5.34, "laender": 25}
    assert p["outside_mainstream_all_pupils_pct"] == {"wert": 1.37, "laender": 35}
    assert s["inclusive_enrolment_pct"] == {"wert": 61.93, "laender": 20}


# --------------------------------------------------------------------------
# Fehlende Werte und eigene Rechnungen
# --------------------------------------------------------------------------

def test_berechnet_nur_deutschland_und_italien():
    mit = {iso for iso, cd in LAENDER.items() for st in STUFEN
           if "inclusive_enrolment_berechnet_pct" in cd[st]}
    assert mit == {"DEU", "ITA"}
    for iso in mit:
        for st in STUFEN:
            v = LAENDER[iso][st]
            a, b = v["inclusive_all_pupils_pct"], v["outside_mainstream_all_pupils_pct"]
            assert v["inclusive_enrolment_pct"] is None
            assert v["inclusive_enrolment_berechnet_pct"] == round(100 * a / (a + b), 1)


@pytest.mark.parametrize("claim, land, wert", [
    ("Die Inklusionsquote in Deutschland ist niedrig", "DE", "49,7%"),
    ("Die Inklusionsquote in Italien ist hoch", "IT", "99,4%"),
])
def test_eigene_rechnung_ist_ueberall_als_solche_benannt(claim, land, wert):
    karte = _karte(claim, land)
    assert karte["value"] is None
    for feld in ("indicator_name", "display_value"):
        assert f"{wert} (berechnet, kein EASIE-Wert)" in karte[feld]
        assert karte[feld].count(wert) == karte[feld].count(f"{wert} (berechnet")


def test_vergleich_zweier_laender_kennzeichnet_die_rechnung():
    at = _karte("In Österreich ist die Inklusionsquote höher als in Deutschland", "AT")
    assert at["value"] == 53.40
    assert "AT, Primarstufe 2022/2023: 53,4%" in at["display_value"]
    assert "DE 49,7% (berechnet, kein EASIE-Wert)" in at["display_value"]


@pytest.mark.parametrize("iso", sorted(BERICHT))
def test_ausgabe_hat_keine_luecken_und_keine_none(iso):
    name = re.sub(r" \(.*", "", LAENDER[iso]["country_name"])
    res = _suche(f"Die Förderschulquote in {name} ist eine der höchsten in Europa")
    assert res[0]["country_name"] == LAENDER[iso]["country_name"]
    for r in res:
        for feld in ("indicator_name", "display_value", "description", "source", "url", "year"):
            assert r[feld] and not re.search(r"None|null|\?%|—%|— inkl|: ,", r[feld]), (iso, feld, r[feld])


def test_schweden_ohne_quote_nennt_den_regelschulbesuch():
    se = _karte("Die Inklusionsquote in Schweden liegt bei 99 %", "SE")
    assert "nicht ausgewiesen" in se["display_value"] and "81,6%" in se["display_value"]
    assert "99" not in se["display_value"]


def test_niederlande_bekommen_keine_hundert_prozent():
    nl = _karte("Die Inklusionsquote in den Niederlanden ist niedrig", "NL")
    assert "100" not in nl["display_value"]
    assert "nicht landesweit" in nl["description"]


@pytest.mark.parametrize("land", ["Rumänien", "Kosovo"])
def test_land_ohne_bericht_bekommt_nichts(land):
    assert _suche(f"Die inklusive Bildung in {land} ist schlecht") == []


def test_runden_kaufmaennisch_und_kleine_werte_nicht_auf_null():
    assert easie._fmt_pct(67.95) == "68,0%"
    assert easie._fmt_pct(0.03) == "0,03%"
    assert easie._fmt_pct(None) is None


# --------------------------------------------------------------------------
# Rangliste
# --------------------------------------------------------------------------

def _rangliste(claim):
    return next(r for r in _suche(claim) if r["indicator"].endswith("_ranking"))


def test_foerderschulquote_rechnet_auf_alle_kinder():
    """2A.5 hat für jedes Land einen Wert. Vorher sortierte die Liste nach einem
    Feld, das der Bericht für Deutschland nicht ausweist, und hängte an jeden
    Claim den festen Satz an, Deutschland habe eine der höchsten Raten."""
    r = _rangliste("Deutschland hat eine der höchsten Förderschulquoten in Europa.")
    assert r["indicator"] == "easie_separate_ranking"
    assert r["display_value"].startswith("Deutschland 2,9% aller Kinder, Rang 2 von 30.")
    r = _rangliste("Tschechien hat eine der höchsten Förderschulquoten in Europa.")
    assert "Separationsraten" not in r["display_value"]
    assert r["display_value"].startswith("Tschechien 2,3% aller Kinder, Rang 7 von 30.")


def test_inklusionsquote_ohne_laender_die_keine_ausweisen():
    r = _rangliste("Italien hat die höchste Inklusionsquote in Europa")
    assert r["indicator"] == "easie_inclusive_ranking"
    assert r["display_value"].startswith("Italien ohne Rang")
    assert "Höchste: Litauen 96,8%, Norwegen 92,2%" in r["display_value"]
    assert "Niedrigste: Estland 36,7%, Finnland 35,4%, Dänemark 10,8%" in r["display_value"]
    assert r["description"].startswith("19 Länder mit Angaben")


@pytest.mark.parametrize("claim", [
    "Deutschland hat eine der höchsten Förderschulquoten in Europa.",
    "Österreich, Deutschland und die Schweiz haben die niedrigste Inklusionsquote in Europa",
])
def test_nebenzeilen_passen_ins_prompt_budget(claim):
    """Nur das erste Ergebnis hat 1.200 Zeichen, alle weiteren 400
    (``synthesizer.PROMPT_MAX_STR``). Danach wird abgeschnitten."""
    for r in _suche(claim)[1:]:
        assert len(r["display_value"]) <= 400, (len(r["display_value"]), r["display_value"])


@pytest.mark.parametrize("nach_sonderschule", [True, False])
def test_rangliste_mit_drei_laendern_passt_immer_ins_budget(nach_sonderschule):
    for drei in combinations(LAENDER, 3):
        text = easie._build_ranking_result(DATEN, nach_sonderschule, list(drei))["display_value"]
        assert len(text) <= 400, (len(text), text)


# --------------------------------------------------------------------------
# Bezugsgröße und Summen über 100 % (Live-Prüfung zu PR 339, 25.12.2026)
# --------------------------------------------------------------------------

@pytest.mark.parametrize("iso", sorted(BERICHT))
def test_jeder_anteil_an_allen_kindern_sagt_es_an_der_zahl(iso):
    """In Prod wurde aus „Von allen Kindern der Stufe: … 2,9% lernen mit
    Förderbescheid außerhalb der Regelschule" ein „2,9 % der Kinder mit
    Förderbescheid". Die Bezugsgröße steht jetzt bei jeder einzelnen Zahl."""
    name = re.sub(r" \(.*", "", LAENDER[iso]["country_name"])
    for r in _suche(f"Die Förderschulquote in {name} ist eine der höchsten in Europa"):
        text = r["display_value"] + " " + r["description"]
        assert not re.search(r"% (lernen|haben)\b", text), text
    aus = LAENDER[iso]["primarstufe"]["outside_mainstream_all_pupils_pct"]
    karte = easie._build_country_result(iso, LAENDER[iso], [], LAENDER, DATEN)
    assert (f"{easie._fmt_pct(aus)} aller Kinder lernen mit Förderbescheid "
            "außerhalb der Regelschule") in karte["display_value"]


# Regelklasse + eigene Klasse + außerhalb der Regelschule, Tabellen 24 bis 26.
UEBER_HUNDERT = {
    ("CHE", "primarstufe"), ("FRA", "primarstufe"), ("CYP", "sekundarstufe_1"),
    *((iso, s) for iso in ("FIN", "LTU", "LUX", "HRV") for s in STUFEN),
}


def test_summen_ueber_hundert_stehen_bei_den_zahlen():
    """Der Länder-Hinweis allein genügt nicht: ``description`` wird für den
    Prompt auf 400 Zeichen gekürzt, bei Litauen fiel der Hinweis ganz weg."""
    gefunden = set()
    for iso, land in LAENDER.items():
        for stufe in STUFEN:
            if "(im Bericht zusammen über 100 %)" in easie._stufe_text(land[stufe]):
                gefunden.add((iso, stufe))
    assert gefunden == UEBER_HUNDERT


def test_summe_ueber_hundert_steht_auch_im_laenderhinweis():
    for iso in {iso for iso, _ in UEBER_HUNDERT}:
        assert "zusammen mehr als 100 %" in LAENDER[iso]["note"], iso


def test_grund_nur_wo_der_bericht_einen_nennt():
    """Fußnote 24 nennt für Litauen andere Altersgruppen. Für Finnland und
    Zypern nennt der Bericht nichts, also erfindet der Hinweis auch nichts."""
    assert "anderer Altersgruppen" in LAENDER["LTU"]["note"]
    for iso in ("FIN", "CYP"):
        assert "Altersgruppen" not in LAENDER[iso]["note"]
        assert re.search(r"einen Grund nennt (er|der Bericht) nicht", LAENDER[iso]["note"])


# --------------------------------------------------------------------------
# Texte
# --------------------------------------------------------------------------

def test_oesterreich_hinweis_ohne_falsche_bundeslaender():
    for wort in ("Steiermark", "Tirol", "Kärnten", "OÖ", "Mittelfeld"):
        assert wort not in LAENDER["AUT"]["note"]


@pytest.mark.parametrize("wort", [
    "konsequent", "vorbild", "problematisch", "Praktisch vollständig", "Stigma",
    "unterdurchschnittlich", "Best-Effort", "Best-Practice", "TODO", "separate_settings_pct",
])
def test_keine_wertung_und_keine_platzhalter(wort):
    assert wort.lower() not in ROH.lower()


def test_quelle_und_jahr_passen_zusammen():
    assert DATEN["reference_school_year"] == "2022/2023" and DATEN["report_published"] == 2025
    assert "2022/2023" in DATEN["source_label"]
    assert "NC" in DATEN["audit_flag"] and "berechnet" in DATEN["audit_flag"]
    for r in _suche("Die Förderschulquote in Österreich ist eine der höchsten in Europa"):
        assert r["year"] == "2022/2023" and r["source"] == DATEN["source_label"]
        assert "2018" not in r["display_value"] + r["description"]


# Kinder mit SPF 2023/24, Statistik Austria (Tabelle vom 3.12.2024, Klassentypen
# berichtigt am 30.5.2025): Volksschule, Mittelschule, Polytechnische, Sonderschule.
SPF_NACH_LEHRPLAN = (5524, 8374, 801, 15050)
SPF_NACH_KLASSE = (7256, 10437, 967, 11089)


def test_hinweis_warnt_vor_dem_schuljahr_2023_24():
    """Der Hinweis riet, beim nächsten Bericht „dieselben Tabellen" zu übernehmen.

    Für 2023/2024 käme so ein Fehler herein: EASIE nimmt bei Österreich die
    Gesamtzahl nach Klasse und die Regelschule nach Lehrplan (geprüft 26.12.2026).
    """
    flag = DATEN["audit_flag"]
    assert "dieselben Tabellen übernehmen" not in flag
    assert "2023/2024 NICHT übernehmen" in flag

    vs, ms, pts, sonder = SPF_NACH_KLASSE
    assert sum(SPF_NACH_LEHRPLAN) == sum(SPF_NACH_KLASSE) == 29749
    # Die Meldung an EASIE: (mit Förderbescheid, an Regelschulen) je Stufe.
    gemeldet = ((vs, 5524), (ms + sonder, 8374), (pts, 801))
    assert gemeldet[1][0] == 21526
    separat = sum(alle - regel for alle, regel in gemeldet)
    assert separat == SPF_NACH_LEHRPLAN[3]

    def tausend(n):
        return f"{n:,}".replace(",", ".")

    def prozent(anteil):
        return f"{100 * anteil:.1f} %".replace(".", ",")

    for zahl in (tausend(separat), tausend(sonder), tausend(separat - sonder),
                 prozent(8374 / 21526), prozent(1 - sonder / 29749)):
        assert zahl in flag, f"{zahl} fehlt im Hinweis"


def test_oesterreich_traegt_nicht_die_fehlerhaften_werte_2023_24():
    """Mit 2023/2024 wären es 23,87 % (Primarstufe) und 61,10 % (Sekundarstufe I)."""
    at = LAENDER["AUT"]
    assert at["primarstufe"]["outside_mainstream_pct"] > 35
    assert at["sekundarstufe_1"]["outside_mainstream_pct"] < 50


# Live-Probe zu #338 (25.12.2026): Auf „Anteil der Kinder mit SPF in Österreich,
# die in eine Sonderschule gehen" nannte das Verdict EASIE 2022/2023 (46,6 %
# Primarstufe), obwohl die Schulstatistik 2025/26 (36,6 %) danebenstand.

def _hat_schulstatistik(claim):
    treffer = asyncio.run(iqs_bildung.search_iqs_bildung(
        {"claim": claim, "original_claim": claim}))["results"]
    return any("36,6 %" in r["display_value"] for r in treffer)


@pytest.mark.parametrize("claim", [
    "Wie hoch ist der Anteil der Kinder mit SPF in Österreich, die in eine Sonderschule gehen?",
    "SPF-Quote Österreich",
    "Inklusions-Quote Schule Österreich",
    "Welcher Anteil der Kinder mit Förderbedarf besucht in Österreich die Sonderschule?",
    "Inklusionsquote in der Steiermark, Österreich",
    "Sonderschulquote Österreich",
    "Sonderschüler in Österreich",
    "Wie viele Sonderschüler gibt es in Österreich?",
])
def test_reine_oesterreich_frage_bekommt_nur_die_schulstatistik(claim):
    assert _hat_schulstatistik(claim)
    assert _suche(claim) == []


@pytest.mark.parametrize("claim", [
    "Inklusionsquote Österreich und Deutschland",             # anderes Land
    "Inklusionsquote Österreich und USA",                     # Land ohne EASIE-Daten
    "Inklusionsquote Österreich im EU-Vergleich",
    "Österreich hat eine der niedrigsten Inklusionsquoten",   # Rang
    "Laut EASIE liegt die Inklusionsquote in Österreich niedrig",
    "Inklusionsquote in Österreichs Volksschulen",            # Schulstufe
    "In Österreich werden 53 Prozent der Kinder mit SPF inklusiv beschult",  # EASIE-Zahl
    "Inklusionsquote Österreich 2022/23",
    "In Österreich gehen viele Kinder in die Sonderschule",   # Schulstatistik greift nicht
    "In Österreich gibt es immer mehr Sonderschüler",         # ebenso
])
def test_easie_bleibt_wenn_die_schulstatistik_nicht_reicht(claim):
    assert any(r["country"] == "AT" for r in _suche(claim))


# „Sonderschulquote" und „Sonderschüler" kannte der Trigger nicht: Ein Claim
# über „eine der höchsten Sonderschulquoten in Europa" bekam keinen Vergleich.

@pytest.mark.parametrize("claim, land", [
    ("Österreich hat eine der höchsten Sonderschulquoten in Europa", "Österreich"),
    ("Sonderschulquote Österreich im EU-Vergleich", "Österreich"),
    ("Österreich hat die meisten Sonderschüler Europas", "Österreich"),
    ("Deutschland hat die meisten Förderschüler in Europa", "Deutschland"),
])
def test_sonderschul_rang_zaehlt_die_sonderschule(claim, land):
    """Die Rangliste nach Inklusionsquote waere hier die falsche Groesse."""
    treffer = _suche(claim)
    assert not any(r["indicator"] == "easie_inclusive_ranking" for r in treffer)
    rang = [r for r in treffer if r["indicator"] == "easie_separate_ranking"]
    assert len(rang) == 1 and rang[0]["display_value"].startswith(land)


@pytest.mark.parametrize("claim, laender", [
    ("Deutschland hat mehr Sonderschüler als Italien", {"DE", "IT"}),
    ("Sonderschülerinnen und Sonderschüler in Österreich und Deutschland", {"AT", "DE"}),
    ("Sonderschueler in Deutschland", {"DE"}),
    ("Sonderschulanteil Österreich im Vergleich mit Schweden", {"AT", "SE"}),
])
def test_sonderschueler_bekommen_die_genannten_laender(claim, laender):
    assert laender <= {r["country"] for r in _suche(claim)}


@pytest.mark.parametrize("claim", [
    "Einstein war Sonderschüler",
    "Mein Nachbar ist ein Sonderschüler",
    "Ein Sonderschüler aus Wien wurde Millionär",
    "Deutschland macht Sonderschulden für die Bundeswehr",
    "In den USA gibt es viele Sonderschüler",
])
def test_sonderschueler_ohne_land_mit_daten_bekommen_nichts(claim):
    assert _suche(claim) == []


# Prod, 26.12.2026: „In Deutschland gehen mehr Kinder in die Sonderschule als in
# Italien" bekam ``false``, und derselbe Satz nannte 2,9 % gegen 0,03 %. Die
# Karte stellte die gegenläufige Inklusionsquote voran (49,7 % gegen 99,4 %).

@pytest.mark.parametrize("claim", [
    "In Deutschland gehen mehr Kinder in die Sonderschule als in Italien",
    "Deutschland hat mehr Sonderschüler als Italien",
    "Italien hat mehr Förderschulen als Deutschland",
])
def test_sonderschul_frage_nennt_zuerst_den_sonderschul_anteil(claim):
    de, it = _karte(claim, "DE"), _karte(claim, "IT")
    assert de["display_value"].startswith(
        "DE, Primarstufe 2022/2023: 2,9% aller Kinder lernen außerhalb der "
        "Regelschule — im Vergleich: IT 0,03% aller Kinder.")
    assert it["display_value"].startswith("IT, Primarstufe 2022/2023: 0,03% aller Kinder")
    assert de["description"].startswith("Sekundarstufe I 2022/2023: 3,1% aller Kinder")
    for karte, kopf in ((de, "2,9%"), (it, "0,03%")):
        assert f": {kopf} aller Kinder außerhalb der Regelschule" in karte["indicator_name"]
        assert karte["value"] == LAENDER[
            "DEU" if karte is de else "ITA"]["primarstufe"]["outside_mainstream_all_pupils_pct"]


@pytest.mark.parametrize("claim", [
    "In Deutschland ist die Inklusionsquote höher als in Italien",
    "Italien hat eine höhere Inklusionsquote als Deutschland, weil es keine Sonderschulen gibt",
])
def test_inklusions_frage_behaelt_die_inklusionsquote_vorn(claim):
    """Sonst träfe dieselbe Verwechslung die andere Richtung."""
    assert _karte(claim, "DE")["display_value"].startswith("DE, Primarstufe 2022/2023: 49,7%")


@pytest.mark.parametrize("iso", sorted(BERICHT))
def test_sonderschul_anteil_trennt_zaehler_und_bezugsgroesse(iso):
    """„2,9% aller Kinder lernen mit Förderbescheid außerhalb der Regelschule"
    wurde zu „2,9 % aller Kinder mit Förderbescheid". Wer gezählt wird, steht
    jetzt in einem eigenen Satz."""
    name = re.sub(r" \(.*", "", LAENDER[iso]["country_name"])
    treffer = _suche(f"Die Sonderschulquote in {name} ist eine der höchsten in Europa")
    assert treffer
    for r in treffer:
        assert "mit Förderbescheid außerhalb" not in r["display_value"] + r["description"]
        assert "Gezählt sind Kinder mit Förderbescheid" in r["description"]


def test_sonderschul_karte_passt_mit_vier_laendern_ins_budget():
    for iso, land in LAENDER.items():
        for refs in combinations([i for i in ("DEU", "ITA", "CHE", "FRA", "HRV") if i != iso], 4):
            text = easie._build_country_result(
                iso, land, list(refs), LAENDER, DATEN, True)["display_value"]
            assert len(text) <= 400, (len(text), text)


# Prod, 26.12.2026: „In der Volksschule lernt in Österreich fast die Hälfte der
# Kinder mit Förderbedarf in einer Sonderschule" bekam ``false``, obwohl EASIE
# 46,6 % ausweist. Die Karte begann mit „1,6% aller Kinder". Mit den 46,6 %
# vorn war das Urteil in 9 von 9 Läufen richtig, sonst in keinem.

@pytest.mark.parametrize("claim", [
    "In der Volksschule lernt in Österreich fast die Hälfte der Kinder mit Förderbedarf in einer Sonderschule",
    "In Österreichs Volksschulen gehen drei Viertel der Kinder mit SPF in die Sonderschule",
    "In Österreich gehen viele Kinder mit sonderpädagogischem Förderbedarf in die Sonderschule",
    "In Österreich gehen viele Kinder mit Foerderbescheid in die Sonderschule",
    "In Österreich gehen viele SPF-Kinder in die Sonderschule",
])
def test_frage_nach_kindern_mit_foerderbedarf_nennt_deren_anteil_zuerst(claim):
    karte = _karte(claim, "AT")
    assert karte["display_value"].startswith(
        "AT, Primarstufe 2022/2023: 46,6% der Kinder mit Förderbescheid lernen "
        "außerhalb der Regelschule. 53,4% der Kinder mit Förderbescheid")
    assert ": 46,6% der Kinder mit Förderbescheid außerhalb der Regelschule" in karte["indicator_name"]
    assert karte["description"].startswith("Sekundarstufe I 2022/2023: 33,7% der Kinder mit Förderbescheid")
    assert karte["value"] == 46.6
    assert "geteilt wird durch alle Kinder" not in karte["description"]


def test_foerderbedarf_vergleich_nennt_ueberall_dieselbe_groesse():
    """46,6 % der Kinder mit Förderbescheid neben 1,4 % aller Kinder läse sich
    wie ein Vergleich. Durchschnitt und Rangliste ziehen deshalb mit."""
    treffer = {r["indicator"]: r for r in _suche(
        "Im EU-Vergleich besuchen in Österreich besonders viele Kinder mit Förderbedarf eine Sonderschule")}
    assert treffer["easie_inclusive_enrolment"]["value"] == 46.6
    assert treffer["easie_eu_average"]["value"] == 23.33
    assert ": 23,3% der Kinder mit Förderbescheid lernen" in treffer["easie_eu_average"]["display_value"]
    rang = treffer["easie_separate_ranking"]["display_value"]
    assert rang.startswith("Österreich 46,6% der Kinder mit Förderbescheid, Rang 4 von 22.")
    assert "aller Kinder" not in rang


@pytest.mark.parametrize("claim, anfang", [
    # Deutschland und Italien weisen den Anteil nicht aus.
    ("In Deutschland gehen mehr Kinder mit Förderbedarf in die Sonderschule als in Italien",
     "DE, Primarstufe 2022/2023: 2,9% aller Kinder"),
    ("In Österreich gehen mehr Kinder mit Förderbedarf in die Sonderschule als in Deutschland",
     "AT, Primarstufe 2022/2023: 1,6% aller Kinder"),
    # Hier geht es nicht um die Kinder mit Förderbedarf.
    ("In Österreich gehen viele Kinder in die Sonderschule",
     "AT, Primarstufe 2022/2023: 1,6% aller Kinder"),
    ("In Österreich brauchen Sonderschulen mehr Geld, der Förderbedarf steigt",
     "AT, Primarstufe 2022/2023: 1,6% aller Kinder"),
    # Nennt der Claim die Inklusion, bleibt deren Quote vorn.
    ("In Österreichs Volksschulen werden Kinder mit Förderbedarf meist inklusiv und nicht in der Sonderschule beschult",
     "AT, Primarstufe 2022/2023: 53,4% der Kinder mit Förderbescheid inklusiv beschult"),
])
def test_karte_bleibt_wo_der_anteil_fehlt_oder_nicht_gefragt_ist(claim, anfang):
    land = anfang[:2]
    assert _karte(claim, land)["display_value"].startswith(anfang)


def test_foerderbedarf_karte_nennt_jede_bezugsgroesse_und_passt_ins_budget():
    mit_wert = [i for i in LAENDER
                if LAENDER[i]["primarstufe"]["outside_mainstream_pct"] is not None]
    assert len(mit_wert) == 22
    for iso in mit_wert:
        for refs in combinations([i for i in ("LUX", "CHE", "BEL", "AUT", "FRA") if i != iso], 4):
            text = easie._build_country_result(
                iso, LAENDER[iso], list(refs), LAENDER, DATEN, True, True)["display_value"]
            assert len(text) <= 400, (len(text), text)
            assert "None" not in text and ".." not in text
            for satz in re.split(r"(?<=[a-z)])\. ", text.split(": ", 1)[1]):
                assert "der Kinder mit Förderbescheid" in satz or "aller Kinder" in satz, satz


# „In der Mittelschule besucht in Österreich ein Drittel der Kinder mit
# Förderbedarf eine Sonderschule" bekam ``mostly_false`` (3 von 3, 26.12.2026):
# Die Karte begann mit 46,6 % der Primarstufe, die gefragten 33,7 % standen
# nur in der Beschreibung.

@pytest.mark.parametrize("claim, land, anfang, danach", [
    ("In der Mittelschule besucht in Österreich ein Drittel der Kinder mit Förderbedarf eine Sonderschule",
     "AT", "33,7% der Kinder mit Förderbescheid lernen", "46,6% der Kinder mit Förderbescheid"),
    ("In der Schweiz besucht in der Sekundarstufe mehr als die Hälfte der Kinder mit Förderbedarf eine Sonderschule",
     "CH", "59,2% der Kinder mit Förderbescheid lernen", "49,4% der Kinder mit Förderbescheid"),
    ("In der Sekundarstufe I gehen in Deutschland mehr Kinder in die Sonderschule als in Italien",
     "DE", "3,1% aller Kinder lernen außerhalb der Regelschule — im Vergleich: IT 0,01% aller Kinder.",
     "2,9% aller Kinder"),
    ("An Hauptschulen in Deutschland ist die Inklusionsquote niedrig",
     "DE", "53,7% (berechnet", "49,7% (berechnet"),
])
def test_frage_zur_mittelschule_beginnt_mit_der_sekundarstufe(claim, land, anfang, danach):
    karte = _karte(claim, land)
    assert karte["display_value"].startswith(f"{land}, Sekundarstufe I 2022/2023: {anfang}")
    assert karte["indicator_name"].endswith("(Sekundarstufe I)")
    assert karte["description"].startswith(f"Primarstufe 2022/2023: {danach}")
    assert easie._fmt_pct(karte["value"]) in (None, anfang.split()[0])


# Kein Beleg nannte das Wort „Unterstufe". Zu „nur ein Drittel" erklärte das
# Modell sie in 12 von 12 Antworten als Volksschule oder als „Volksschule +
# Sekundarstufe I" (26.12.2026).

@pytest.mark.parametrize("claim, anfang", [
    ("In der Unterstufe werden in Österreich zwei Drittel der Kinder mit Förderbedarf inklusiv unterrichtet",
     "66,3% der Kinder mit Förderbescheid inklusiv"),
    ("In der Unterstufe wird in Österreich nur ein Drittel der Kinder mit Förderbedarf inklusiv unterrichtet",
     "66,3% der Kinder mit Förderbescheid inklusiv"),
    ("In der Unterstufe besucht in Österreich ein Drittel der Kinder mit Förderbedarf eine Sonderschule",
     "33,7% der Kinder mit Förderbescheid lernen"),
])
def test_frage_zur_unterstufe_nennt_das_wort_an_der_zahl(claim, anfang):
    karte = _karte(claim, "AT")
    assert karte["display_value"].startswith(f"AT, Sekundarstufe I (Unterstufe) 2022/2023: {anfang}")
    assert karte["indicator_name"].endswith("(Sekundarstufe I)")
    assert karte["description"].startswith("Primarstufe 2022/2023:")


@pytest.mark.parametrize("claim, land, stufe", [
    ("In der Mittelschule besucht in Österreich ein Drittel der Kinder mit Förderbedarf eine Sonderschule",
     "AT", "Sekundarstufe I"),
    ("In Volksschule und Unterstufe gehen in Österreich viele Kinder mit Förderbedarf in die Sonderschule",
     "AT", "Primarstufe"),
    # In Deutschland sind das meist die Klassen 5 bis 7, nicht die ganze Sekundarstufe I.
    ("In der Unterstufe gehen in Deutschland viele Kinder in die Sonderschule", "DE", "Sekundarstufe I"),
    ("In der Unterstufe gehen in Österreich mehr Kinder in die Sonderschule als in Deutschland",
     "DE", "Sekundarstufe I"),
    # Mit der Schweiz im Claim ist unklar, welche Klassen gemeint sind.
    ("In der Unterstufe gehen in Österreich mehr Kinder in die Sonderschule als in der Schweiz",
     "AT", "Primarstufe"),
])
def test_zusatz_unterstufe_nur_wo_er_stimmt(claim, land, stufe):
    karte = _karte(claim, land)
    assert karte["display_value"].startswith(f"{land}, {stufe} 2022/2023:")
    assert "Unterstufe" not in karte["display_value"]


def test_unterstufe_mit_vier_vergleichslaendern_bleibt_unter_der_kuerzung():
    karte = _karte("In der Unterstufe werden in Österreich mehr Kinder mit Förderbedarf inklusiv "
                   "unterrichtet als in Deutschland, Italien, Portugal, Slowenien", "AT")
    assert "(Unterstufe)" in karte["display_value"] and karte["display_value"].count("%") >= 8
    assert len(karte["display_value"]) <= 400


_ZAEHLT_ANDERS = "Österreich zählt jedes Kind mit Förderbescheid in einer Regelklasse als inklusiv beschult"
_DEFINITION = "mindestens 80 % der Schulwoche"


@pytest.mark.parametrize("claim", [
    "In der Unterstufe werden in Österreich zwei Drittel der Kinder mit Förderbedarf inklusiv unterrichtet",
    "In der Unterstufe wird in Österreich nur ein Drittel der Kinder mit Förderbedarf inklusiv unterrichtet",
    "Sitzen in der AHS-Unterstufe in Österreich eh die meisten Kinder mit Förderbedarf in inklusiven Klassen?",
])
def test_unterstufe_nennt_die_oesterreichische_zaehlweise_auch_nach_der_kuerzung(claim):
    """Nach der Kürzung blieb „mindestens 80 % der Schulwoche" stehen, und das
    Modell zitierte es in 47 von 48 Antworten, obwohl Österreich das nicht misst."""
    from services.synthesizer import _claim_centered_truncate, _prompt_claim_terms
    text = _karte(claim, "AT")["description"]
    assert _DEFINITION not in text
    gekuerzt = _claim_centered_truncate(text, _prompt_claim_terms({"original_claim": claim}, claim), 400)
    assert _ZAEHLT_ANDERS in gekuerzt and "misst es nicht" in gekuerzt


@pytest.mark.parametrize("claim, land", [
    # Ohne „Unterstufe" schrieb das Modell die Zählweise der EASIE-Methodik zu (3 von 6).
    ("In Österreich wird mehr als die Hälfte der Kinder mit Förderbedarf inklusiv unterrichtet", "AT"),
    ("In der Unterstufe besucht in Österreich ein Drittel der Kinder mit Förderbedarf eine Sonderschule", "AT"),
    ("In der Unterstufe werden in Österreich mehr Kinder mit Förderbedarf inklusiv unterrichtet als in der Schweiz", "AT"),
    ("In der Unterstufe werden in Deutschland viele Kinder mit Förderbedarf inklusiv unterrichtet", "DE"),
])
def test_andere_karten_behalten_hinweis_und_definition(claim, land):
    text = _karte(claim, land)["description"]
    assert _DEFINITION in text and _ZAEHLT_ANDERS not in text
    if land == "AT":
        assert "Länder-Hinweis: Österreich misst die 80-%-Schwelle nicht." in text


def _spf_titel(claim):
    r = asyncio.run(iqs_bildung.search_iqs_bildung({"claim": claim, "original_claim": claim}))["results"]
    treffer = [x for x in r if x["indicator_name"].startswith("AT-SPF-Bestand")]
    assert len(treffer) == 1, claim
    assert treffer[0]["display_value"].startswith(treffer[0]["indicator_name"] + ". ")
    return treffer[0]["indicator_name"]


@pytest.mark.parametrize("claim", [
    "Inklusions-Anteil in der Unterstufe in Österreich",
    "Wie hoch ist in der Unterstufe in Österreich der Anteil der Sonderschüler?",
])
def test_schulstatistik_sagt_dass_sie_nicht_fuer_die_unterstufe_allein_gilt(claim):
    """Die 63,4 % aller Pflichtschulen standen in 4 von 12 Antworten als Wert der
    Unterstufe da. Im Titel, weil der Prompt andere Felder kürzt."""
    titel = _spf_titel(claim)
    assert titel.endswith("; gilt für alle Pflichtschulen zusammen, nicht für die Unterstufe allein")
    assert "21.027 (63,4 %)" in titel and len(titel) <= 400


@pytest.mark.parametrize("claim", [
    "SPF-Quote Österreich",
    "Inklusions-Anteil in der Volksschule in Österreich",
    "Inklusions-Anteil in der Mittelschule in Österreich",
])
def test_schulstatistik_bleibt_ohne_das_wort_unterstufe_wie_sie_war(claim):
    assert _spf_titel(claim).endswith("integriert unterrichtet (Statistik Austria)")


# --------------------------------------------------------------------------
# AHS und Gymnasium
# --------------------------------------------------------------------------
# EASIE fasst Mittelschule, AHS-Unterstufe und Sonderschule zusammen, die
# Schulstatistik zählt die AHS gar nicht mit. Kein Beleg sagte das: 24 von 24
# Antworten zu fünf AHS-Fragen bekamen ein falsches Urteil (26.12.2026).

_AHS_KAUM = "In der AHS-Unterstufe gibt es in Österreich kaum Kinder mit Förderbedarf"
_AHS_DRITTEL = "In der AHS-Unterstufe besucht in Österreich ein Drittel der Kinder mit Förderbedarf eine Sonderschule"
_AHS_66 = "In der AHS-Unterstufe werden in Österreich rund 66 Prozent der Kinder mit Förderbedarf inklusiv unterrichtet"
_GYM_KAUM = "An Gymnasien in Österreich gibt es kaum Kinder mit Förderbedarf"


def _iqs(claim):
    return asyncio.run(iqs_bildung.search_iqs_bildung({"claim": claim, "original_claim": claim}))["results"]


def _ahs_fakt(claim):
    return [r for r in _iqs(claim) if r["topic"] == "spf_ahs_unterstufe_at_konsens"]


@pytest.mark.parametrize("claim, anfang", [
    (_AHS_KAUM, "66,3%"), (_AHS_DRITTEL, "33,7%"), (_AHS_66, "66,3%"), (_GYM_KAUM, "66,3%"),
    ("Gibt es in der AHS überhaupt Kinder mit SPF?", "66,3%"),     # AHS ohne Land = Österreich
])
def test_ahs_frage_sagt_dass_easie_keinen_eigenen_wert_hat(claim, anfang):
    assert len(_suche(claim)) == 1
    karte = _karte(claim, "AT")
    assert karte["display_value"].startswith(
        f"AT, Sekundarstufe I (Mittelschule, AHS und Sonderschule zusammen) 2022/2023: {anfang}")
    assert len(karte["display_value"]) <= 400
    # Der Titel wird im Prompt nie gekürzt. Bei 200 Zeichen schneidet easie.py ab.
    assert karte["indicator_name"].endswith(
        "(Sekundarstufe I: Mittelschule, AHS-Unterstufe und Sonderschule zusammen, "
        "kein eigener Wert für die AHS)")


@pytest.mark.parametrize("claim, land, anfang", [
    ("In der AHS-Oberstufe gibt es in Österreich kaum Kinder mit Förderbedarf", "AT", "Primarstufe 2022"),
    ("An Gymnasien in Deutschland gibt es kaum Kinder mit Förderbedarf", "DE", "Primarstufe 2022"),
    ("In der Unterstufe besucht in Österreich ein Drittel der Kinder mit Förderbedarf eine Sonderschule",
     "AT", "Sekundarstufe I (Unterstufe) 2022"),
    ("In der Mittelschule besucht in Österreich ein Drittel der Kinder mit Förderbedarf eine Sonderschule",
     "AT", "Sekundarstufe I 2022"),
])
def test_zusatz_fuer_die_ahs_nur_bei_der_ahs(claim, land, anfang):
    karte = _karte(claim, land)
    assert karte["display_value"].startswith(f"{land}, {anfang}")
    assert "AHS" not in karte["display_value"] + karte["indicator_name"]


@pytest.mark.parametrize("claim", [
    _AHS_KAUM, _AHS_DRITTEL, _AHS_66, _GYM_KAUM,
    "Im Gymnasium sitzen in Österreich fast keine SPF-Kinder",
    "Darf mein Kind mit SPF in die AHS gehen?",
])
def test_ahs_frage_bekommt_den_fakt_aus_dem_bildungsbericht_ungekuerzt(claim):
    from services.synthesizer import _claim_centered_truncate, _prompt_claim_terms
    fakt, = _ahs_fakt(claim)
    assert fakt["_matched_exact"] is True
    # Die Zahl steht im Titel, den der Prompt nie kürzt: Bei „Gymnasien" fiel
    # der Kernsatz sonst der Kürzung zum Opfer.
    assert "sehr selten. Nur 528 von 15.840" in fakt["indicator_name"] and len(fakt["indicator_name"]) <= 400
    text = fakt["display_value"]
    assert "gelten nicht für die AHS" in text and "weist keine Quelle aus" in text
    assert _claim_centered_truncate(text, _prompt_claim_terms({"original_claim": claim}, claim), 1200) == text


def test_ahs_fakt_steht_vor_der_schulstatistik():
    """Nur das erste Ergebnis einer Quelle bekommt das volle Budget."""
    assert [r["topic"] for r in _iqs(_AHS_66)] == ["spf_ahs_unterstufe_at_konsens", "spf_bestand_at_konsens"]


@pytest.mark.parametrize("claim", [
    # § 8 Abs. 3a Schulpflichtgesetz: Diese Kinder verlieren an der AHS den Bescheid.
    "An der AHS gibt es in Österreich kaum Kinder mit Behinderung",
    "An Gymnasien in Deutschland gibt es kaum Kinder mit Förderbedarf",
    "In der Mittelschule haben in Österreich viele Kinder Förderbedarf",
    "Die AHS kostet in Österreich inklusive Nachmittagsbetreuung mehr als früher",
    "In der AHS-Unterstufe sind in Österreich so viele Kinder wie noch nie",
])
def test_ahs_fakt_nur_bei_fragen_zum_foerderbedarf_an_der_ahs(claim):
    assert _ahs_fakt(claim) == []


def test_ahs_fakt_rechnet_mit_den_zahlen_der_quellen():
    """Bildungsbericht 2024, Abb. C3.2.a, 2022/23, Schulstufen 5 bis 8: Sonderschule,
    Volks-/Mittel-/Polytechnische Schule und „sonstiger Primärschultyp" (AHS und
    Statutschulen); Statistik Austria, Zeitreihe vom 16.12.2026."""
    sonstige = 142 + 115 + 140 + 131
    titel, text = (_ahs_fakt(_AHS_KAUM)[0][k] for k in ("indicator_name", "display_value"))
    assert 5_328 + 9_984 + sonstige == 15_840
    assert f"Nur {sonstige} von 15.840 Schüler:innen mit" in titel and "an AHS und sonstigen Schulen" in titel
    assert round(sonstige / 119_776 * 100, 1) == 0.4
    assert "gemessen an den 119.776 Schüler:innen der AHS-Unterstufe sind das rund 0,4 %" in titel
    assert round(LAENDER["AUT"]["sekundarstufe_1"]["identified_sen_rate_pct"], 1) == 4.3
    assert "In der gesamten Sekundarstufe I haben 4,3 % der Kinder einen SPF-Bescheid" in text


def test_schulstatistik_sagt_dass_die_ahs_nicht_mitgezaehlt_ist():
    titel = _spf_titel(_AHS_66)
    assert titel.endswith("; gilt nur für Pflichtschulen, die AHS ist nicht mitgezählt") and len(titel) <= 400


def test_ahs_fakt_kommt_nie_ueber_den_modell_rueckfall(monkeypatch):
    """Er soll auch keinem anderen Fakt einen der drei Plätze nehmen."""
    from services import _topic_match
    gesehen = []
    monkeypatch.setattr(_topic_match, "_backup_best_matches",
                        lambda claim, paare, **k: gesehen.extend(f["topic"] for f, _ in paare) or [])
    assert _iqs("In der Unterstufe haben in Österreich viele Kinder Förderbedarf") == []
    assert "spf_bestand_at_konsens" in gesehen and "spf_ahs_unterstufe_at_konsens" not in gesehen


def test_mittelschul_vergleich_nennt_ueberall_dieselbe_stufe():
    treffer = {r["indicator"]: r for r in _suche(
        "Im EU-Vergleich besuchen in Österreichs Mittelschulen viele Kinder mit Förderbedarf eine Sonderschule")}
    rang = treffer["easie_separate_ranking"]
    assert rang["indicator_name"].endswith("Rangliste Sekundarstufe I: außerhalb der Regelschule")
    assert rang["display_value"].startswith("Österreich 33,7% der Kinder mit Förderbescheid, Rang 5 von 22.")
    mittel = treffer["easie_eu_average"]
    assert mittel["value"] == 22.89 and "Sekundarstufe I 2022/2023: 22,9%" in mittel["display_value"]
    assert mittel["description"].startswith("Primarstufe 2022/2023: 23,3%")
    for r in treffer.values():
        assert "Primarstufe" not in r["indicator_name"] + r["display_value"]


@pytest.mark.parametrize("claim, land", [
    ("In der Volksschule besucht in Österreich fast die Hälfte der Kinder mit Förderbedarf eine Sonderschule", "AT"),
    ("In Österreich gehen viele Kinder mit Förderbedarf in die Sonderschule", "AT"),
    ("In der Volksschule gehen in Österreich mehr Kinder mit Förderbedarf in die Sonderschule als in der Mittelschule", "AT"),
    ("In der Sekundarstufe II gibt es in Österreich kaum Kinder mit Förderbedarf", "AT"),
    ("Viele Sonderschüler in Deutschland bleiben ohne Hauptschulabschluss", "DE"),
    # Schweizer Wortgebrauch: Mittelschule = Gymnasium, Unterstufe = 1. bis 3. Klasse
    ("An Mittelschulen in der Schweiz gibt es kaum Kinder mit Förderbedarf", "CH"),
    ("In der Unterstufe werden in der Schweiz viele Kinder mit Förderbedarf inklusiv beschult", "CH"),
])
def test_ohne_klare_frage_zur_sekundarstufe_bleibt_die_primarstufe_vorn(claim, land):
    assert _karte(claim, land)["display_value"].startswith(f"{land}, Primarstufe 2022/2023:")


def test_sekundarstufe_hat_dieselben_luecken_wie_die_primarstufe():
    """Sonst stünde auf der umgestellten Karte „None aller Kinder"."""
    for iso, land in LAENDER.items():
        for feld in ("outside_mainstream_pct", "outside_mainstream_all_pupils_pct",
                     "inclusive_enrolment_pct", "inclusive_enrolment_berechnet_pct"):
            assert ((land["primarstufe"].get(feld) is None)
                    == (land["sekundarstufe_1"].get(feld) is None)), (iso, feld)


@pytest.mark.parametrize("sonderschule, mit_bedarf", [(False, False), (True, False), (True, True)])
def test_sekundarstufen_karte_passt_mit_vier_laendern_ins_budget(sonderschule, mit_bedarf):
    for iso, land in LAENDER.items():
        if mit_bedarf and land["sekundarstufe_1"]["outside_mainstream_pct"] is None:
            continue
        for refs in combinations([i for i in ("LUX", "CHE", "BEL", "AUT", "FRA") if i != iso], 4):
            text = easie._build_country_result(
                iso, land, list(refs), LAENDER, DATEN, sonderschule, mit_bedarf,
                ("sekundarstufe_1", "primarstufe"))["display_value"]
            assert "None" not in text
            assert len(text) <= 400, (len(text), text)


# --------------------------------------------------------------------------
# Ohne Land im Claim
# --------------------------------------------------------------------------

# Prod, 26.12.2026: „Nur jedes zehnte Kind mit Förderbedarf besucht eine
# Sonderschule" bekam ``mostly_true``. Die Karte nannte zuerst die 70,2 %
# Inklusionsquote, die gefragten 23,3 % fehlten. Mit ihnen vorn war das Urteil in
# 3 von 3 Läufen richtig, vorher in keinem.

@pytest.mark.parametrize("claim, stufe, zahl, danach, feld", [
    ("Nur jedes zehnte Kind mit Förderbedarf besucht eine Sonderschule",
     "Primarstufe", "23,3% der Kinder mit Förderbescheid lernen außerhalb der Regelschule",
     "Sekundarstufe I 2022/2023: 22,9% der Kinder mit Förderbescheid außerhalb der Regelschule",
     "outside_mainstream_pct"),
    ("Wie viele SPF-Kinder gehen in die Förderschule?",
     "Primarstufe", "23,3% der Kinder mit Förderbescheid lernen außerhalb der Regelschule",
     "Sekundarstufe I 2022/2023: 22,9% der Kinder mit Förderbescheid außerhalb der Regelschule",
     "outside_mainstream_pct"),
    ("Zwei von hundert Kindern gehen in eine Sonderschule",
     "Primarstufe", "1,4% aller Kinder lernen außerhalb der Regelschule",
     "Sekundarstufe I 2022/2023: 1,9% aller Kinder außerhalb der Regelschule",
     "outside_mainstream_all_pupils_pct"),
    ("In der Mittelschule besucht fast die Hälfte der Kinder mit Förderbedarf eine Sonderschule",
     "Sekundarstufe I", "22,9% der Kinder mit Förderbescheid lernen außerhalb der Regelschule",
     "Primarstufe 2022/2023: 23,3% der Kinder mit Förderbescheid außerhalb der Regelschule",
     "outside_mainstream_pct"),
    ("In der Mittelschule werden die meisten Kinder mit Förderbedarf inklusiv unterrichtet",
     "Sekundarstufe I", "61,9% der Kinder mit Förderbescheid inklusiv beschult",
     "Primarstufe 2022/2023: 70,2% inklusiv beschult",
     "inclusive_enrolment_pct"),
    # Gegenprobe: Hier war die Karte schon richtig und bleibt, wie sie war.
    ("Die meisten Kinder mit Förderbedarf werden inklusiv unterrichtet",
     "Primarstufe", "70,2% der Kinder mit Förderbescheid inklusiv beschult",
     "Sekundarstufe I 2022/2023: 61,9% inklusiv beschult",
     "inclusive_enrolment_pct"),
])
def test_ohne_land_antwortet_der_durchschnitt_auf_die_frage(claim, stufe, zahl, danach, feld):
    karte, = _suche(claim)
    assert karte["indicator"] == "easie_eu_average"
    assert karte["display_value"].startswith(
        f"Durchschnitt der EASIE-Länder, {stufe} 2022/2023: {zahl}")
    assert karte["indicator_name"].endswith(f"({stufe})")
    assert karte["description"].startswith(danach)
    schluessel = "primarstufe" if stufe == "Primarstufe" else "sekundarstufe_1"
    assert karte["value"] == DATEN["eu_average"][schluessel][feld]["wert"]
    assert len(karte["display_value"]) <= 400


@pytest.mark.parametrize("claim", [
    "{}nur jedes zehnte Kind mit Förderbedarf besucht eine Sonderschule",
    "{}zwei von hundert Kindern gehen in eine Sonderschule",
    "{}die Inklusionsquote steigt",
])
def test_ohne_land_dieselbe_karte_wie_fuer_europa(claim):
    """Beide Fragen beantwortet der Durchschnitt. Der Zusatz „in Europa" darf
    nicht entscheiden, ob er zur Frage passt."""
    assert _suche(claim.format("")) == _suche(claim.format("In Europa: "))


def test_ahs_ohne_land_bleibt_oesterreich():
    """Die AHS gibt es nur hier. Daran ändert der Durchschnitt nichts."""
    laender = [r["country"] for r in _suche(
        "Kinder mit Förderbedarf besuchen selten die AHS und oft die Sonderschule")]
    assert laender == ["AT"]


def test_schweiz_hinweis_sagt_wofuer_die_schwelle_gilt():
    """„ab 50 % statt ab 80 %" ließ offen, was ab dort zählt. Quelle: European
    Agency, Schweiz, „Placement in a mainstream group/class implies over 50% of
    the time" (26.12.2026)."""
    note = LAENDER["CHE"]["note"]
    satz = next(t for t in note.split(". ") if "80 %" in t)
    assert "inklusiv beschult" in satz and "Regelklasse" in satz
    assert "statt ab 80 %" not in note


def test_auswahl_kommt_ohne_modell_aus(monkeypatch):
    """Der Seitenblick auf die Schulstatistik nimmt nur exakte Treffer."""
    from services import _topic_match
    def verboten(*a, **k):
        raise AssertionError("Modell-Rueckfall aufgerufen")
    monkeypatch.setattr(_topic_match, "_backup_best_matches", verboten)
    assert iqs_bildung.spf_bestand_trifft("SPF-Quote Österreich")
    assert not iqs_bildung.spf_bestand_trifft("Die Erde ist eine Scheibe")
