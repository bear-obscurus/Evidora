"""Zahlen aus der Zahlen-Treue-Messung vom 22.12.2026 stimmen mit ihren Quellen.

Die Messung verglich Verdicts mit Belegen. Dabei fielen Belege auf, die selbst
falsch waren; das Modell gab sie getreu weiter. Quellen je Fakt:

  SPF          Statistik Austria, Schulstatistik 2025/26, Tabelle 3 (16.12.2026):
               33.179, 12.152 in Sonderschulklassen, 21.027 integriert
  Sonderschule Statistik Austria, Schueler:innen-Zeitreihe 1923/24 bis 2025/26
  EU-Vergleich EASIE Cross-Country Report 2022/23, Indikatoren 2A.2, 2A.5, 2B.1-4
  Taxonomie    Gericht der EU T-625/22, 10.9.2025; Rechtsmittel C-739/25 P
  Asylpakt     VO 2024/1351 Art. 62, Beschluesse 2025/2323 und 2025/2642,
               Eurostat; 2027: Rat, Liste der angenommenen A-Punkte vom
               15.12.2026 (CM 5505/26 zu 16923/26, Punkte 8 und 9)
  COFOG        Eurostat gov_10a_exp, AT 2024
  Arbeitslose  Eurostat une_rt_a / une_rt_q
  RDE          Konformitaetsfaktoren 2,1 und 1,43 (DieselNet, VO 2018/1832)
  Cecchini     4,3 bis 6,4 % (Peck 1989, Brookings)

Fuenf Fakten vom 27.12.2026, falsch oder in sich widerspruechlich (Quellen
unten beim jeweiligen Abschnitt): Winter 2024/25, PESCO, Offshore-Wind,
MINT-Anteile, Fettverbrennungszone.

Keine Netzabfrage, kein Modell.
"""

import asyncio
import json
import re
from pathlib import Path

import pytest

from services.at_factbook import _build_eu_pakt_results
from services.dach_factbook import (
    _build_eu_beschluesse_results,
    _build_klimaskepsis_counter_results,
)
from services.energie_klima_pack import search_energie_klima
from services.gleichstellung_pack import search_gleichstellung
from services.sicherheitspolitik_pack import search_sicherheitspolitik
from services.sport_fitness_pack import search_sport_fitness

DATA = Path(__file__).resolve().parents[1] / "data"


def _roh(datei):
    return (DATA / datei).read_text(encoding="utf-8")


def _fakt(datei, fid):
    return next(f for f in json.loads(_roh(datei))["facts"] if f["id"] == fid)


SPF = _fakt("iqs_bildung.json", "nbb_2024_spf_bestand_at")
PAKT = _fakt("at_factbook.json", "eu_asyl_migrationspakt_at_2026")
AMS = _fakt("arbeitsmarkt_pack.json", "ams_quote_realitaet_2026")


@pytest.mark.parametrize("datei, alt", [
    ("iqs_bildung.json", "33.500"),
    ("iqs_bildung.json", "14.000 USD"),
    ("iqs_bildung.json", "5,3 % Verteidigung"),
    ("dach_factbook.json", "C-647/22"),
    ("dach_factbook.json", "AT-Klage 2024"),
    ("dach_factbook.json", "nach Art. 58"),
    ("at_factbook.json", "195.000"),
    ("at_factbook.json", "Beschluss April 2026"),
    ("energie_klima_pack.json", "~120 mg/km RDE-Faktor"),
    ("welthandel_pack.json", "+4,3-6,5 %"),
])
def test_alte_angabe_ist_weg(datei, alt):
    assert alt not in _roh(datei)


def test_spf_zahlen_mit_bezugsgroesse():
    kern = SPF["data"]["kernsatz_fuer_synthesizer"]
    for wert in ("33.179", "5,3 % aller 629.252 Schüler:innen an allgemein bildenden",
                 "12.152 (36,6 %)", "21.027 (63,4 %)"):
        assert wert in kern
    assert "33.179" in SPF["headline"] and "5,3 %" in SPF["headline"]


def test_spf_anteile_gehen_auf():
    assert 12152 + 21027 == 33179
    assert round(100 * 12152 / 33179, 1) == 36.6
    assert round(100 * 21027 / 33179, 1) == 63.4
    assert round(100 * 33179 / 629252, 1) == 5.3


LAENDER = {
    "Steiermark": "84,4", "Kärnten": "79,5", "Oberösterreich": "75,9",
    "Salzburg": "63,9", "Tirol": "58,4", "Vorarlberg": "55,9",
    "Burgenland": "55,3", "Niederösterreich": "50,9", "Wien": "50,3"}


def _laender(text):
    paare = dict(re.findall(r"([A-ZÖ][a-zäöüß]+) (\d\d,\d) %", text))
    return {k: v for k, v in paare.items() if k != "Österreich"}


def test_spf_bundeslaender():
    assert _laender(SPF["data"]["bundeslaender_inklusions_spread"]) == LAENDER


def test_taxonomie_urteil_kommt_beim_modell_an():
    fakt = next(f for f in json.loads(_roh("dach_factbook.json"))["facts"]
                if "eu_taxonomie_atomstrom_2022" in json.dumps(f))
    text = _build_eu_beschluesse_results(fakt, "eu taxonomie atomkraft")[0]["display_value"]
    assert "Gericht der EU" in text and "T-625/22" in text
    assert "10. September 2025" in text and "C-739/25 P" in text


def _pakt(claim="eu-pakt erheblich gefordert"):
    """Die Solidaritaets-Treffer je Pooljahr, so wie sie beim Modell ankommen."""
    return {e["year"]: e for e in _build_eu_pakt_results(PAKT, claim)
            if e["indicator"] == "factbook_eu_pakt_solidaritaet"}


def test_asylpakt_ausnahme_kommt_beim_modell_an():
    text = " ".join(e["display_value"] + e["description"] + e["indicator_name"]
                    for e in _pakt().values())
    for soll in ("Art. 62", "2025/2323", "2025/2642", "11. November 2025",
                 "6. November 2026", "zweiter Stelle hinter Zypern", "21.000"):
        assert soll in text
    for alt in ("Art. 58", "April 2026", "195.000", "höchste"):
        assert alt not in text


def test_cofog_anteile_2024():
    roh = _roh("iqs_bildung.json")
    assert ("9,6 % aller staatlichen Ausgaben (zum Vergleich: 41,3 % Sozialschutz, "
            "17,2 % Gesundheit, 1,2 % Verteidigung") in roh


def test_arbeitslosenquoten_eurostat():
    d = AMS["data"]
    assert "5,2 %" in AMS["headline"]
    assert "AT 5,3 %, DE 3,5 %, CH 4,6 %" in d["dach_vergleich_2024"]
    assert "~2 Prozentpunkte" in d["differenz_erklaerung"]
    assert "4-5 %" not in json.dumps(AMS, ensure_ascii=False)
    # dieselben AMS-Werte wie in ams_wifo.json
    assert "Frauen 6,4 %, Maenner 7,5 %" in d["gender_differenz_at"]
    assert "Frauen 6,4 %, Männer 7,5 %" in _roh("ams_wifo.json")


def test_rde_faktoren():
    roh = _roh("energie_klima_pack.json")
    assert "Konformitätsfaktor 2,1 (Euro 6d-temp, 168 mg/km) und 1,43" in roh
    assert round(80 * 2.1) == 168 and round(80 * 1.43) == 114


# Live-Proben zu #336 (22.12.2026) und #337 (25.12.2026): Das Verdict stuetzte die
# Feststellung vom 11.11.2025 auf Antraege bis Juni 2026 und verband Anteile von
# 2022/23 mit einem Bestand von 2023/24. Ein Hinweis im Belegtext half nicht
# (4 von 6 Verdicts vermischten weiter). Darum steht je Beleg nur ein Zeitraum.

def test_asylpakt_beleg_ohne_antragszahl():
    for text in (json.dumps(_pakt(), ensure_ascii=False), json.dumps(PAKT, ensure_ascii=False)):
        assert "242.100" not in text and "Juni 2021" not in text
        assert "Juli 2021" not in text


def test_asylpakt_ausnahme_2027_ist_beschlossen():
    """Der Rat nahm Pool und Ausnahmen fuer 2027 am 15.12.2026 an. Der Beleg
    sprach noch von einer politischen Einigung."""
    text = _pakt()["2027"]["display_value"]
    assert "keinen Beitrag zum EU-Solidaritätspool" in text
    assert "der Rat nahm die Ausnahme am 15. Dezember 2026 an" in text
    for text in (json.dumps(_pakt(), ensure_ascii=False), json.dumps(PAKT, ensure_ascii=False)):
        assert "politische Einigung" not in text and "politisch erneut" not in text


# Live-Probe zu #343 (25.12.2026): Beide Pooljahre standen in einem Beleg, und
# das Verdict datierte die Feststellung fuer 2027 auf den 11.11.2025.

@pytest.mark.parametrize("jahr, eigen, fremd", [
    ("2026", ("11. November 2025", "2025/2323", "22. Dezember 2025", "2025/2642"),
     ("2027", "November 2026", "Dezember 2026", "2026/2522")),
    ("2027", ("6. November 2026", "2026/2522", "15. Dezember 2026"),
     ("Pooljahr 2026", "2025/", "November 2025", "Dezember 2025", "21.000")),
])
def test_asylpakt_je_pooljahr_ein_beleg(jahr, eigen, fremd):
    text = json.dumps(_pakt()[jahr], ensure_ascii=False)
    for t in eigen:
        assert t in text
    for t in fremd:
        assert t not in text


def test_asylpakt_beide_belege_kommen_ungekuerzt_an():
    """Nur der erste Treffer je Quelle hat das grosse Budget, der zweite 400
    Zeichen. Die Reihenfolge haengt am Claim, also muessen beide passen."""
    from services.reranker import _AUTHORITATIVE_INDICATORS
    from services.synthesizer import PROMPT_MAX_STR
    for e in _pakt().values():
        assert len(e["display_value"]) <= PROMPT_MAX_STR
        assert e["indicator"] in _AUTHORITATIVE_INDICATORS


def test_asylpakt_ratsliste_heisst_nicht_beschluss():
    """CM 5505/26 ist die Liste der Sitzung, kein Durchfuehrungsbeschluss."""
    assert "CM 5505" not in json.dumps([_pakt(), PAKT], ensure_ascii=False)


def test_spf_beleg_hat_nur_eine_zaehlung():
    text = json.dumps(SPF, ensure_ascii=False)
    for andere in ("29.700", "29.096", "27.539", "39,1 %", "60,9 %", "60,8 %",
                   "2022/23", "2018/19"):
        assert andere not in text


# Der zweite Fakt zum selben Thema (inklusion_pack.json) nannte 70 % Inklusion,
# Steiermark 95 %, Kaernten 62 % und „~50.000 -> ~25.000 Sonderschüler".

INKLUSION = [_fakt("inklusion_pack.json", i) for i in (
    "inklusions_quoten_effekte_2026", "un_brk_konvention_2026",
    "inklusion_schule_vs_sonderschule_2026")]


@pytest.mark.parametrize("fakt", INKLUSION, ids=lambda f: f["id"])
def test_inklusion_pack_nennt_dieselbe_quote(fakt):
    # Nur was das Modell liest; „25.000" bleibt als Trigger fuer falsche Claims.
    text = json.dumps([fakt["headline"], fakt["data"], fakt["context_notes"]],
                      ensure_ascii=False)
    assert "63,4 %" in text
    for alt in ("70 %", "~30 % Sonderschulen", "95 %", "95-99 %", "25.000",
                "50.000", "60-95 %", "kontinuierlich"):
        assert alt not in text


def test_inklusion_pack_bundeslaender_und_zeitreihe():
    d = INKLUSION[2]["data"]
    assert _laender(d["bundeslaender_variation"]) == LAENDER
    reihe = ("1980/81 28.688, 1990/91 18.322, 2000/01 13.602, 2010/11 13.198, "
             "2020/21 13.864, 2025/26 16.996")
    assert reihe in d["at_zeitreihe_1980_2025"]
    assert reihe in d["kernsatz_fuer_synthesizer"]


def test_inklusion_pack_eu_vergleich_easie_2022_23():
    text = INKLUSION[2]["data"]["eu_easi_vergleich"]
    for wert in ("Norwegen 92,2 %", "Frankreich 68,0 %", "Finnland 35,4 %",
                 "Italien rund 99 %", "Deutschland rund 50 %", "81,6 %"):
        assert wert in text
    # aus 2A.2 (Regelschule) und 2A.5 (ausserhalb), Primarstufe
    assert round(100 * 5.15 / (5.15 + 0.03)) == 99
    assert round(100 * 2.86 / (2.86 + 2.90)) == 50


# --------------------------------------------------------------------------
# Fuenf Fakten vom 27.12.2026
# --------------------------------------------------------------------------

def _beim_modell(suche, claim, topic):
    """Headline, Datenfelder und Notizen, so wie der Dienst sie ausgibt."""
    treffer = [r for r in asyncio.run(suche({"original_claim": claim}))["results"]
               if r["topic"] == topic]
    assert len(treffer) == 1, (claim, topic)
    return treffer[0]


def _zahl(text):
    return float(text.replace(",", "."))


# Winter 2024/25: DWD, Pressemitteilung vom 27.2.2025. Der Fakt nannte ihn
# 0,8 Grad kaelter als 1991-2020 und 1,3 Grad waermer als 1961-1990. Februar
# 2018: DWD, Pressemitteilung vom 27.2.2018.

FROST = _fakt("dach_factbook.json", "klimaskepsis_frost_argument_counter")


def test_winter_2024_25_folgt_dem_dwd():
    text = FROST["data"]["winter_2024_25_de_befund"]
    mittel, plus_alt, ref_alt, plus_neu, ref_neu = map(_zahl, re.search(
        r"(\d,\d) °C im Mittel, das sind (\d,\d) Grad mehr als 1961-1990 \((\d,\d) °C\) "
        r"und (\d,\d) Grad mehr als 1991-2020 \((\d,\d) °C\)", text).groups())
    assert (mittel, ref_alt, ref_neu) == (2.1, 0.2, 1.4)
    assert round(mittel - ref_alt, 1) == plus_alt == 1.9
    assert round(mittel - ref_neu, 1) == plus_neu == 0.7


def test_winter_2024_25_ist_kein_kalter_winter():
    assert "kalter_winter_2025_de_befund" not in FROST["data"]
    assert "unter dem Mittel der Periode 1991-2020" not in _roh("dach_factbook.json")


def test_kalte_monate_unter_dem_alten_mittel_kommen_vor():
    """Die Notiz behauptete, selbst kalte Wintermonate laegen ueber dem Mittel
    1961-1990. Der Februar 2018 lag 2,1 Grad darunter."""
    eintrag = next(e for e in _build_klimaskepsis_counter_results(FROST, "kalter winter klima")
                   if "Wetter-vs-Klima" in e["indicator_name"])
    assert "Selbst kalte Wintermonate" not in eintrag["description"]
    assert "Februar 2018 in Deutschland (2,1 Grad darunter, DWD)" in eintrag["description"]
    assert "1,9 Grad wärmer" in eintrag["description"]


# PESCO: Beschluss (GASP) 2017/2315 Art. 2 nennt 25 Staaten (ohne Daenemark,
# Malta, Vereinigtes Koenigreich), Beschluss (GASP) 2023/1015 fuegt Daenemark an.

def test_pesco_hat_26_mitglieder():
    f = _beim_modell(search_sicherheitspolitik, "PESCO ist seit 2017 in Kraft",
                     "eu_militaerfonds_pesco_konsens")
    fakt = _fakt("sicherheitspolitik_pack.json", "eu_militaerfonds_pesco_2026")
    for text in (f["indicator_name"], fakt["data"]["kernsatz_fuer_synthesizer"],
                 fakt["data"]["pesco_2017_beschluss"]):
        assert re.search(r"26 (EU-|PESCO-)?Mitglied", text) and "alle außer Malta" in text
    for alt in ("25 Mitgliedstaaten beigetreten", "alle außer Dänemark + Malta",
                "25 mit DK"):
        assert alt not in f["display_value"]
    assert "Beim Start 2017 waren es 25" in f["display_value"]
    assert "2023/1015" in f["display_value"]


# Offshore-Wind: AG Energiebilanzen, Bruttostromerzeugung nach Energietraegern,
# Stand Februar 2026 (2024: onshore 113,7, offshore 26,1, Braunkohle 78,8,
# Steinkohle 26,9). Der Fakt rechnete die BDEW-Schaetzung vom 10.12.2024
# (115,0 + 26,7, brutto) auf die Netzeinspeisung nach Destatis (136,0) zusammen.

WIND = _fakt("energie_klima_pack.json", "offshore_wind_vs_kohle_de_2026")


def test_offshore_summen_gehen_auf():
    d = WIND["data"]
    assert (d["onshore_wind_twh_2024"], d["offshore_wind_twh_2024"]) == (113.7, 26.1)
    assert (d["braunkohle_twh_2024"], d["steinkohle_twh_2024"]) == (78.8, 26.9)
    assert round(d["onshore_wind_twh_2024"] + d["offshore_wind_twh_2024"], 1) \
        == d["wind_gesamt_twh_2024"]
    assert round(d["braunkohle_twh_2024"] + d["steinkohle_twh_2024"], 1) \
        == d["kohle_gesamt_twh_2024"]


def test_offshore_text_rechnet_richtig():
    """Prueft die Summe im Satz selbst, nicht nur die Zahlenfelder."""
    kern = WIND["data"]["kernsatz_fuer_synthesizer"]
    on, off, summe = map(_zahl, re.search(
        r"onshore ([\d,]+) TWh \+ offshore ([\d,]+) TWh = ([\d,]+) TWh", kern).groups())
    assert round(on + off, 1) == summe
    braun, stein = map(_zahl, re.search(
        r"Braunkohle ([\d,]+) TWh .*?Steinkohle ([\d,]+) TWh", kern).groups())
    assert round(braun + stein) == 106 and "rund 106 TWh" in kern
    assert round((braun + stein) / off) == 4 and round(braun / off) == 3


def test_offshore_trennt_die_beiden_statistiken():
    f = _beim_modell(search_energie_klima, "Nordsee Windparks mehr Strom als Kohlekraftwerke",
                     "offshore_wind_vs_kohle_de_konsens")
    text = f["display_value"]
    assert "Bruttostromerzeugung, AG Energiebilanzen" in text
    assert "136,0 TWh Windkraft (31,5 %, wichtigster Energieträger) gegenüber 97,2 TWh Kohle" in text
    for alt in ("115,0", "26,7", "79,0", "26,4 TWh", "rund 105 TWh"):
        assert alt not in text + f["description"]


# MINT: Eurostat educ_uoe_grad02 (Stand 21.12.2026), F05-F07, ISCED 5-8, 2024.
# Algerien und Tunesien: Weltbank SE.TER.GRAD.FE.SI.ZS aus UNESCO-Daten.
# (Frauen, alle)
MINT_ABSCHLUESSE = {
    "EU-27": (380375, 1132988), "AT": (8096, 27734), "DE": (65262, 227228),
    "FR": (74249, 218476), "NL": (13804, 40345), "BG": (3562, 9372),
    "Rumänien": (15491, 37133), "Griechenland": (9557, 22928),
    "Spanien": (35652, 129651), "Schweiz": (6894, 26464)}
MINT = _fakt("gleichstellung_pack.json", "mint_frauen_anteil_2026")


def test_mint_anteile_folgen_eurostat():
    text = MINT["data"]["eurostat_2024"]
    for land, (frauen, alle) in MINT_ABSCHLUESSE.items():
        anteil = f"{100 * frauen / alle:.1f} %".replace(".", ",")
        muster = rf"{land}(?: und Griechenland)?(?: je)? {re.escape(anteil)}"
        assert re.search(muster, text), (land, anteil)
    for wert in ("EU-27 33,6 %", "AT 29,2 %", "DE 28,7 %"):
        assert wert in MINT["headline"]
        assert wert in MINT["data"]["kernsatz_fuer_synthesizer"]


def test_algerien_und_tunesien_stehen_ausserhalb_der_eu():
    f = _beim_modell(search_gleichstellung, "Wenig Frauen in MINT ist freie Wahl",
                     "mint_frauen_anteil_konsens")
    text = f["display_value"]
    assert "EU-Spitzen" not in text
    for land in ("Algerien", "Tunesien"):
        stellen = [m.start() for m in re.finditer(land, text)]
        assert stellen
        for s in stellen:
            # der letzte Bezugsrahmen vor dem Land ist nicht die EU-Rangliste
            davor = text[:s]
            assert davor.rfind("Außerhalb der EU") > max(
                davor.rfind("In der EU"), davor.rfind("EU-Spitze"))
    for alt in ("56 %", "BG 47 %", "Bulgarien 47 %", "NL 26 %", "33,1 %"):
        assert alt not in text


# Fettverbrennungszone: Achten 2002 (PubMed 11782653), van Loon 2001 (11579177),
# LaForgia 2006 (17101527), Wewege 2017 (28401638), jeweils Abstract.

FETT = _fakt("sport_fitness_pack.json", "fat_burning_zone_2026")


@pytest.mark.parametrize("claim", FETT["claim_phrasings_handled"])
def test_hohe_intensitaet_verbrennt_nicht_mehr_fett(claim):
    f = _beim_modell(search_sport_fitness, claim, "fat_burning_zone_mythos")
    text = f["display_value"] + " " + f["description"]
    for alt in ("mehr Fett insgesamt", "MEHR Fett-Gramm", "MEHR oder gleich viel Fett",
                "Update 2022", "überholt seit Coyle", "NICHT für maximalen Fett-Verlust",
                "NICHT für Fett-Verlust"):
        assert alt not in text
    assert "bei mittlerer Intensität am meisten Fett" in f["indicator_name"]
    assert "ohne signifikanten Unterschied" in f["indicator_name"]


def test_fett_pro_minute_passt_zur_ueberschrift():
    text = FETT["data"]["fettverbrennung_pro_minute"]
    mittel, hoch = re.search(
        r"(\d+) kJ Fett pro Minute .* nur noch (\d+) kJ", text).groups()
    assert (int(mittel), int(hoch)) == (32, 19)
    for kj, kcal in ((32, "7,6"), (19, "4,5")):
        assert f"{kj / 4.184:.1f}".replace(".", ",") == kcal and f"rund {kcal} kcal" in text


def test_fettverbrennungszone_bleibt_ohne_harten_override():
    """Im Training stimmt der Kern der Aussage; ein STRUKTURELL FALSCH waere falsch."""
    from services._struct_marker import has_false_verdict_override
    assert not has_false_verdict_override(FETT["data"]["kernsatz_fuer_synthesizer"])
