"""Zahlen aus der Zahlen-Treue-Messung vom 22.12.2026 stimmen mit ihren Quellen.

Die Messung verglich Verdicts mit Belegen. Dabei fielen Belege auf, die selbst
falsch waren; das Modell gab sie getreu weiter. Quellen je Fakt:

  SPF          Statistik Austria 2023/24 (29.700, 4,8 %, laut ORF 14.6.2025);
               Parlament 16879/AB XXVII. GP (27.539, Bundeslaender);
               3668/AB XXVIII. GP (29.096, 60,9 %, 39,1 %)
  Taxonomie    Gericht der EU T-625/22, 10.9.2025; Rechtsmittel C-739/25 P
  Asylpakt     VO 2024/1351 Art. 62, Beschluesse 2025/2323 und 2025/2642,
               Kommissionsbericht 2026 (242.100 Antraege), Eurostat
  COFOG        Eurostat gov_10a_exp, AT 2024
  Arbeitslose  Eurostat une_rt_a / une_rt_q
  RDE          Konformitaetsfaktoren 2,1 und 1,43 (DieselNet, VO 2018/1832)
  Cecchini     4,3 bis 6,4 % (Peck 1989, Brookings)

Keine Netzabfrage, kein Modell.
"""

import json
import re
from pathlib import Path

import pytest

from services.at_factbook import _build_eu_pakt_results
from services.dach_factbook import _build_eu_beschluesse_results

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
    for wert in ("29.700", "4,8 % aller Schüler:innen an Pflichtschulen",
                 "27.539", "9.876", "29.096", "3,6 %", "60,9 %", "39,1 %"):
        assert wert in kern
    assert "29.700" in SPF["headline"] and "4,8 %" in SPF["headline"]


def test_spf_anteile_gehen_auf():
    assert 9876 + 17663 == 27539
    assert 17718 + 11378 == 29096
    assert round(100 * 17663 / 27539, 1) == 64.1
    assert round(100 * 17718 / 29096, 1) == 60.9
    assert round(100 * 29096 / 807352, 1) == 3.6


def test_spf_bundeslaender():
    paare = re.findall(r"([A-ZÖ][a-zäöüß]+) (\d\d,\d) %",
                       SPF["data"]["bundeslaender_inklusions_spread"])
    assert dict(paare) == {
        "Kärnten": "82,8", "Steiermark": "80,9", "Oberösterreich": "76,6",
        "Salzburg": "60,8", "Tirol": "59,2", "Vorarlberg": "56,3",
        "Wien": "54,0", "Burgenland": "52,7", "Niederösterreich": "52,5",
        "Österreich": "64,1"}


def test_taxonomie_urteil_kommt_beim_modell_an():
    fakt = next(f for f in json.loads(_roh("dach_factbook.json"))["facts"]
                if "eu_taxonomie_atomstrom_2022" in json.dumps(f))
    text = _build_eu_beschluesse_results(fakt, "eu taxonomie atomkraft")[0]["display_value"]
    assert "Gericht der EU" in text and "T-625/22" in text
    assert "10. September 2025" in text and "C-739/25 P" in text


def test_asylpakt_ausnahme_kommt_beim_modell_an():
    e = _build_eu_pakt_results(PAKT, "eu-pakt erheblich gefordert")[0]
    text = e["display_value"] + e["description"] + e["indicator_name"]
    for soll in ("Art. 62", "2025/2323", "2025/2642", "11. November 2025",
                 "242.100", "zweiter Stelle hinter Zypern", "21.000"):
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


# Live-Probe zu #336 (22.12.2026): Das Verdict stuetzte die Feststellung vom
# 11.11.2025 auf Antraege bis Juni 2026 und rechnete 39,1 % (2022/23) auf die
# 29.700 von 2023/24 um („ca. 11.600"). Jede Zahl steht jetzt bei ihrem Zeitraum.

def test_asylantraege_gehoeren_zur_einstufung_2026():
    text = _build_eu_pakt_results(PAKT, "eu-pakt erheblich gefordert")[0]["display_value"]
    pool_2026, pool_2027 = text.split("GETRENNT DAVON das Pooljahr 2027")
    assert "11. November 2025" in pool_2026 and "242.100" not in pool_2026
    assert "6. November 2026" in pool_2027 and "242.100" in pool_2027
    recht = PAKT["data"]["at_ausnahme_rechtsgrundlage"]
    assert recht.index("6. November 2026") < recht.index("242.100")


def test_spf_anteil_steht_bei_seiner_grundzahl():
    teil = SPF["headline"].split("2022/23")[1]
    assert "29.096" in teil and "11.378 (39,1 %)" in teil and "17.718 (60,9 %)" in teil
    assert "nicht auf die 29.700 von 2023/24 umgerechnet" in \
        SPF["data"]["kernsatz_fuer_synthesizer"]
