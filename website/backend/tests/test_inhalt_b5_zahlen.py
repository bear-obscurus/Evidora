"""Inhaltsfehler hinter den Parkplätzen von U/B5 (B, 21.12.2026, Leitstand #10).

Beim Reparieren toter Links (U/B5, #331) kam heraus, dass einige Fakten
Zahlen nennen, die ihre Quelle nicht trägt. B5 hat diese Links nur geparkt,
weil ein Ersatzlink die falsche Zahl beglaubigt hätte. Hier sind die Zahlen
korrigiert und die Links ersetzt. Jede Zahl wurde am 21.12.2026 in der
Primärquelle gelesen:

  1  SEM-Asylstatistik März 2026, Tabelle 7-21: 4.743 Asylgesuche Q1 2026
     (Fakt: ~5.800). Dazu zeigte die Überschrift im Dienst noch "3,9-mal",
     das der Oktober-Refresh im Datenfeld schon zurückgenommen hatte.
  2  EU, Broadband Coverage in Europe 2023, Executive Summary: 5G für
     89,3 % der Haushalte, 73,7 % auf dem Land (Fakt: ~73 % der
     Bevölkerung). Die Länderwerte im Fakt passten ebenfalls nicht
     (RO ~57 statt rund 33 %, EL ~73 statt rund 98 %).
  3  Nicht auffindbare Zitate, ersetzt durch die echten Quellen:
       DIW-WB 31/2018 Airbnb      -> WB 7/2021 (Duso u. a.), 13 Cent/m²
       DIW-WB 18/2024 Mietbremse  -> WB 7/2018 (3,9 % / 4,8 % / ~3 %)
                                     + DIW-DP 2182/2026 (Neubau negativ)
       DIW-WB 29/2018 Erbschaft   -> WB 4/2026 (31,5 % ab 5 Mio, nicht 80 %)
       IAB "Fachkräfte-Engpass"   -> IAB-Stellenerhebung (1,28-1,60 Mio
                                     offene Stellen 2024, nicht 430k)
  4  Mittelalter flache Erde: neuer tragender Beleg Russell 1997 (ASA),
     dazu Wikipedia "Myth of the flat Earth".
  5  PEGA-Endbericht im Ausschuss angenommen am 8.5.2023 (nicht 22.5.);
     CDC Autismus 3,2 % (1 von 31, Erhebungsjahr 2022), nicht 2,8 %.
  6  Reuters-Link zeigte einen fremden Artikel -> FactCheck.org 14.4.2020.

Keine Netzabfrage, kein Modell.
"""

import json
from pathlib import Path

import pytest

BACKEND = Path(__file__).resolve().parents[1]
DATA = BACKEND / "data"
BEKANNT = json.loads((BACKEND / "tools" / "url_bekannt_tot.json")
                     .read_text(encoding="utf-8"))["tot"]


def _fakt(datei, fid):
    def such(o):
        if isinstance(o, dict):
            if o.get("id") == fid:
                return o
            for v in o.values():
                if (r := such(v)) is not None:
                    return r
        elif isinstance(o, list):
            for v in o:
                if (r := such(v)) is not None:
                    return r
        return None
    f = such(json.loads((DATA / datei).read_text(encoding="utf-8")))
    assert f is not None, (datei, fid)
    return f


def _text(f):
    return json.dumps(f, ensure_ascii=False)


ASYL = ("dach_factbook.json", "dach_asyl_vergleich_2026")
G5 = ("tech_ki_pack.json", "5g_telekom_qos_2026")
AIRBNB = ("wohnen_pack.json", "airbnb_wohnungsmarkt_2026")
MIETE = ("wohnen_pack.json", "mietregulierung_investitionseffekt_2026")
ERB = ("wirtschaftspolitik_pack.json", "erbschaftssteuer_mittelstand_2026")
IAB = ("arbeitsmarkt_pack.json", "fachkraeftemangel_empirie_2026")
ERDE = ("geschichte_pack.json", "mittelalter_erde_flach_2026")
GATES = ("verschwoerungen_pack.json", "bill_gates_microchips_2026")


# --------------------------------------------------------------------------
# 1  SEM
# --------------------------------------------------------------------------

def test_sem_q1_ist_die_zahl_der_tabelle():
    d = _fakt(*ASYL)["data"]
    assert d["asylgesuche_ch_q1_2026"] == 4743
    assert "antraege_ch_q1_2026_gesamt_approx" not in d
    assert d["antraege_at_plus_ch_q1_2026_summe"] == \
        d["antraege_at_q1_2026_gesamt"] + d["asylgesuche_ch_q1_2026"] == 7341
    assert "7-21" in d["asylgesuche_ch_q1_2026_hinweis"]


def test_sem_alte_schaetzung_und_faktor_sind_aus_den_notizen():
    notizen = " ".join(_fakt(*ASYL)["context_notes"])
    assert "5.800" not in notizen
    assert "3,9-mal" not in notizen
    assert "4.743" in notizen


def test_sem_beleg_ist_die_maerz_statistik():
    f = _fakt(*ASYL)
    assert f["secondary_url"] == "https://www.sem.admin.ch/de/asylstatistik-maerz-2026"


def test_asyl_ueberschrift_im_dienst_nennt_die_neue_zahl_ohne_faktor():
    from services.dach_factbook import _build_dach_asyl_vergleich_results
    r = _build_dach_asyl_vergleich_results(_fakt(*ASYL), "")
    h = r[0]["display_value"]
    assert "CH 4.743" in h, h
    assert "7.341" in h, h
    assert "3,9" not in h and "5.800" not in h, h
    assert "FAKTISCH KORREKT" not in h, h


# --------------------------------------------------------------------------
# 2  EU-5G
# --------------------------------------------------------------------------

def test_5g_nennt_haushalte_und_land_getrennt():
    d = _fakt(*G5)["data"]
    assert "89,3 %" in d["5g_coverage_eu_2023"]
    assert "73,7 %" in d["5g_coverage_eu_2023"]
    assert "Haushalt" in d["5g_coverage_eu_2023"]
    assert "~73 % der EU-Bevölkerung" not in _text(_fakt(*G5))
    assert "89,3 %" in d["kernsatz_fuer_synthesizer"]


def test_5g_laenderwerte_aus_der_grafik():
    s = _fakt(*G5)["data"]["5g_coverage_eu_2023"]
    assert "RO ~57" not in s and "EL ~73" not in s
    assert "RO (rund 33 %)" in s


def test_5g_beleg_ist_die_digital_decade_seite():
    assert _fakt(*G5)["secondary_url"].endswith(
        "/digital-decade-2024-broadband-coverage-europe-2023")


# --------------------------------------------------------------------------
# 3  Zitate, die es nicht gibt
# --------------------------------------------------------------------------

@pytest.mark.parametrize("datei,fid,falsch", [
    (*AIRBNB, "31/2018"),
    (*MIETE, "2019 + 2024"),
    (*ERB, "Bach + Beznoska"),
    (*IAB, "Fachkraefte-Engpass Deutschland' 2024 +"),
])
def test_erfundenes_zitat_ist_nicht_mehr_beleg(datei, fid, falsch):
    f = _fakt(datei, fid)
    beleg = " ".join([f.get("source_label", ""), f["data"]["kernsatz_fuer_synthesizer"]])
    assert falsch not in beleg


def test_airbnb_zahlen_aus_dem_wochenbericht_2021():
    f = _fakt(*AIRBNB)
    k = f["data"]["kernsatz_fuer_synthesizer"]
    assert "7/2021" in k and "13 Cent" in k and "0,5 %" in k
    assert "12.000 Berliner" not in _text(f)
    assert "2021_07_1" in f["source_url"]


def test_mietpreisbremse_zahlen_aus_dem_wochenbericht_2018():
    f = _fakt(*MIETE)
    d = f["data"]
    assert "diw_2024_mietpreisbremse_bilanz" not in d
    s = d["diw_2018_mietpreisbremse"]
    assert "3,9 %" in s and "4,8 %" in s and "rund 3 %" in s
    assert "-2,5 %" not in d["kernsatz_fuer_synthesizer"]
    assert "578224" in f["source_url"]


def test_mietpreisbremse_neubau_ist_offen_nicht_entschieden():
    """DIW-DP 2182/2026 findet einen negativen Neubau-Effekt. Der Fakt darf
    die Gegenthese nicht mehr pauschal als falsch führen (Freigabe des
    Nutzers am 21.12.2026: "Zahlen + Urteil öffnen")."""
    f = _fakt(*MIETE)
    k = f["data"]["kernsatz_fuer_synthesizer"]
    assert "DIFFERENZIERT FALSCH" not in k
    assert "UMSTRITTEN" in k
    assert "2182/2026" in k
    assert "zu überstimmen" not in k
    assert "KEINE signifikanten Investitions-Hemmnisse" not in k
    assert "signifikant negativ" in f["data"]["diw_2026_neubau"]


def test_erbschaft_verteilung_aus_dem_wochenbericht_2026():
    f = _fakt(*ERB)
    t = _text(f)
    assert "~80 % der Erbschaftssteuer-Einnahmen" not in t
    for z in ("42,1 %", "26,4 %", "31,5 %", "12,0 Mrd"):
        assert z in f["data"]["diw_bach_2026"], z
    assert "2026_04_1" in f["secondary_url"]


def test_iab_offene_stellen_statt_erfundener_luecke():
    f = _fakt(*IAB)
    # Der Korrekturvermerk im Datenfeld nennt den alten Wert absichtlich.
    t = " ".join([f["headline"], f["data"]["kernsatz_fuer_synthesizer"],
                  *f["context_notes"]])
    assert "430.000" not in t and "430k" not in t
    assert "1.279.000" in f["data"]["iab_stellenerhebung"]
    assert "1.597.000" in f["data"]["iab_stellenerhebung"]
    assert f["source_url"].startswith("https://iab.de/das-iab/befragungen/iab-stellenerhebung/")


# --------------------------------------------------------------------------
# 4  Mittelalter
# --------------------------------------------------------------------------

def test_mittelalter_hat_wieder_tragende_belege():
    f = _fakt(*ERDE)
    assert f["source_url"] == "https://www.asa3.org/ASA/topics/history/1997Russell.html"
    assert f["secondary_url"] == "https://en.wikipedia.org/wiki/Myth_of_the_flat_Earth"
    assert "gwup" not in _text(f)
    assert "Letronne" in f["data"]["russell_1991"]


# --------------------------------------------------------------------------
# 5  PEGA und CDC
# --------------------------------------------------------------------------

def test_pega_datum_ist_der_8_mai():
    t = (DATA / "datenschutz_pack.json").read_text(encoding="utf-8")
    assert "22.5.2023" not in t
    assert t.count("8.5.2023") >= 5
    assert "22.5.2023" not in (BACKEND / "services" / "datenschutz_pack.py").read_text(encoding="utf-8")


def test_cdc_autismus_ist_der_wert_von_2022():
    t = (DATA / "inklusion_pack.json").read_text(encoding="utf-8")
    assert "CDC 2024: ~2.8 %" not in t
    assert "CDC 2024 USA: ~2.8 %" not in t
    assert "3,2 % (1 von 31)" in t


# --------------------------------------------------------------------------
# 6  Reuters
# --------------------------------------------------------------------------

def test_gates_zweitbeleg_ist_ein_lesbarer_faktencheck():
    f = _fakt(*GATES)
    assert "reuters.com" not in f["secondary_url"]
    assert f["secondary_url"].startswith("https://www.factcheck.org/2020/04/")


# --------------------------------------------------------------------------
# Querschnitt: kein neuer Beleg ist geparkt, kein alter bleibt geparkt
# --------------------------------------------------------------------------

NEUE_BELEGE = [
    (ASYL, "secondary_url"), (G5, "secondary_url"), (AIRBNB, "source_url"),
    (MIETE, "source_url"), (ERB, "secondary_url"), (IAB, "source_url"),
    (ERDE, "source_url"), (ERDE, "secondary_url"), (GATES, "secondary_url"),
]


@pytest.mark.parametrize("fakt,feld", NEUE_BELEGE)
def test_neuer_beleg_ist_nicht_geparkt(fakt, feld):
    assert _fakt(*fakt)[feld] not in BEKANNT
