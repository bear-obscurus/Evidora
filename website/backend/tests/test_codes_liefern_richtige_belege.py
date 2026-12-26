"""Mit richtigen Codes antworten IMF, WITS und MITRE wieder, aber womit?

Seit #147 schwiegen die drei Dienste, weil ihre Codes zerstört waren
(``test_norm_terme_nur_fuer_trigger``). Am 26.12.2026 mit den richtigen Codes
nachgemessen (Messordner norm_terme_codes_2026-12-26), kamen Belege, die
schlechter waren als keine:

* IMF lieferte immer den LETZTEN Wert der Reihe. WEO-Reihen reichen fünf
  Jahre voraus, eine Frage zu 2025 bekam also die Zahl für 2030 (8 von 8).
* WITS fragte nach dem Produkt ``all``, bekam 29 Einzelreihen und las die
  erste: Tiere. Als „Alle Sektoren" standen 14,36 % da, richtig sind 5,28 %.
* MITRE nahm das erste Land im Text als Herkunft. Meist ist es das Opfer:
  25 von 110 Gruppen mit Land waren falsch oder unbelegt zugeordnet, und
  das mit dem Zusatz „laut MITRE-Attribution".

Modellfrei, ohne Netz; die MITRE-Sätze sind Originaltext, gekürzt.
"""
import asyncio
import os
import sys
import time

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from services import imf, mitre_attack as mitre, wits  # noqa: E402
from services._schreibweise import normalisiere  # noqa: E402

DIESES_JAHR = time.gmtime().tm_year


# --------------------------------------------------------------------------
# IMF: das Jahr, nach dem gefragt wird
# --------------------------------------------------------------------------

JAHRE = [str(j) for j in range(2020, DIESES_JAHR + 5)]
WERTE = [float(j) for j in JAHRE]          # Wert = Jahr, so sieht man es


def _imf(claim, monkeypatch):
    async def reihe(client, *, dataset, series_code):
        return {"period": JAHRE, "value": WERTE}

    monkeypatch.setattr(imf, "_fetch_dbnomics_series", reihe)
    monkeypatch.setattr(imf, "_result_cache", {})
    return asyncio.run(imf.search_imf(
        {"claim": claim, "original_claim": claim}))["results"]


@pytest.mark.parametrize("claim, jahr", [
    ("Der IWF erwartet für Italien 2024 eine Schuldenquote von 137 Prozent",
     2024),
    ("Laut IWF wächst Indien 2025 stärker als China", 2025),
    ("Laut IWF stieg die Inflation in den USA von 2021 auf 2023", 2023),
    ("Der IWF sagt für Deutschland null Wachstum voraus", DIESES_JAHR),
])
def test_imf_liefert_das_gefragte_jahr(claim, jahr, monkeypatch):
    treffer = _imf(claim, monkeypatch)
    assert [t["year"] for t in treffer] == [str(jahr)]
    assert treffer[0]["value"] == jahr


def test_imf_merkt_sich_das_jahr_mit(monkeypatch):
    """Der Zwischenspeicher darf 2024 nicht als Antwort auf 2025 geben."""
    async def reihe(client, *, dataset, series_code):
        return {"period": JAHRE, "value": WERTE}

    monkeypatch.setattr(imf, "_fetch_dbnomics_series", reihe)
    monkeypatch.setattr(imf, "_result_cache", {})
    for jahr in ("2024", "2025"):
        claim = f"IWF: Inflation in Italien {jahr}"
        r = asyncio.run(imf.search_imf({"claim": claim}))["results"]
        assert r[0]["year"] == jahr


@pytest.mark.parametrize("jahr, geschaetzt", [("2024", False), ("2025", True),
                                              ("2026", True)])
def test_imf_schaetzung_ab_dem_jahr_der_ausgabe(jahr, geschaetzt):
    """2025 aus der Ausgabe 2025-04 ist auch 2026 noch keine Statistik."""
    t = imf._format_observation(
        iso3="DEU", country_name="Deutschland", indicator_code="NGDP_RPCH",
        indicator_name_de="BIP-Wachstum (real)", unit="%", year=jahr,
        value=0.1, vintage="2025-04", source_path="x")
    assert ("Schätzung des IWF" in t["display_value"]) is geschaetzt


# --------------------------------------------------------------------------
# WITS: alle Waren, nicht die erste Warengruppe
# --------------------------------------------------------------------------

def test_wits_fragt_nach_der_summe():
    slug = wits._find_product_slug(normalisiere("Die Zölle sind zu hoch"))
    assert slug == "Total"
    assert wits._product_label(slug) == "Alle Sektoren"


def test_wits_warengruppe_bleibt():
    assert wits._find_product_slug("zoll auf stahl") == "OresMtls"


# --------------------------------------------------------------------------
# MITRE: Herkunft, nicht Opfer
# --------------------------------------------------------------------------

@pytest.mark.parametrize("text, iso3", [
    # erst die Opfer, dann die Herkunft
    ("GALLIUM is a cyberespionage group that has been active since at least "
     "2012, primarily targeting telecommunications companies in Afghanistan, "
     "Russia, and Vietnam. Security researchers have identified GALLIUM as a "
     "likely Chinese state-sponsored group.", "CHN"),
    ("TA459 is a threat group believed to operate out of China that has "
     "targeted countries including Russia, Belarus, Mongolia.", "CHN"),
    ("APT28 is a threat group that has been attributed to Russia's General "
     "Staff Main Intelligence Directorate (GRU).", "RUS"),
    ("Kimsuky is a Democratic People's Republic of Korea (DPRK)-based cyber "
     "espionage group.", "PRK"),
    ("Fox Kitten is threat actor with a suspected nexus to the Iranian "
     "government.", "IRN"),
    ("Winnti Group is a threat group with Chinese origins that has been "
     "active since at least 2010.", "CHN"),
    # nur Opfer
    ("NEODYMIUM is an activity group that conducted a campaign in May 2016 "
     "and has heavily targeted Turkish victims.", "GLOBAL"),
    ("RTM is a cybercriminal group that is primarily interested in users of "
     "remote banking systems in Russia and neighboring countries.",
     "GLOBAL"),
    # Berührung oder Sprache ist keine Herkunft
    ("POLONIUM is a Lebanon-based group that has coordinated their "
     "operations with multiple actors affiliated with Iran's Ministry of "
     "Intelligence and Security.", "GLOBAL"),
    ("Nomadic Octopus is a Russian-speaking cyber espionage threat group.",
     "GLOBAL"),
    ("", "GLOBAL"),
])
def test_mitre_herkunft_nicht_opfer(text, iso3):
    land, name = mitre._country_from_description(text)
    assert land == iso3
    assert ("laut MITRE-Attribution" in name) is (iso3 != "GLOBAL")


def test_mitre_ohne_herkunft_behauptet_keine_fehlende_attribution():
    """„Keine staatliche Attribution durch MITRE" wäre selbst eine Aussage,
    und bei POLONIUM oder Moafee eine falsche."""
    _, name = mitre._country_from_description("X has targeted Russia.")
    assert "Keine" not in name


def _objekt(typ, aid, name, **felder):
    return {"type": typ, "name": name, "description": "", "created": "2018",
            "external_references": [{"source_name": "mitre-attack",
                                     "external_id": aid}], **felder}


BESTAND = {"fetched_at": 0, "objects": [
    _objekt("intrusion-set", "G0065", "Leviathan", aliases=["Leviathan"],
            description="Leviathan is a Chinese state-sponsored cyber "
                        "espionage group active since at least 2009."),
    _objekt("intrusion-set", "G0066", "Elderwood", aliases=["Elderwood"],
            description="Elderwood is a suspected Chinese cyber espionage "
                        "group."),
    _objekt("attack-pattern", "T1566", "Phishing",
            x_mitre_platforms=["Windows"], x_mitre_is_subtechnique=False),
    _objekt("attack-pattern", "T1592.002", "Software",
            x_mitre_platforms=["PRE"], x_mitre_is_subtechnique=True),
]}


def _mitre(claim, monkeypatch):
    monkeypatch.setattr(mitre, "_dataset", BESTAND)
    monkeypatch.setattr(mitre, "_indices", None)
    return asyncio.run(mitre.search_mitre_attack(
        {"claim": claim, "original_claim": claim}))["results"]


@pytest.mark.parametrize("claim, erwartet", [
    ("Spear-Phishing ist die häufigste Methode bei Cyberangriffen",
     ["mitre_t1566"]),
    ("Leviathan ist eine chinesische Hackergruppe", ["mitre_g0065"]),
    ("Was ist T1592.002 bei MITRE ATT&CK?", ["mitre_t1592_002"]),
    # Allerweltswort und Namensvetter
    ("Hacker verkaufen ihre TTPs als Software im Internet", []),
    ("Leviathan von Thomas Hobbes erschien 1651", []),
    ("Leviathan ist ein Seeungeheuer der Bibel", []),
])
def test_mitre_treffer(claim, erwartet, monkeypatch):
    assert [t["indicator"] for t in _mitre(claim, monkeypatch)] == erwartet


def test_mitre_anlagedatum_ist_kein_beginn(monkeypatch):
    texte = [t["display_value"] for t in
             _mitre("Die Hackergruppen Leviathan und Elderwood, APT-Gruppe",
                    monkeypatch)]
    assert any("Leviathan" in t and "aktiv seit 2009" in t for t in texte)
    assert any("Elderwood" in t and "MITRE-Eintrag von 2018" in t
               for t in texte), texte
