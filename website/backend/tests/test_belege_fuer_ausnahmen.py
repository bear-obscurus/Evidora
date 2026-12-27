"""Eine Ausnahme ist ein eigener Beleg, und ihre Zahlen folgen der Primärquelle.

Anlass (27.12.2026): Vier Fakten nannten eine allgemeine Aussage und eine
Ausnahme mit dem Gegenteil im selben Text. Prod bewertete die wahre Aussage
über die Ausnahme als falsch, in je 3 von 3 Wiederholungen, zum Beispiel „Nach
Ablauf des Verbrauchsdatums soll man Lebensmittel nicht mehr essen“. Die
Abhilfe ist dieselbe wie beim Länderergebnis der Volksbefragung (#375): ein
eigener Beleg je Bezugsgröße, der im Prompt vorne steht.

Beim Prüfen der Zahlen fielen zwei Fakten durch: Wiens Ganztagsquote stand mit
rund 70 % da (amtlich 51,3 %), Vorarlberg mit rund 12 % (amtlich 41,5 %), die
Verkehrsemissionen 2024 mit 22,9 Mio. t (amtlich 19,5).

Quellen, gelesen am 27.12.2026:

  Ganztagsschule   Bildungsministerium, 18340/AB XXVII. GP vom 21.8.2024,
                   Seite 8 bis 13
  Verkehr          Umweltbundesamt, REP-1038 (Inventur 1990–2024, Anhang 1,
                   Treibhausgase gesamt, neun Bundesländer) und
                   umweltbundesamt.at/klima/treibhausgase; Aufteilung nach
                   REP-0987, Tabelle 15
  Offene Stellen   AMS, Die Arbeitsmarktlage 2024, Abschnitt Stellenmarkt
  Verbrauchsdatum  Verordnung (EU) Nr. 1169/2011, Artikel 24 Absatz 1; BMLEH

Keine Netzabfrage, kein Modell.
"""

import asyncio
import json
import re
from pathlib import Path

import pytest

from services import (ams_wifo, iqs_bildung, lebensmittel_pack, synthesizer,
                      transport_at)
from services._topic_match import substring_or_composite_match

DATEN = Path(iqs_bildung.STATIC_JSON_PATH).parent
SUCHE = {
    "lebensmittel_pack.json": lebensmittel_pack.search_lebensmittel,
    "iqs_bildung.json": iqs_bildung.search_iqs_bildung,
    "transport_at.json": transport_at.search_transport,
    "ams_wifo.json": ams_wifo.search_ams_wifo,
}
FAKTEN = {f["topic"]: (datei, f) for datei in SUCHE
          for f in json.loads((DATEN / datei).read_text(encoding="utf-8"))["facts"]}

DATUM = "verbrauchsdatum_abgelaufen"
GTS_LAND = "ganztagsschule_bundeslaender"
GTS = "ganztagsschule_at_konsens"
VERLAUF = "verkehr_co2_entwicklung"
ANTEILE = "verkehr_co2"
STELLEN_LAND = "ams_at_stellenmeldungen_bundeslaender"
STELLEN = "ams_at_stellenmarkt_konsens"
NEU = [DATUM, GTS_LAND, VERLAUF, STELLEN_LAND]

# Land: (Pflichtschulen, davon ganztägig, AHS-Unterstufe, davon ganztägig)
AB_18340 = {
    "Burgenland": (19029, 7807, 3562, 302),
    "Kärnten": (34418, 10013, 8182, 1338),
    "Niederösterreich": (117060, 26205, 23156, 9689),
    "Oberösterreich": (113131, 21400, 16890, 4764),
    "Salzburg": (39388, 9026, 7425, 4445),
    "Steiermark": (79301, 19558, 16054, 5145),
    "Tirol": (54360, 7122, 7635, 2965),
    "Vorarlberg": (32769, 11666, 4164, 3646),
    "Wien": (122195, 61158, 38260, 21150),
}
AB_GESAMT = (611651, 173955, 125328, 53444)

# Verkehr, 1.000 t CO2-Äquivalent, Summe der neun Bundesländer
UBA = {1990: 13762, 2005: 24612, 2019: 24286, 2023: 20069, 2024: 19517}
# NowCast Verkehr 2024, Mio. t
UBA_PKW, UBA_SNF, UBA_LNF, UBA_SUMME = 4.49 + 7.92, 4.82, 1.69, 19.27

AMS_2024 = {"Wien": 2.0, "Vorarlberg": 1.5, "Tirol": 1.1, "Burgenland": 0.5,
            "Steiermark": -4.2, "Niederösterreich": -6.0,
            "Oberösterreich": -9.7, "Kärnten": -11.8}


def _texte(topic):
    """Alles, was der Fakt behauptet; Trigger und Formulierungen sind Eingaben."""
    f = FAKTEN[topic][1]
    return " | ".join([f.get("scope", ""), f["headline"], f["source_label"],
                       *(str(v) for v in f["data"].values()),
                       *(n for n in f["context_notes"]
                         if not n.startswith("Korrigiert"))])


def test_vermerk_nennt_keine_alte_zahl():
    """Der Vermerk landet im Prompt; dort würde die alte Zahl zur Antwort."""
    for topic in (*NEU, GTS, ANTEILE):
        vermerk = [n for n in FAKTEN[topic][1]["context_notes"]
                   if n.startswith("Korrigiert")]
        assert len(vermerk) == 1
        assert not re.search(r"\d+(?:,\d+)? ?(?:%|Mio)", vermerk[0])


def _komma(zahl, stellen=1):
    return f"{zahl:.{stellen}f}".replace(".", ",")


def _punkte(zahl):
    return f"{zahl:,}".replace(",", ".")


def _quote(zeile):
    aps, aps_gts, ahs, ahs_gts = zeile
    return 100 * (aps_gts + ahs_gts) / (aps + ahs)


def _belege(claim, datei):
    treffer = asyncio.run(SUCHE[datei]({"original_claim": claim}))["results"]
    terme = synthesizer._prompt_claim_terms({}, claim)
    return synthesizer.nach_claim_abdeckung(treffer, terme), terme


def _themen(claim, datei):
    return [r["topic"] for r in _belege(claim, datei)[0]]


# --- Ganztagsschule ----------------------------------------------------------

def test_abschrift_der_anfragebeantwortung_geht_auf():
    assert tuple(map(sum, zip(*AB_18340.values()))) == AB_GESAMT


def test_laenderquoten_folgen_der_anfragebeantwortung():
    text = FAKTEN[GTS_LAND][1]["data"]["anteil_je_bundesland"]
    genannt = re.findall(r"([A-ZÄÖÜ][a-zäöü]+) (\d+,\d) %", text)
    assert genannt == [
        (land, _komma(_quote(z))) for land, z in
        sorted(AB_18340.items(), key=lambda x: -_quote(x[1]))]


def test_wien_ist_eine_knappe_mehrheit():
    aps, aps_gts, ahs, ahs_gts = AB_18340["Wien"]
    assert 50 < 100 * aps_gts / aps < _quote(AB_18340["Wien"]) < 52
    fakt = FAKTEN[GTS_LAND][1]
    assert "In Wien besucht mehr als die Hälfte" in fakt["headline"]
    assert "(51,3 %), das ist eine knappe Mehrheit" in fakt["headline"]
    assert (f"{_punkte(aps_gts + ahs_gts)} von {_punkte(aps + ahs)}"
            in fakt["data"]["wien"])
    assert f"({_komma(100 * aps_gts / aps, 2)} %)" in fakt["data"]["wien"]


def test_quote_fuer_oesterreich():
    aps, aps_gts, _, _ = AB_GESAMT
    text = _texte(GTS)
    assert f"{_komma(_quote(AB_GESAMT))} %" == "30,9 %"
    assert "30,9 % der Schülerinnen und Schüler" in text
    assert f"nur an den Pflichtschulen {_komma(100 * aps_gts / aps)} %" in text


# --- Verkehr -----------------------------------------------------------------

def test_verlauf_folgt_der_inventur():
    text = FAKTEN[VERLAUF][1]["data"]["entwicklung"]
    genannt = dict(re.findall(r"(\d{4}) (\d+,\d)[;.]", text))
    assert genannt == {str(j): _komma(w / 1000) for j, w in UBA.items()}
    for jahr, satz in ((2005, "seit 2005 -21 %"), (1990, "seit 1990 +42 %")):
        assert satz in text
        assert f"{100 * (UBA[2024] / UBA[jahr] - 1):+.0f} %" in satz


def test_anteile_folgen_dem_umweltbundesamt():
    d = FAKTEN[ANTEILE][1]["data"]
    assert d["co2_verkehr_at_2024_mio_t"] == round(UBA[2024] / 1000, 1)
    assert d["anteil_verkehr_an_thg_at_pct_2024"] == round(100 * 19.5 / 66.6)
    assert (d["anteil_pkw_an_verkehrs_co2_pct_2024"],
            d["anteil_schwere_nutzfahrzeuge_an_verkehrs_co2_pct_2024"],
            d["anteil_leichte_nutzfahrzeuge_an_verkehrs_co2_pct_2024"]) == tuple(
        round(100 * w / UBA_SUMME) for w in (UBA_PKW, UBA_SNF, UBA_LNF))
    kopf = FAKTEN[ANTEILE][1]["headline"]
    assert "Pkw verursachen in Österreich mehr als die Hälfte" in kopf
    assert "(64 %)" in kopf


def test_verkehr_ist_nicht_der_groesste_sektor():
    """Energie und Industrie liegen mit 29,0 Mio. t darüber."""
    assert "größter Sektor" not in _texte(ANTEILE)


# --- Offene Stellen ----------------------------------------------------------

def test_stellenmeldungen_je_land():
    text = FAKTEN[STELLEN_LAND][1]["data"]["stellenmeldungen_je_bundesland"]
    kopf = FAKTEN[STELLEN_LAND][1]["headline"]
    for land, wert in AMS_2024.items():
        assert f"{land} {wert:+.1f} %".replace(".", ",") in text
        assert f"{wert:+.1f} %".replace(".", ",") in kopf
    mehr, weniger = kopf.split("weniger in")
    for land, wert in AMS_2024.items():
        assert land in (mehr if wert > 0 else weniger)


def test_meldungen_und_bestand_sind_getrennt():
    assert "neu gemeldeten Stellen" in FAKTEN[STELLEN_LAND][1]["data"]["context"]
    assert "Bestand sofort verfügbarer Stellen" in _texte(STELLEN_LAND)


# --- Verbrauchsdatum ---------------------------------------------------------

def test_verbrauchsdatum_sagt_was_zu_tun_ist():
    fakt = FAKTEN[DATUM][1]
    assert "soll man ein Lebensmittel nicht mehr essen" in fakt["headline"]
    assert "Artikel 24 Absatz 1" in fakt["data"]["regel"]
    assert "gilt ein Lebensmittel als nicht sicher" in fakt["data"]["regel"]
    assert "Mindesthaltbarkeitsdatum" not in fakt["headline"]


# --- Für alle vier -----------------------------------------------------------

@pytest.mark.parametrize("topic, alt", [
    (GTS, "33 %"), (GTS, "70 %"), (GTS, "Vorarlberg"), (GTS, "45 %"),
    (GTS, "EU-Vergleich"), (GTS_LAND, "70 %"), (GTS_LAND, "12 %"),
    (ANTEILE, "22.9"), (ANTEILE, "22,9"), (ANTEILE, "27,8"),
    (ANTEILE, "42 %"), (ANTEILE, "33 %"), (ANTEILE, "3 % der Verkehrs"),
    (VERLAUF, "27,8"), (VERLAUF, "18 %"),
])
def test_falsche_oder_unbelegte_angabe_ist_weg(topic, alt):
    assert alt not in _texte(topic)


@pytest.mark.parametrize("topic, muster", [
    (STELLEN, r"Kärnten|Oberösterreich|\+2,0 %"),
    (ANTEILE, r"\b1990\b|\b2005\b"),
    (GTS, r"Vorarlberg|Burgenland|Steiermark"),
])
def test_ausnahme_steht_nur_im_eigenen_beleg(topic, muster):
    assert not re.search(muster, _texte(topic))


@pytest.mark.parametrize("topic, claim", [
    (t, c) for t in NEU for c in FAKTEN.get(t, (0, {}))[1].get(
        "claim_phrasings_handled", [])])
def test_eigener_beleg_steht_vorne(topic, claim):
    """Nur das erste Ergebnis bekommt das große Zeichenbudget."""
    assert _themen(claim, FAKTEN[topic][0])[0] == topic


@pytest.mark.parametrize("datei, claim, noetig", [
    ("lebensmittel_pack.json",
     "Kann man Hackfleisch nach dem Verbrauchsdatum noch braten?",
     ["soll man ein Lebensmittel nicht mehr essen", "nicht sicher"]),
    ("lebensmittel_pack.json",
     "Abgelaufenes Faschiertes ist kein Problem",
     ["soll man ein Lebensmittel nicht mehr essen"]),
    ("iqs_bildung.json", "In Wien sind 70 % der Kinder in einer Ganztagsschule",
     ["(51,3 %)", "knappe Mehrheit"]),
    ("iqs_bildung.json", "Vorarlberg ist bei der Ganztagsschule Schlusslicht",
     ["Vorarlberg sind es 41,5 %", "Tirol 16,3 % (niedrigster Anteil)"]),
    ("transport_at.json", "Seit 2005 ist beim Verkehr in Österreich nichts besser geworden, die Emissionen steigen",
     ["seit 2005 um 21 % gesunken", "gegenüber 1990 (13,8 Mio. t) um 42 % gestiegen"]),
    ("transport_at.json", "Autos machen in Österreich 42 % der Emissionen im Verkehr aus",
     ["mehr als die Hälfte der Verkehrsemissionen (64 %)"]),
    ("ams_wifo.json", "In Kärnten sind 2024 mehr offene Stellen gemeldet worden",
     ["weniger in Kärnten (-11,8 %)"]),
    ("ams_wifo.json", "Die Zahl der offenen Stellen ist 2024 in Vorarlberg gestiegen",
     ["Vorarlberg (+1,5 %)"]),
])
def test_prompt_fenster_enthaelt_die_antwort(datei, claim, noetig):
    """Das Modell sieht nur einen Ausschnitt, gewählt nach Claim-Wörtern."""
    belege, terme = _belege(claim, datei)
    prompt = " ".join(
        synthesizer._claim_centered_truncate(
            belege[0][feld], terme, synthesizer.prompt_budget(feld, 0))
        for feld in ("display_value", "description"))
    for stelle in noetig:
        assert stelle in prompt, prompt


@pytest.mark.parametrize("claim", [
    "Lebensmittel nach MHD wegwerfen ist Pflicht",
    "Wir haben zu viel Strom, den wir bis 2030 verbrauchen müssen",
    "Die Frist für das Fischereiabkommen ist abgelaufen",
    "In Wien fehlen Kindergartenplätze am Nachmittag",
    "Wien hat die meisten Volksschulen",
    "Die Verkehrsemissionen in Deutschland sind hoch",
    "In Wien gab es seit 2005 weniger Verkehrstote",
    "Der Verkehr auf der Tauernautobahn hat zugenommen",
    "In Tirol gibt es weniger Lehrstellen als Bewerber",
    "In Wien ist die Arbeitslosigkeit 2024 gestiegen",
])
def test_neue_belege_ziehen_keine_fremden_claims_an(claim):
    gefunden = [t for t in NEU
                if t in FAKTEN
                and substring_or_composite_match(FAKTEN[t][1], claim.lower())]
    assert gefunden == []


def test_neue_belege_kommen_nur_ueber_trigger():
    """Zwei der Dienste suchen sonst auch nach Ähnlichkeit (Modell)."""
    for topic in (GTS_LAND, STELLEN_LAND):
        assert FAKTEN[topic][1]["nur_exakt"] is True
