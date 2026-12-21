"""Die 28 toten kuratierten Links aus Messung U (1.12.2026), Teil B5.

Messung U ("Links in den Verdicts immer abrufbar") fand 28 tote URLs in
kuratierten Feldern: 12 im angezeigten ``source_url``, 16 im
``secondary_url``. Der wöchentliche Wächter kannte nur 5 davon, weil er
Soft-404 (Fehlerseite mit HTTP 200), Weiterleitungen auf die Startseite und
404 hinter einer Bot-Sperre nicht als tot erkennt.

Jede URL wurde am 2.12.2026 im Browser nachgeprüft: alle 28 sind weiter tot.
Ersetzt wurde nur, wo der neue Link beim selben Herausgeber die Aussage des
Fakts trägt (Seitentext gelesen, nicht nur der Titel). Sonst ist der Link
geparkt, mit Grund, in ``tools/url_bekannt_tot.json``.

    12 ersetzt   Nachfolgeseite beim selben Herausgeber
    16 geparkt   12 neu, 4 waren schon geparkt (NABU, ACSM x2, Amnesty)

## Drei Parkplätze sind eigentlich Inhaltsfragen

Bei drei Fakten gibt es die Quelle unter neuer Adresse, aber sie widerspricht
der Zahl im Fakt. Ein Ersatzlink würde die falsche Zahl beglaubigen:

  * SEM-Asylstatistik März 2026, Tabelle 7-21: 4.743 Asylgesuche im ersten
    Quartal, der Fakt ``dach_asyl_vergleich_2026`` nennt rund 5.800.
  * EU-Studie Broadband Coverage 2023: 5G für 89,3 % der Haushalte, 73,7 %
    nur auf dem Land; der Fakt ``5g_telekom_qos_2026`` nennt 73 % der
    Bevölkerung.
  * Drei DIW-Wochenberichte, die der Wohnungs- und der Erbschaftsfakt
    zitieren, findet die DIW-Suche unter diesen Titeln nicht.

Diese Korrekturen sind nicht Teil von B5; sie stehen im PR als Folgepunkt.

Keine Netzabfrage in diesen Tests.
"""

import json
from pathlib import Path

import pytest

BACKEND = Path(__file__).resolve().parents[1]
DATA = BACKEND / "data"

#: Felder, deren URL das Frontend als Link zeigt (K1 und K1s der Messung).
ANGEZEIGT = {"source_url", "url", "secondary_url"}

#: (Datei, toter Link, Ersatz) — jeder Ersatz am 2.12.2026 im Browser
#: aufgerufen und im Seitentext gegen die Aussage des Fakts gelesen.
ERSETZT = [
    # "Rhinoviruses are the most frequent cause of colds", >200 Atemwegsviren.
    ("alltags_mythen_pack.json",
     "https://www.cdc.gov/dotw/common-cold/index.html",
     "https://www.cdc.gov/common-cold/about/index.html"),
    # ADDM-Tabelle: 2020 27,6 pro 1.000 = 1 in 36; 2022 1 in 31 (3,2 %, seit B).
    ("inklusion_pack.json",
     "https://www.cdc.gov/ncbddd/autism/data.html",
     "https://www.cdc.gov/autism/data-research/index.html"),
    # "Auch brauner Zucker ... sind so ungünstig wie Haushaltszucker".
    ("ernaehrungs_pack.json",
     "https://www.dge.de/wissenschaft/referenzwerte/kohlenhydrate-ballaststoffe/",
     "https://www.dge.de/gesunde-ernaehrung/gut-essen-und-trinken/"
     "dge-empfehlungen/suesses-salziges-und-fettiges/"),
    # BfR-Mitteilung 062/2026: EFSA bestätigt ADI 40 mg/kg, Krebsverdacht
    # nicht bestätigt.
    ("gesundheits_autoritaeten_pack.json",
     "https://www.bfr.bund.de/de/aspartam.html",
     "https://www.bfr.bund.de/mitteilung/"
     "neubewertung-von-aspartam-als-lebensmittelzusatzstoff/"),
    # BGStG: Diskriminierung durch Barrieren, Zumutbarkeit, Schadenersatz.
    ("inklusion_pack.json",
     "https://www.bmsgpk.gv.at/themen/menschen-mit-behinderungen/"
     "bundes-behindertengleichstellungsgesetz.html",
     "https://www.sozialministerium.gv.at/Themen/Soziales/"
     "Menschen-mit-Behinderungen/Behindertengleichstellung.html"),
    # Reha-Geld für ab 1.1.1964 Geborene bei vorübergehender Invalidität.
    ("sozialstaat_pack.json",
     "https://www.pv.at/cdscontent/?contentid=10007.815841",
     "https://www.pv.at/web/pension/pensionsarten/"
     "invaliditaets-und-berufsunfaehigkeitspension/"
     "rehabilitationsgeld-umschulungsgeld"),
    # PEGA-Endbericht angenommen; PL, HU, GR, ES. (Datum: 8.5.2023.)
    ("datenschutz_pack.json",
     "https://www.europarl.europa.eu/committees/en/pega/home/highlights",
     "https://www.europarl.europa.eu/news/en/press-room/20230505IPR84901/"
     "spyware-meps-sound-alarm-on-threat-to-democracy-and-demand-reforms"),
    # Dieselbe Seite; die Wissenschaft ist ins BMFWF gewandert.
    ("eter.json",
     "https://www.bmwet.gv.at/bmafjgvat/wissenschaft/hochschulsystem/"
     "hochschulstatistik-unidata.html",
     "https://www.bmfwf.gv.at/wissenschaft/hochschulsystem/"
     "hochschulstatistik-unidata.html"),
    # "zwischen 45 und 74 ... e-card automatisch", ab 40 freiwillig.
    ("onkologie_pack.json",
     "https://www.frueh-erkennen.at/fuer-aerztinnen/zielgruppe/",
     "https://www.frueh-erkennen.at/fuer-wen-ist-das-programm/"),
    # "Bereits am 7. Juli 2023 ... Absichtserklärung", Joint Declaration.
    ("sicherheitspolitik_pack.json",
     "https://www.bmlv.gv.at/aktuelles/aktuell/2023_07_07_essi.html",
     "https://www.bmlv.gv.at/cms/artikel.php?ID=12017"),
    # wienwohnen.at war ein Tippfehler-Domain; "rund 220.000 Gemeindewohnungen".
    ("wohnen_pack.json",
     "https://www.wienwohnen.at/zahlen-und-fakten.html",
     "https://www.wienerwohnen.at/info/ueber-uns.html"),
    # dgss.org (Zertifikat abgelaufen) heißt heute Deutsche Schmerzgesellschaft;
    # statt der Startseite die LONTS-Seite der Fachgesellschaft.
    ("awmf.json",
     "https://www.dgss.org",
     "https://www.schmerzgesellschaft.de/topnavi/patienteninformationen/"
     "leitlinien-zur-schmerzbehandlung/lonts"),
]

#: (Datei, toter Link) — tot, aber ohne Ersatz, der die Aussage trägt.
GEPARKT_NEU = [
    ("arbeitsmarkt_pack.json",
     "https://www.iab.de/publikationen/publikation/?id=12693935"),
    ("geschichte_pack.json",
     "https://www.history.com/news/columbus-flat-earth-myth"),
    ("ernaehrungs_pack.json",
     "https://www.bfr.bund.de/de/oekologische_lebensmittel-3787.html"),
    ("inklusion_pack.json",
     "https://www.bmsgpk.gv.at/themen/gesundheit/psychische-gesundheit/adhs.html"),
    ("wohnen_pack.json",
     "https://www.diw.de/de/diw_01.c.598389.de/publikationen/wochenberichte/"
     "2018_31_4/airbnb-und-die-wohnungsknappheit-in-berlin.html"),
    ("wohnen_pack.json",
     "https://www.diw.de/de/diw_01.c.871832.de/publikationen/wochenberichte/"
     "2024_18_2/mietpreisbremse_in_deutschland.html"),
    ("wirtschaftspolitik_pack.json",
     "https://www.diw.de/de/diw_01.c.617858.de/publikationen/wochenberichte/"
     "2018_29_4/erbschaft_und_schenkungsteuer__erhebliches_aufkommenspotential"
     "_trotz_eines_freibetrag-_und_verguenstigungssystems.html"),
    ("bildung_pack.json",
     "https://www.apa.org/topics/cognitive-neuroscience/mozart-effect"),
    ("dach_factbook.json",
     "https://www.sem.admin.ch/sem/de/home/asyl.html"),
    ("tech_ki_pack.json",
     "https://digital-strategy.ec.europa.eu/en/library/"
     "broadband-coverage-europe-2023"),
    ("verschwoerungen_pack.json",
     "https://www.reuters.com/article/"
     "uk-factcheck-coronavirus-bill-gates-micr-idUSKBN23J2L1"),
    ("who_hearing.json",
     "https://www.ehima.com/eurotrak/"),
]

#: Schon vor B5 geparkt, am 2.12.2026 im Browser erneut tot (403/404).
GEPARKT_ALT = [
    ("energie_klima_pack.json",
     "https://bergenhusen.nabu.de/forschung/windenergie-und-voegel/index.html"),
    ("sport_fitness_pack.json",
     "https://www.acsm.org/all-blog-posts/certification-blog/"
     "acsm-certified-blog/2018/03/27/listening-to-the-pain"),
    ("sport_fitness_pack.json",
     "https://www.acsm.org/blog-detail/acsm-blog/2018/03/14/lean-body-mass"),
    ("religionsgemeinschaften_pack.json",
     "https://www.amnesty.org/en/documents/asa01/4030/2021/en/"),
]

GEPARKT = GEPARKT_NEU + GEPARKT_ALT

#: Nach B5 mit korrigiertem Fakt ersetzt (B, 21.12.2026, Leitstand-Issue #10,
#: ``test_inhalt_b5_zahlen.py``). Für diese gilt nicht mehr "geparkt",
#: sondern "aus den Daten und aus der Parkliste verschwunden".
SPAETER_ERSETZT = {
    "https://www.iab.de/publikationen/publikation/?id=12693935",
    "https://www.history.com/news/columbus-flat-earth-myth",
    "https://www.diw.de/de/diw_01.c.598389.de/publikationen/wochenberichte/"
    "2018_31_4/airbnb-und-die-wohnungsknappheit-in-berlin.html",
    "https://www.diw.de/de/diw_01.c.871832.de/publikationen/wochenberichte/"
    "2024_18_2/mietpreisbremse_in_deutschland.html",
    "https://www.diw.de/de/diw_01.c.617858.de/publikationen/wochenberichte/"
    "2018_29_4/erbschaft_und_schenkungsteuer__erhebliches_aufkommenspotential"
    "_trotz_eines_freibetrag-_und_verguenstigungssystems.html",
    "https://www.sem.admin.ch/sem/de/home/asyl.html",
    "https://digital-strategy.ec.europa.eu/en/library/"
    "broadband-coverage-europe-2023",
    "https://www.reuters.com/article/"
    "uk-factcheck-coronavirus-bill-gates-micr-idUSKBN23J2L1",
}
GEPARKT_OFFEN = [(d, u) for d, u in GEPARKT if u not in SPAETER_ERSETZT]
GEPARKT_NEU_OFFEN = [(d, u) for d, u in GEPARKT_NEU if u not in SPAETER_ERSETZT]
ALLE_TOTEN = [(d, a) for d, a, _n in ERSETZT] + GEPARKT

BEKANNT = json.loads((BACKEND / "tools" / "url_bekannt_tot.json")
                     .read_text(encoding="utf-8"))["tot"]


def _angezeigte_urls(o, datei, aus=None):
    """{url: {datei, ...}} für alle Werte in angezeigten Feldern."""
    aus = {} if aus is None else aus
    if isinstance(o, dict):
        for k, v in o.items():
            if k in ANGEZEIGT and isinstance(v, str):
                aus.setdefault(v, set()).add(datei)
            else:
                _angezeigte_urls(v, datei, aus)
    elif isinstance(o, list):
        for v in o:
            _angezeigte_urls(v, datei, aus)
    return aus


def _alle_angezeigten():
    aus = {}
    for p in sorted(DATA.glob("*.json")):
        _angezeigte_urls(json.loads(p.read_text(encoding="utf-8")), p.name, aus)
    return aus


ANGEZEIGTE = _alle_angezeigten()


def _fakt_mit(datei, url):
    """Das Objekt, in dem ``url`` in einem angezeigten Feld steht."""
    def such(o):
        if isinstance(o, dict):
            if any(o.get(k) == url for k in ANGEZEIGT):
                return o
            for v in o.values():
                if (r := such(v)) is not None:
                    return r
        elif isinstance(o, list):
            for v in o:
                if (r := such(v)) is not None:
                    return r
        return None
    return such(json.loads((DATA / datei).read_text(encoding="utf-8")))


# --------------------------------------------------------------------------
# Das Kernkriterium: kein toter Link wird ungeparkt angezeigt
# --------------------------------------------------------------------------

@pytest.mark.parametrize("datei,url", ALLE_TOTEN)
def test_kein_toter_link_steht_ungeparkt_in_einem_angezeigten_feld(datei, url):
    if url in ANGEZEIGTE:
        assert url in BEKANNT, (
            f"{url} steht in {sorted(ANGEZEIGTE[url])} und ist weder ersetzt "
            "noch in tools/url_bekannt_tot.json geparkt")


def test_die_liste_ist_die_der_messung():
    """28 URLs, jede genau einmal: 12 ersetzt, 16 geparkt."""
    urls = [u for _d, u in ALLE_TOTEN]
    assert len(urls) == 28
    assert len(set(urls)) == 28
    assert (len(ERSETZT), len(GEPARKT_NEU), len(GEPARKT_ALT)) == (12, 12, 4)


# --------------------------------------------------------------------------
# Die Ersetzungen
# --------------------------------------------------------------------------

@pytest.mark.parametrize("datei,alt,neu", ERSETZT)
def test_toter_link_ist_aus_allen_angezeigten_feldern_weg(datei, alt, neu):
    assert alt not in ANGEZEIGTE, sorted(ANGEZEIGTE.get(alt, ()))


@pytest.mark.parametrize("datei,alt,neu", ERSETZT)
def test_ersatz_steht_in_der_richtigen_datei(datei, alt, neu):
    assert datei in ANGEZEIGTE.get(neu, set()), neu


@pytest.mark.parametrize("datei,alt,neu", ERSETZT)
def test_ersatz_ist_nicht_selbst_geparkt(datei, alt, neu):
    assert neu not in BEKANNT


def test_ersetzte_links_stehen_nicht_mehr_in_der_parkliste():
    assert not {a for _d, a, _n in ERSETZT} & set(BEKANNT)


# --------------------------------------------------------------------------
# Das Geparkte
# --------------------------------------------------------------------------

@pytest.mark.parametrize("datei,url", GEPARKT_OFFEN)
def test_geparkter_link_ist_begruendet(datei, url):
    assert url in BEKANNT, url
    eintrag = BEKANNT[url]
    assert len(eintrag.get("grund") or "") > 30, url
    assert datei in eintrag.get("dateien", []), (url, eintrag.get("dateien"))


@pytest.mark.parametrize("datei,url", GEPARKT_NEU_OFFEN)
def test_neuer_parkplatz_traegt_pruefdatum_und_beginn(datei, url):
    eintrag = BEKANNT[url]
    assert eintrag.get("geprueft") == "2026-12-02", url
    assert eintrag.get("seit") == "2026-12-01", url


@pytest.mark.parametrize("datei,url", GEPARKT_OFFEN)
def test_geparkter_link_steht_noch_in_den_daten(datei, url):
    """Geparkt heißt: sichtbar offen, nicht still entfernt."""
    assert datei in ANGEZEIGTE.get(url, set()), url


@pytest.mark.parametrize("datei,url", GEPARKT_OFFEN)
def test_geparkter_fakt_hat_einen_zweiten_beleg_ausserhalb_der_parkliste(
        datei, url):
    fakt = _fakt_mit(datei, url)
    assert fakt is not None, url
    andere = {fakt.get(k) for k in ANGEZEIGT} - {None, url}
    assert andere, f"{url}: der Fakt hat keinen zweiten Beleg"
    assert andere - set(BEKANNT), f"{url}: alle Belege des Fakts sind geparkt"


def test_spaeter_ersetzte_sind_aus_daten_und_parkliste_verschwunden():
    """Die Inhaltskonflikte, die B5 hier geparkt hatte (SEM, EU-5G, DIW,
    IAB, Reuters, history.com), sind seit B mit korrigiertem Fakt ersetzt;
    die Zahlen prüft ``test_inhalt_b5_zahlen.py``."""
    assert SPAETER_ERSETZT <= {u for _d, u in GEPARKT_NEU}
    assert not SPAETER_ERSETZT & set(ANGEZEIGTE)
    assert not SPAETER_ERSETZT & set(BEKANNT)
