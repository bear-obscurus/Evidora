"""URL-Waechter: prueft, was Evidora anzeigt, und erkennt, was ein Browser sieht.

Anlass: Messung U vom 1.12.2026 (`Evidora Dokumente/links_abrufbar_2026-12-01/`).
Von 28 toten kuratierten Belegen kannte der woechentliche Waechter 5:

    12  antworteten mit 200 — Startseite (BfR, BMSGPK, history.com) oder
        Fehlerseite mit Status 200 (DIW, BMLV, PV)
     5  antworteten nach dem 404 mit einer Bot-Sperre — der Waechter
        meldete sie als "wieder erreichbar" (CDC x2, ACSM x2, NABU)
        dazu 53 von 59 "Toten" im Alarm: Referenzen in MITRE/CORDIS, die
        Evidora nie anzeigt
        Tier 2 lief nie (der Cron hatte kein --tier), Tier 3 nur 0,5 % —
        2.914 ClaimReview-URLs lagen auf toten Logically-Domains
        `--live` sah nur die Belege, nicht die Quellenliste (90 % der
        angezeigten Links), und jede Woche dieselben 30 Claims

Keine Netzabfrage in diesen Tests: httpx.MockTransport und Attrappen.
"""

import asyncio
import datetime
import importlib.util
import json
import sys
from pathlib import Path

import httpx
import pytest

BACKEND = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BACKEND))
sys.path.insert(0, str(BACKEND / "tools"))

_spec = importlib.util.spec_from_file_location("check_urls_u", BACKEND / "tools" / "check_urls.py")
cu = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(cu)

DATA = str(BACKEND / "data")
HEUTE = datetime.date.today()


# --------------------------------------------------------------------------
# Erkennung: Startseite und Fehlerseite mit Status 200
# --------------------------------------------------------------------------

@pytest.mark.parametrize("titel", [
    "404 - page not found / seite nicht gefunden",                    # DIW
    "bundesministerium für landesverteidigung - seite nicht gefunden - fehler 404",
    "404-seite | pensionsversicherung",                                # PV
    "page not found | shaping europe’s digital future",                # EU
    "error 404 | committees | european parliament",
    "doctolib 404",
    "server-fehler 404: dokument nicht gefunden",
])
def test_gemessene_fehlerseiten_werden_erkannt(titel):
    assert cu.ist_soft404_titel(titel)


@pytest.mark.parametrize("titel", [
    "antrag 404 | parlament österreich",       # A/404 ist ein Antrag
    "error handling in python",
    "evaluation der bürgergeld-reform - iab",
    "",
])
def test_lebende_seiten_sind_keine_fehlerseite(titel):
    assert not cu.ist_soft404_titel(titel)


def test_nur_der_titel_entscheidet_nicht_das_h1():
    """FTC: lebende Seite mit verstecktem <h1>Page Not Found</h1> im Geruest."""
    html = ("<html><head><title>Multi-Level Marketing Businesses | Consumer Advice"
            "</title></head><body><h1>Page Not Found</h1><h1>MLM</h1></body></html>")
    r = cu.werte_seite_aus({"url": "https://consumer.ftc.gov/articles/x", "status": 200,
                            "final_url": "https://consumer.ftc.gov/articles/x"}, html)
    assert not r["soft404"] and cu.ist_abrufbar(r) and not cu.ist_tot(r)


@pytest.mark.parametrize("url,ziel,erwartet", [
    ("https://www.bfr.bund.de/de/aspartam.html", "https://www.bfr.bund.de/", True),
    ("https://www.bmsgpk.gv.at/themen/x.html", "https://www.sozialministerium.gv.at", True),
    ("https://www.history.com/news/columbus-flat-earth-myth", "https://www.history.de/", True),
    ("https://www.ehima.com/eurotrak/", "https://hearingyou.org/", True),
    ("https://www.blick.ch/politik/alt-id21557830.html",
     "https://www.blick.ch/politik/ahv-pk-und-krankenkasse-was-sich-2026-aendert/8mrrq2p", False),
    ("https://www.dgss.org", "https://www.dgss.org/", False),       # war schon Startseite
    ("https://www.bmi.gv.at/x/start.aspx", "https://www.bmi.gv.at/?suche=x", False),
    ("https://example.org/a", None, False),
])
def test_startseite(url, ziel, erwartet):
    assert cu.ist_startseite(url, ziel) is erwartet


def test_startseite_und_fehlerseite_sind_tot():
    assert cu.ist_tot({"url": "u", "status": 200, "startseite": True})
    assert cu.ist_tot({"url": "u", "status": 200, "soft404": True})


def test_pruefseite_mit_200_ist_weder_tot_noch_abrufbar():
    r = cu.werte_seite_aus({"url": "https://register.awmf.org/de/x", "status": 200,
                            "final_url": "https://register.awmf.org/de/x"},
                           "<title>Just a moment...</title>")
    assert r["bot_wall"] and not cu.ist_tot(r) and not cu.ist_abrufbar(r)


def _client(handler):
    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


def test_check_one_sieht_die_fehlerseite_hinter_der_200():
    """Durchgang durch check_one: HEAD 200, danach liest er die Seite."""
    def handler(req):
        return httpx.Response(200, headers={"content-type": "text/html"},
                              text="<title>404 - Page not found</title>")

    async def lauf():
        async with _client(handler) as c:
            return await cu.check_one(c, asyncio.Semaphore(1), "https://www.diw.de/de/a.html")
    r = asyncio.run(lauf())
    assert r["status"] == 200 and r["soft404"] and cu.ist_tot(r)


def test_check_one_sieht_die_umleitung_auf_die_startseite():
    def handler(req):
        if req.url.path != "/":
            return httpx.Response(301, headers={"location": "https://www.bfr.bund.de/"})
        return httpx.Response(200, headers={"content-type": "text/html"},
                              text="<title>Bundesinstitut für Risikobewertung</title>")

    async def lauf():
        async with _client(handler) as c:
            return await cu.check_one(c, asyncio.Semaphore(1), "https://www.bfr.bund.de/de/aspartam.html")
    r = asyncio.run(lauf())
    assert r["startseite"] and cu.ist_tot(r)


def test_check_one_laesst_eine_lebende_seite_leben():
    def handler(req):
        return httpx.Response(200, headers={"content-type": "text/html"},
                              text="<title>Evaluation der Bürgergeld-Reform - IAB</title>")

    async def lauf():
        async with _client(handler) as c:
            return await cu.check_one(c, asyncio.Semaphore(1), "https://iab.de/projekte/x/")
    r = asyncio.run(lauf())
    assert cu.ist_abrufbar(r) and not cu.ist_tot(r)


# --------------------------------------------------------------------------
# Was geprueft wird: das, was angezeigt wird
# --------------------------------------------------------------------------

def test_referenzen_nur_in_generierten_caches_werden_nicht_geprueft(tmp_path):
    """53 von 59 Toten im Alarm vom 30.11. standen nur in MITRE/CORDIS."""
    (tmp_path / "pack.json").write_text(json.dumps(
        {"f": [{"source_url": "https://unser.test/beleg"},
                {"source_url": "https://geteilt.test/x"}]}))
    (tmp_path / "mitre_attack.json").write_text(json.dumps(
        {"refs": ["https://fremd.test/blog", "https://geteilt.test/x"]}))
    assert "mitre_attack.json" in cu.GENERIERTE_CACHES
    urls = cu.collect_urls("1", str(tmp_path))["tier1"]
    assert urls == {"https://unser.test/beleg", "https://geteilt.test/x"}


def test_tier2_wird_voll_geprueft():
    assert cu.TIER_2_SAMPLE_RATIO == 1.0


def test_der_cron_prueft_alle_stufen():
    zeilen = [z for z in (BACKEND.parent / "crontab.prod").read_text().splitlines()
              if "check_urls.py" in z and not z.lstrip().startswith("#")]
    assert len(zeilen) == 1 and "--tier all" in zeilen[0]


def test_hoechstens_zwei_abrufe_je_host(monkeypatch):
    jetzt, spitze = {}, {}

    async def langsam(client, sem, url):
        h = cu._host(url)
        jetzt[h] = jetzt.get(h, 0) + 1
        spitze[h] = max(spitze.get(h, 0), jetzt[h])
        await asyncio.sleep(0.01)
        jetzt[h] -= 1
        return {"url": url, "status": 200}
    monkeypatch.setattr(cu, "check_one", langsam)
    urls = {f"https://www.parlament.gv.at/x/{i}" for i in range(12)} | {"https://a.test/"}
    asyncio.run(cu.check_urls(urls, concurrency=20))
    assert spitze["www.parlament.gv.at"] == cu.JE_HOST == 2


# --------------------------------------------------------------------------
# Tote Domains in den grossen Dumps
# --------------------------------------------------------------------------

def test_eine_tote_domain_wird_als_ganzes_erkannt():
    async def aufloesen(h):
        if h == "www.logicallyfacts.com":
            raise cu.socket.gaierror(cu.socket.EAI_NONAME, "nodename nor servname provided")
        if h == "wackelt.test":
            raise cu.socket.gaierror(cu.socket.EAI_AGAIN, "temporary failure")
        return [("ok",)]
    urls = ({f"https://www.logicallyfacts.com/x/{i}" for i in range(5)}
            | {"https://dpa-factchecking.com/a", "https://wackelt.test/b"})
    tot = asyncio.run(cu.tote_domains(urls, aufloesen))
    assert tot == {"www.logicallyfacts.com": 5}


def test_eine_tote_domain_ist_eine_zeile_im_alarm():
    status = {"tote_domains": {"www.logicallyfacts.com": {"urls": 2818}}, "tot": {}}
    text = cu.alarm_zusatz([], ["www.logicallyfacts.com"], status)
    assert text.count("\n") == 2 and "2818 URLs" in text


# --------------------------------------------------------------------------
# Tot bleibt tot, bis der Link wieder abrufbar ist; Alter im Alarm
# --------------------------------------------------------------------------

def _lauf(monkeypatch, tmp_path, ergebnisse, vorher=None, status=None, bekannt=()):
    liste = tmp_path / "bekannt.json"
    liste.write_text(json.dumps({"tot": {u: {"dateien": ["x.json"], "seit": "2026-11-02"}
                                         for u in bekannt}}))
    stand = tmp_path / "stand.json"
    if vorher is not None:
        stand.write_text(json.dumps({"stand": "2026-11-23", "tot": vorher}))
    if status is not None:
        (tmp_path / cu.STATUS_DATEI).write_text(json.dumps(status))
    monkeypatch.setattr(cu, "collect_urls", lambda tier, d: {"tier1": {r["url"] for r in ergebnisse}})
    monkeypatch.setattr(cu, "herkunft", lambda d: {r["url"]: ["pack.json"] for r in ergebnisse})

    async def gepruefte(urls, concurrency=20):
        return ergebnisse
    monkeypatch.setattr(cu, "check_urls", gepruefte)
    gesendet = []
    monkeypatch.setattr(cu, "post_alert", lambda w, titel, text: gesendet.append((titel, text)))
    args = type("A", (), dict(data_dir=DATA, tier="1", live=0, out=None, backend="", api_key=None,
                              concurrency=4, bekannt=str(liste), schreibe_bekannt=False,
                              stand=str(stand), alert_webhook="https://example.invalid"))()
    rc = asyncio.run(cu.main_async(args))
    return rc, gesendet, json.loads((tmp_path / cu.STATUS_DATEI).read_text())


CDC = "https://www.cdc.gov/dotw/common-cold/index.html"


def test_404_hinter_403_ist_nicht_wieder_da(monkeypatch, tmp_path, capsys):
    """CDC: 23.11. 404, 30.11. 403 mit "Access Denied" — der Waechter sagte
    "wieder erreichbar", der Browser zeigte "Page Not Found"."""
    rc, gesendet, status = _lauf(monkeypatch, tmp_path,
                                 [{"url": CDC, "status": 403, "titel": "access denied"}],
                                 vorher=[CDC])
    aus = capsys.readouterr().out
    assert "0 wieder erreichbar" in aus and "WIEDER DA" not in aus
    assert CDC in json.loads((tmp_path / "stand.json").read_text())["tot"]
    assert status["tot"][CDC]["bestaetigt"] is True
    assert rc == 0 and not gesendet


@pytest.mark.parametrize("r", [
    {"status": 503}, {"status": None, "error": "ReadTimeout"},
    {"status": 200, "bot_wall": True},
])
def test_auch_stoerung_und_pruefseite_beleben_nicht(monkeypatch, tmp_path, capsys, r):
    rc, _, _ = _lauf(monkeypatch, tmp_path, [{"url": CDC, **r}], vorher=[CDC])
    assert "0 wieder erreichbar" in capsys.readouterr().out


def test_wirklich_abrufbar_ist_wieder_da(monkeypatch, tmp_path, capsys):
    _lauf(monkeypatch, tmp_path, [{"url": CDC, "status": 200}], vorher=[CDC])
    assert "1 wieder erreichbar" in capsys.readouterr().out


def test_eine_startseite_wird_als_neu_tot_gemeldet(monkeypatch, tmp_path):
    rc, gesendet, status = _lauf(
        monkeypatch, tmp_path,
        [{"url": "https://www.bfr.bund.de/de/aspartam.html", "status": 200, "startseite": True}],
        vorher=[])
    assert rc == 2 and "1 neu tote" in gesendet[0][0]
    assert status["tot"]["https://www.bfr.bund.de/de/aspartam.html"]["ursache"] == "Startseite"


def test_seit_bleibt_vom_ersten_befund(monkeypatch, tmp_path):
    alt = {"tot": {CDC: {"seit": "2026-11-09", "ursache": "404"}}}
    _, _, status = _lauf(monkeypatch, tmp_path, [{"url": CDC, "status": 404}],
                         vorher=[CDC], status=alt)
    assert status["tot"][CDC]["seit"] == "2026-11-09"


def test_ueberfaelliger_beleg_wird_einmal_gemeldet(monkeypatch, tmp_path):
    """Gemessen: zwei Links standen 36 Tage offen, ohne dass jemand gemahnt
    wurde. Ab 7 Tagen nennt der Alarm sie — einmal, nicht jede Woche."""
    seit = (HEUTE - datetime.timedelta(days=15)).isoformat()
    alt = {"tot": {CDC: {"seit": seit, "ursache": "404"}}}
    rc, gesendet, status = _lauf(monkeypatch, tmp_path, [{"url": CDC, "status": 404}],
                                 vorher=[CDC], status=alt)
    assert rc == 2 and "seit 7+ Tagen offen" in gesendet[0][0]
    assert f"offen seit {seit}" in gesendet[0][1]
    # Naechster Lauf: schon gemahnt -> still
    rc2, gesendet2, _ = _lauf(monkeypatch, tmp_path, [{"url": CDC, "status": 404}],
                              vorher=[CDC], status=status)
    assert rc2 == 0 and not gesendet2


def test_geparkte_links_werden_nicht_gemahnt(monkeypatch, tmp_path):
    seit = (HEUTE - datetime.timedelta(days=36)).isoformat()
    alt = {"tot": {CDC: {"seit": seit, "ursache": "404"}}}
    rc, gesendet, _ = _lauf(monkeypatch, tmp_path, [{"url": CDC, "status": 404}],
                            vorher=[CDC], status=alt, bekannt=[CDC])
    assert rc == 0 and not gesendet


def test_ein_frischer_toter_link_ist_noch_nicht_bestaetigt(monkeypatch, tmp_path):
    """Der Laufzeit-Schutz blendet nur aus, was zwei Laeufe bestaetigt haben."""
    _, _, status = _lauf(monkeypatch, tmp_path, [{"url": CDC, "status": 404}], vorher=[])
    assert status["tot"][CDC]["bestaetigt"] is False


def test_statusdatei_liegt_neben_dem_stand_nicht_in_getrackten_daten(monkeypatch, tmp_path):
    _lauf(monkeypatch, tmp_path, [{"url": CDC, "status": 404}], vorher=[])
    assert (tmp_path / cu.STATUS_DATEI).exists()
    assert cu.stand_pfad("data").startswith("data/_wartung/")


# --------------------------------------------------------------------------
# --live: Quellenliste mitnehmen, Auswahl wechselt
# --------------------------------------------------------------------------

def test_live_sammelt_auch_die_quellenliste(monkeypatch, tmp_path):
    claims = tmp_path / "c.json"
    claims.write_text(json.dumps({"claims": [{"id": 1, "claim": "x"}]}))
    monkeypatch.setattr(cu, "LIVE_CLAIM_FILES", [str(claims)])
    ergebnis = {"verdict": "true",
                "evidence": [{"url": "https://beleg.test/a"}],
                "raw_sources": [{"source": "PubMed", "results": [
                    {"url": "https://pubmed.ncbi.nlm.nih.gov/1/"}, {"title": "ohne url"}]}]}
    sse = f"event: result\ndata: {json.dumps(ergebnis)}\n\nevent: done\ndata: {{}}\n\n"
    echt = httpx.AsyncClient
    monkeypatch.setattr(cu.httpx, "AsyncClient",
                        lambda *a, **k: echt(transport=httpx.MockTransport(
                            lambda req: httpx.Response(200, text=sse))))
    urls = asyncio.run(cu.fetch_live_urls("https://evidora.invalid", None, 1))
    assert urls == {"https://beleg.test/a", "https://pubmed.ncbi.nlm.nih.gov/1/"}


def test_live_auswahl_haengt_am_datum():
    quelle = (BACKEND / "tools" / "check_urls.py").read_text()
    i = quelle.index("async def fetch_live_urls")
    j = quelle.index("headers = {", i)
    assert "random.seed(42)" not in quelle[i:j]
    assert "date.today()" in quelle[i:j]
