"""URL-Waechter: tote Links einmal melden, bestaetigen, nicht flattern lassen.

Anlass: Messung W vom 21.12.2026 (`Evidora Dokumente/waechter_rauschen_2026-12-21/`).
98 "neu tot"-Meldungen in drei Laeufen (7./14./21.12.). Keine davon war ein
lebender Link: von 76 Live-URLs waren 52 tot, 0 abrufbar. Das Rauschen kam aus
dem Gedaechtnis des Waechters:

- 51 von 56 Live-Meldungen wurden im Folgelauf gar nicht mehr geprueft — die
  Live-Stichprobe wechselt mit dem Datum. Bestaetigt wurden 5 % bzw. 11 %, also
  blendete der Laufzeit-Schutz (B1) sie nie aus, und traf die Stichprobe sie
  wieder, waren sie wieder "neu" (W1).
- 39 von 98 Meldungen lagen auf www.logicallyfacts.com, einer seit 7.12.
  bestaetigten toten Domain (W2).
- Der Alarm listete die Live-Links einzeln, 7 CDC-Links in 7 Zeilen, und
  nannte sie "Beleg-Links" (W3).
- bmukk/bmsgpk: Unterseite leitet auf die Startseite um, der Server antwortet
  zufaellig 200 oder 403. Bei 403 bewertete der Waechter die Umleitung nicht —
  zwei falsche "wieder da" am 14.12., eine erneute "neu tot" am 21.12. (W4).

Keine Netzabfrage: httpx.MockTransport und Attrappen.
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

_spec = importlib.util.spec_from_file_location("check_urls_w", BACKEND / "tools" / "check_urls.py")
cu = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(cu)

HEUTE = datetime.date.today()
VOR_7 = (HEUTE - datetime.timedelta(days=7)).isoformat()

LIVE = "https://tools.cdc.gov/api/embed/downloader/download.asp?m=132608&c=279641"
KUR = "https://www.diw.de/de/lebt.html"
ERSETZT = "https://www.bfr.bund.de/de/aspartam.html"
LOGICALLY = "https://www.logicallyfacts.com/en/fact-check/false-x"


class Welt:
    """Attrappe fuer check_urls: antwortet je URL und merkt sich, was geprueft wurde."""

    def __init__(self, antworten):
        self.antworten = antworten
        self.geprueft = []

    async def __call__(self, urls, concurrency=20):
        self.geprueft.extend(sorted(urls))
        return [{"url": u, **self.antworten.get(u, {"status": 200})} for u in sorted(urls)]


def _lauf(monkeypatch, tmp_path, auswahl, antworten, orte, vorher=None, status=None):
    """Ein Waechter-Lauf in tmp_path. ``vorher``/``status`` nur, wenn sie neu
    geschrieben werden sollen — sonst bleibt der Stand des vorigen Laufs."""
    stand = tmp_path / "stand.json"
    if vorher is not None:
        stand.write_text(json.dumps({"stand": VOR_7, "tot": vorher}))
    if status is not None:
        (tmp_path / cu.STATUS_DATEI).write_text(json.dumps(status))
    liste = tmp_path / "bekannt.json"
    if not liste.exists():
        liste.write_text(json.dumps({"tot": {}}))
    welt = Welt(antworten)
    monkeypatch.setattr(cu, "collect_urls", lambda tier, d: {"tier1": set(auswahl)})
    monkeypatch.setattr(cu, "herkunft", lambda d: orte)
    monkeypatch.setattr(cu, "check_urls", welt)
    gesendet = []
    monkeypatch.setattr(cu, "post_alert", lambda w, titel, text: gesendet.append((titel, text)))
    args = type("A", (), dict(data_dir=str(tmp_path), tier="1", live=0, out=None, backend="",
                              api_key=None, concurrency=4, bekannt=str(liste),
                              schreibe_bekannt=False, stand=str(stand),
                              alert_webhook="https://example.invalid"))()
    rc = asyncio.run(cu.main_async(args))
    neu = json.loads((tmp_path / cu.STATUS_DATEI).read_text())
    return rc, gesendet, neu, welt


def _alt_status(**tot):
    return {"stand": VOR_7, "tot": tot, "tote_domains": {}}


# --------------------------------------------------------------------------
# W1 — tote URLs bleiben im Gedaechtnis und werden jeden Lauf nachgeprueft
# --------------------------------------------------------------------------

def test_tote_live_url_wird_nachgeprueft_und_bestaetigt(monkeypatch, tmp_path):
    """14.→21.12.: 32 von 36 Live-Meldungen wurden nicht wieder geprueft."""
    rc, gesendet, status, welt = _lauf(
        monkeypatch, tmp_path, auswahl=[KUR], antworten={LIVE: {"status": 404}},
        orte={KUR: ["pack.json"]}, vorher=[LIVE],
        status=_alt_status(**{LIVE: {"seit": VOR_7, "ursache": "404", "dateien": ["live"],
                                     "bestaetigt": False}}))
    assert LIVE in welt.geprueft
    assert status["tot"][LIVE]["bestaetigt"] is True
    assert rc == 0 and not gesendet


def test_live_url_kommt_nicht_erneut_als_neu(monkeypatch, tmp_path, capsys):
    """doi 10.22141/…: am 7.12. "neu tot", am 14.12. nicht gezogen, am 21.12.
    wieder "neu tot"."""
    orte = {KUR: ["pack.json"]}
    tot = {LIVE: {"status": 404}}
    rc1, _, _, _ = _lauf(monkeypatch, tmp_path, [KUR, LIVE], tot, orte, vorher=[])
    rc2, _, _, _ = _lauf(monkeypatch, tmp_path, [KUR], tot, orte)
    capsys.readouterr()
    rc3, gesendet3, status3, _ = _lauf(monkeypatch, tmp_path, [KUR, LIVE], tot, orte)
    aus = capsys.readouterr().out
    assert rc1 == 2
    assert "NEU TOT" not in aus and rc3 == 0 and not gesendet3
    assert status3["tot"][LIVE]["bestaetigt"] is True


def test_wieder_lebende_live_url_ist_wieder_da(monkeypatch, tmp_path, capsys):
    _lauf(monkeypatch, tmp_path, [KUR], {LIVE: {"status": 200}}, {KUR: ["pack.json"]},
          vorher=[LIVE],
          status=_alt_status(**{LIVE: {"seit": VOR_7, "ursache": "404", "dateien": ["live"],
                                       "bestaetigt": False}}))
    aus = capsys.readouterr().out
    assert "1 wieder erreichbar" in aus and "0 nicht mehr geprueft" in aus


def test_ersetzte_kuratierte_url_wird_nicht_nachgeprueft(monkeypatch, tmp_path, capsys):
    """#331 ersetzte 12 Links — die alten stehen nicht mehr in data/ und sind
    erledigt, nicht 'wieder da'."""
    _, _, status, welt = _lauf(
        monkeypatch, tmp_path, [KUR], {}, {KUR: ["pack.json"]}, vorher=[ERSETZT],
        status=_alt_status(**{ERSETZT: {"seit": VOR_7, "ursache": "Startseite",
                                        "dateien": ["ernaehrungs_pack.json"], "bestaetigt": True}}))
    assert ERSETZT not in welt.geprueft and ERSETZT not in status["tot"]
    assert "1 nicht mehr geprueft" in capsys.readouterr().out


def test_live_gedaechtnis_hat_ein_ende(monkeypatch, tmp_path):
    alt = (HEUTE - datetime.timedelta(days=cu.LIVE_GEDAECHTNIS_TAGE + 1)).isoformat()
    _, _, status, welt = _lauf(
        monkeypatch, tmp_path, [KUR], {LIVE: {"status": 404}}, {KUR: ["pack.json"]},
        vorher=[LIVE],
        status=_alt_status(**{LIVE: {"seit": alt, "ursache": "404", "dateien": ["live"],
                                     "bestaetigt": True}}))
    assert LIVE not in welt.geprueft and LIVE not in status["tot"]


def test_ohne_statusdatei_bleibt_alles_wie_bisher(monkeypatch, tmp_path):
    """Kein Wissen, ob eine fehlende URL live war: dann nicht nachpruefen."""
    _, _, _, welt = _lauf(monkeypatch, tmp_path, [KUR], {}, {KUR: ["pack.json"]},
                          vorher=["https://alt.test/weg"])
    assert welt.geprueft == [KUR]


def test_eine_url_wird_nicht_doppelt_geprueft(monkeypatch, tmp_path):
    _, _, _, welt = _lauf(
        monkeypatch, tmp_path, [KUR, LIVE], {LIVE: {"status": 404}}, {KUR: ["pack.json"]},
        vorher=[LIVE],
        status=_alt_status(**{LIVE: {"seit": VOR_7, "ursache": "404", "dateien": ["live"],
                                     "bestaetigt": False}}))
    assert welt.geprueft.count(LIVE) == 1


# --------------------------------------------------------------------------
# W2 — eine bekannte tote Domain meldet keine Einzel-URLs
# --------------------------------------------------------------------------

def test_url_auf_bekannter_toter_domain_ist_keine_einzelmeldung(monkeypatch, tmp_path, capsys):
    status = {"stand": VOR_7, "tot": {},
              "tote_domains": {"www.logicallyfacts.com": {"seit": VOR_7, "urls": 2819,
                                                          "bestaetigt": True}}}
    rc, gesendet, neu, _ = _lauf(
        monkeypatch, tmp_path, [KUR, LOGICALLY],
        {LOGICALLY: {"status": None, "error": "ConnectError: nodename nor servname provided"}},
        {KUR: ["pack.json"]}, vorher=[], status=status)
    aus = capsys.readouterr().out
    assert rc == 0 and not gesendet and "NEU TOT" not in aus
    assert LOGICALLY in neu["tot"]          # B1 kennt sie trotzdem
    assert "Dazu 1 auf bekannter toter Domain" in aus


def test_neue_tote_domain_meldet_weiter(monkeypatch, tmp_path):
    """Gegenprobe: ohne bekannte Domain bleibt es eine Meldung."""
    rc, gesendet, _, _ = _lauf(
        monkeypatch, tmp_path, [KUR, LOGICALLY],
        {LOGICALLY: {"status": None, "error": "ConnectError: nodename nor servname provided"}},
        {KUR: ["pack.json"]}, vorher=[], status=_alt_status())
    assert rc == 2 and "1 neu tote" in gesendet[0][0]


# --------------------------------------------------------------------------
# W3 — Alarm: Belege zuerst, Live-Links je Host gebuendelt
# --------------------------------------------------------------------------

CDC_LIVE = [f"https://tools.cdc.gov/api/embed/downloader/download.asp?m=132608&c={i}"
            for i in range(308422, 308429)]
BELEG = "https://www.bmukk.gv.at/schulen/unterricht/lp/religionsunterricht.html"


def test_alarm_buendelt_live_links_je_host():
    orte = {BELEG: ["religionsgemeinschaften_pack.json"]}
    neu = sorted(CDC_LIVE + [BELEG])
    text = cu.alarm_text(neu, [], set(neu), orte, "2026-12-14")
    zeilen = text.splitlines()
    cdc = [z for z in zeilen if "tools.cdc.gov" in z]
    assert len(cdc) == 1 and "7" in cdc[0]
    assert zeilen.index(next(z for z in zeilen if BELEG in z)) < zeilen.index(cdc[0])


def test_alarm_kopfzeile_nennt_live_getrennt():
    orte = {BELEG: ["religionsgemeinschaften_pack.json"]}
    neu = sorted(CDC_LIVE + [BELEG])
    erste = cu.alarm_text(neu, [], set(neu), orte, "2026-12-14").splitlines()[0]
    assert "davon 7 live" in erste


def test_titel_nennt_live_getrennt(monkeypatch, tmp_path):
    orte = {BELEG: ["pack.json"]}
    rc, gesendet, _, _ = _lauf(monkeypatch, tmp_path, [BELEG] + CDC_LIVE[:2],
                               {u: {"status": 404} for u in [BELEG] + CDC_LIVE[:2]},
                               orte, vorher=[], status=_alt_status())
    assert rc == 2 and "3 neu tote Beleg-Links (davon 2 live)" in gesendet[0][0]


# --------------------------------------------------------------------------
# W4 — Startseiten-Weiterleitung auch hinter 403
# --------------------------------------------------------------------------

def _client(handler):
    return httpx.AsyncClient(transport=httpx.MockTransport(handler),
                             headers={"User-Agent": cu.USER_AGENT})


def _check(handler, url):
    async def lauf():
        async with _client(handler) as c:
            return await cu.check_one(c, asyncio.Semaphore(1), url)
    return asyncio.run(lauf())


PFLEGE = "https://www.bmsgpk.gv.at/themen/soziales/pflege.html"
HOME = "https://www.sozialministerium.gv.at/"


def test_startseite_wenn_der_seitenblick_403_bekommt():
    """HEAD (Waechter-UA) 200 auf der Startseite, GET (Browser-UA) 403 —
    der Seitenblick gab auf, die Umleitung blieb unbewertet."""
    def handler(req):
        if req.url.host == "www.bmsgpk.gv.at":
            return httpx.Response(301, headers={"location": HOME})
        if req.method == "GET" and "Safari" in req.headers.get("user-agent", ""):
            return httpx.Response(403, text="Forbidden")
        return httpx.Response(200, headers={"content-type": "text/html"}, text="<title>BMASGPK</title>")
    r = _check(handler, PFLEGE)
    assert r["startseite"] and cu.ist_tot(r) and not cu.ist_abrufbar(r)


def test_startseite_wenn_alles_403_antwortet():
    def handler(req):
        if req.url.host == "www.bmsgpk.gv.at":
            return httpx.Response(301, headers={"location": HOME})
        return httpx.Response(403, text="Forbidden")
    r = _check(handler, PFLEGE)
    assert r["status"] == 403 and r["startseite"] and cu.ist_tot(r)


def test_403_ohne_weiterleitung_bleibt_unklar():
    r = _check(lambda req: httpx.Response(403, text="Forbidden"), PFLEGE)
    assert not cu.ist_tot(r) and not cu.ist_abrufbar(r)


def test_pruefseite_auf_der_startseite_bleibt_nicht_tot():
    """Eine Bot-Pruefung schlaegt weiterhin alles."""
    def handler(req):
        if req.url.host == "www.bmsgpk.gv.at":
            return httpx.Response(301, headers={"location": HOME})
        return httpx.Response(403, text="<title>Just a moment...</title> cf_chl_opt")
    r = _check(handler, PFLEGE)
    assert r["bot_wall"] and not cu.ist_tot(r)


def test_weiterleitung_auf_andere_unterseite_hinter_403_bleibt_unklar():
    def handler(req):
        if req.url.path == "/themen/soziales/pflege.html":
            return httpx.Response(301, headers={"location": "https://www.sozialministerium.gv.at/Themen/Pflege.html"})
        return httpx.Response(403, text="Forbidden")
    r = _check(handler, PFLEGE)
    assert not r.get("startseite") and not cu.ist_tot(r)
