#!/usr/bin/env python3
"""URL-Health-Check für die in ``data/*.json`` referenzierten Quellen-Links.

Drei-Tier-Strategie:
  Tier 1 — JEDE Datendatei mit Links (ausser Tier 2/3), jede Woche neu
           bestimmt. Bis 2026-09-22 eine feste Liste von 21 Dateien;
           61 weitere wurden nie geprueft. Pflicht-Check.
  Tier 2 — halb-kuratierte Cache-Files (abstimmungen, volksbegehren,
           wahlen) — strukturierte parlament.gv.at/BMI-URLs. Sample 5 %.
  Tier 3 — externe Cache-Dumps (claimreview_index, euvsdisinfo_db) —
           ~25k URLs, upstream-controlled. Sample 0.5 %.

Plus optional ``--live N``: feuert N Claims aus den Stress-Test-Sets
gegen den Backend, sammelt URLs aus Verdicts/Evidence, checkt sie auch.
Erfasst dynamisch generierte URLs (PubMed-DOIs, Eurostat-Datasets,
Curia-Links etc.).

Usage:
  python3 tools/check_urls.py --tier 1
  python3 tools/check_urls.py --tier all --out /tmp/url_check.json
  python3 tools/check_urls.py --tier 1 --live 30 --backend https://evidora.eu

Methodik: parallel HEAD-Request mit GET-Fallback (manche Server lehnen
HEAD ab), Polite-User-Agent (analog services/_http_polite.py),
follow_redirects, 10 s Timeout. Status-Codes:
  2xx       OK
  3xx       Redirect (Ziel sollte erreichbar sein, schaue final URL)
  4xx       broken (404 = tot, 403 = blockiert, etc.)
  5xx       Server-Error (kann transient sein)
  None      Connection-Error / Timeout
"""
from __future__ import annotations

import argparse
import asyncio
import datetime
import json
import os
import random
import re
import socket
import sys
from collections import Counter
from typing import Any
from urllib.parse import urlsplit

import httpx

#: Welche Exit-Codes einen BEFUND bedeuten — also: das Werkzeug ist
#: gelaufen, hat etwas gefunden und den ntfy-Push SELBST geschickt. Der
#: Cron darf dann keinen zweiten schicken. Alles andere ausser 0 heisst
#: "kam nicht zum Laufen", und DAS muss der Cron pushen, weil das
#: Werkzeug es nicht mehr kann.
#:
#: Maschinenlesbar und nicht nur im Docstring, weil ein Gate es prueft:
#: tests/test_cron_aufrufe.py las bis zum 18.10.2026 eine von Hand
#: gefuehrte Liste im Test selbst. Darin fehlte stichtag_check.py — und
#: genau dessen Cron-Zeile warf sechs Tage lang einen OOM-Kill (exit 137)
#: mit einem Befund zusammen. Eine Liste, die man pflegen muss, vergisst
#: man.
BEFUND_EXITS: tuple[int, ...] = (2,)

# ---------------------------------------------------------------------------
# Tier-Definitionen
# ---------------------------------------------------------------------------

# Tier 1 ist KEINE feste Liste mehr. Bis 2026-09-22 stand hier eine von
# 21 Dateien — alles, was danach dazukam, wurde nie geprueft: 61 von 87
# Datendateien mit 1.052 Links, darunter iqs_bildung, substanzen_pack und
# mobilitaet_pack, deren tote Links in Prod Belege kosteten. Der Vollcheck
# fand 261 tote Links (21 %) — fast alle ausserhalb der Liste. Dieselbe
# Klasse wie der Ausschluss-Filter aus #147: eine Liste, die beim Wachsen
# nicht mitwaechst, schweigt still.
#
# Tier 1 = jede Datendatei mit mindestens einem Link, ausser den beiden
# Stichproben-Stufen unten.

TIER_2_FILES = ["abstimmungen.json", "volksbegehren.json", "wahlen.json"]
TIER_3_FILES = ["claimreview_index.json", "euvsdisinfo_db.json"]

# Bis 1.12.2026 eine Stichprobe von 5 % — und der Cron rief ohnehin nur
# Tier 1 auf (kein --tier), Tier 2 lief also nie. Die 1.381 URLs sind
# Abstimmungs-, Volksbegehrens- und Wahlseiten, die Evidora als Beleg
# zeigt; Messung U fand 99,7 % abrufbar, aber das wusste vorher niemand.
# Mit dem Limit je Host (JE_HOST) ist der Volllauf hoeflich.
TIER_2_SAMPLE_RATIO = 1.0

# Liste bekannter toter Links: nur NEU verrottete Links loesen Alarm aus.
# Ohne sie wuerde der Waechter jede Woche dieselben 250 Links melden — und
# ein Waechter, der immer schreit, wird abgeschaltet (#128).
BEKANNT_TOT_PFAD = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                "url_bekannt_tot.json")

# Generierte Caches tragen FREMDE Referenzen: MITRE-ATT&CK-Quellenangaben,
# Projekt-Websites aus der CORDIS-Datenbank. Wenn die sterben, ist das die
# Sache von MITRE bzw. der EU — wir koennen sie nicht ersetzen, und sie
# gehoeren deshalb nicht in denselben Topf wie unsere eigenen Belege.
# Gemessen 2026-10-12: von 76 toten Links lagen 42 in mitre_attack, 14 in
# cordis_projects_slim und nur 20 in kuratierten Dateien. Drei Viertel des
# Alarms waren also nichts, woran jemand arbeiten kann — und die 20, an
# denen man arbeiten koennte, gingen darin unter.
# Die Namen stehen in tools/_generiert.py — EINE Liste fuer alle
# Werkzeuge. Hier lag bis zum 18.10.2026 eine eigene Kopie; eine
# dritte in stichtag_check.py haette sie zur driftenden gemacht.
from _generiert import GENERIERTE_CACHES  # noqa: E402,F401

# Maschinen-Gedaechtnis: was war beim LETZTEN Lauf tot? Daraus wird die
# Veraenderung berechnet. Bewusst GETRENNT von url_bekannt_tot.json, das
# eine von Hand gepflegte Parkliste ist ("angesehen, bleibt vorerst").
# Beides zu vermischen war der Fehler: die Parkliste wird nur mit
# --schreibe-bekannt fortgeschrieben, der Cron tut das nicht, also meldete
# der Waechter JEDE Woche dieselben 60+ Links als "neu". Am 12.10.2026
# waren 27 der 30 angezeigten wortgleich die der Vorwoche.
#
# Die Datei liegt unter data/, weil /app/tools im Container read-only ist —
# aber in einem UNTERVERZEICHNIS, denn `kuratierte_dateien` listet data/
# und wuerde sie sonst als Quelle von URLs einlesen. Genau das ist mir am
# 12.10. mit einer --out-Datei passiert: der Pruefer fuehrte sich selbst
# als Fundort auf.
STAND_UNTERORDNER = "_wartung"
STAND_DATEI = "url_tot_stand.json"
TIER_3_SAMPLE_RATIO = 0.005  # 0.5 %

USER_AGENT = "Evidora/1.0 (+https://evidora.eu; mailto:Evidora@proton.me; URL health-check)"
# Browser-UA-Fallback: viele Server filtern Bot-UAs auf 403/400/405/etc.
# Bei 4xx-Antworten retryen wir mit Browser-UA, um "echt tot" von "Server-
# filtert-uns" zu trennen. Das verbessert die Aussagekraft des Audits.
BROWSER_UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/605.1.15 (KHTML, like Gecko) "
    "Version/17.0 Safari/605.1.15"
)

URL_RE = re.compile(r'https?://[^\s"<>\)]+')

# Trim trailing punctuation that's commonly attached to URLs in prose
TRAILING_TRIM = ".,;:!?)]}\"'"


# ---------------------------------------------------------------------------
# URL-Extraktion
# ---------------------------------------------------------------------------

def clean_url(url: str) -> str:
    while url and url[-1] in TRAILING_TRIM:
        url = url[:-1]
    return url


#: Lesefenster und Ueberlappung fuer ``extract_urls``.
#:
#: Gemessen am 19.10.2026: Der erste check_urls-Lauf nach PR #249 starb mit
#: exit 137 (OOM) im Wartungs-Container mit 224 MB Limit. ``f.read()`` zog
#: ``cordis_projects_slim.json`` komplett ein — 108 MiB — und liess die
#: Regex darueber laufen. Eine Woche lang unsichtbar, weil die Cron-Zeile
#: damals keinen Zweig hatte; der Zweig aus #259 hat es beim ersten Lauf
#: gemeldet.
#:
#: ZEILENWEISE haette nicht geholfen: Die Datei hat NULL Zeilenumbrueche
#: (113.929.377 Bytes in einer Zeile), weil ``atomic_write_json_array``
#: aus #239 mit ", " trennt. Deshalb ein Schiebefenster.
#:
#: Die Datei wird NICHT uebersprungen, obwohl sie ein generierter Cache
#: ist: ``aus_generiertem_cache`` (#243) muss wissen, ob eine URL
#: AUSSCHLIESSLICH dort steht, und das setzt voraus, sie dort zu finden.
#: Gemessen traegt sie 94 der 4.237 eindeutigen URLs — wenig Ausbeute, aber
#: sie entscheidet ueber die Herkunfts-Trennung von drei Vierteln der
#: toten Links.
LESEFENSTER = 1 << 20          # 1 MiB
UEBERLAPP = 4096               # weit ueber jeder realen URL-Laenge


def extract_urls(file_path: str) -> set[str]:
    """Alle URLs einer Datei — im Schiebefenster, nicht in einem Stueck.

    Ein Treffer gilt nur, wenn er VOLLSTAENDIG vor der Annahme-Grenze
    liegt. Sonst landete eine am Fensterrand abgeschnittene URL als
    eigener, falscher Eintrag im Ergebnis — der ``set`` faengt Doppelte,
    aber keine Stuempfe.

    Mitgenommen wird DOPPELT so viel, wie die Annahme-Grenze zurueckliegt.
    Eine erste Fassung nahm nur bis zur Grenze mit und verlor dabei 4 von
    28.029 URLs: Ein Treffer, der die Grenze ueberschreitet, wird
    uebersprungen — und begann vor ihr, also fehlte sein Anfang im
    naechsten Fenster. Gegen die alte Fassung byteweise nachgerechnet,
    nicht geschaetzt.
    """
    treffer: set[str] = set()

    def sammle(text: str, bis: int) -> None:
        for m in URL_RE.finditer(text):
            if m.end() > bis:
                continue
            u = clean_url(m.group(0))
            if u:
                treffer.add(u)

    try:
        with open(file_path, encoding="utf-8") as f:
            rest = ""
            while True:
                block = f.read(LESEFENSTER)
                if not block:
                    sammle(rest, len(rest))
                    break
                text = rest + block
                grenze = max(0, len(text) - UEBERLAPP)
                sammle(text, grenze)
                rest = text[max(0, len(text) - 2 * UEBERLAPP):]
    except FileNotFoundError:
        return set()
    return treffer


def kuratierte_dateien(data_dir: str) -> list[str]:
    """Jede Datendatei mit mindestens einem Link — ausser den Stichproben-
    Stufen. Wird bei jedem Lauf neu bestimmt, damit eine neue Datei nicht
    wieder aus der Pruefung faellt."""
    ausgenommen = set(TIER_2_FILES) | set(TIER_3_FILES)
    namen = []
    for name in sorted(os.listdir(data_dir)):
        if not name.endswith(".json") or name in ausgenommen:
            continue
        # Punkt und Unterstrich sind Arbeitsdateien, keine Daten. Am
        # 12.10.2026 habe ich `--out` versehentlich nach data/ zeigen
        # lassen; `herkunft()` las die Ergebnisdatei danach ein und der
        # Pruefer fuehrte SICH SELBST als Fundort der toten Links auf.
        # Ein Werkzeug, das in das Verzeichnis schreibt, das es liest,
        # braucht diese Grenze.
        if name.startswith((".", "_")):
            continue
        if extract_urls(os.path.join(data_dir, name)):
            namen.append(name)
    return namen


def herkunft(data_dir: str) -> dict[str, list[str]]:
    """URL -> Dateien, in denen sie steht (fuer Meldung und Liste)."""
    out: dict[str, list[str]] = {}
    for name in kuratierte_dateien(data_dir):
        for u in extract_urls(os.path.join(data_dir, name)):
            out.setdefault(u, []).append(name)
    return out


def collect_urls(tier: str, data_dir: str, seed: int = 42) -> dict[str, set[str]]:
    """Return dict tier_label -> set of URLs to check."""
    random.seed(seed)
    out: dict[str, set[str]] = {}

    if tier in ("1", "all"):
        orte = herkunft(data_dir)
        # Was NUR in einem generierten Cache steht (MITRE-Quellenangaben,
        # CORDIS-Projektseiten), zeigt Evidora nie an: die Dienste bauen
        # ihre Links selbst (attack.mitre.org/…, cordis.europa.eu/project/
        # id/…). Am 30.11.2026 waren 53 der 59 Toten im Alarm solche
        # Referenzen — Rauschen, an dem niemand etwas tun kann (Messung U).
        # Die Dateien werden weiter gelesen, damit die Herkunft stimmt.
        out["tier1"] = {u for u in orte if not aus_generiertem_cache(u, orte)}

    if tier in ("2", "all"):
        urls = set()
        for f in TIER_2_FILES:
            file_urls = list(extract_urls(os.path.join(data_dir, f)))
            n = max(1, int(len(file_urls) * TIER_2_SAMPLE_RATIO))
            sample = random.sample(file_urls, min(n, len(file_urls)))
            urls.update(sample)
        out["tier2_sample"] = urls

    if tier in ("3", "all"):
        urls = set()
        for f in TIER_3_FILES:
            file_urls = list(extract_urls(os.path.join(data_dir, f)))
            n = max(1, int(len(file_urls) * TIER_3_SAMPLE_RATIO))
            sample = random.sample(file_urls, min(n, len(file_urls)))
            urls.update(sample)
        out["tier3_sample"] = urls

    return out


# ---------------------------------------------------------------------------
# Domain-Gesundheit fuer die grossen externen Dumps (Tier 3)
# ---------------------------------------------------------------------------
# Eine Stichprobe von 0,5 % findet eine tote Domain nur zufaellig. Am
# 1.12.2026 lagen 2.914 von 10.738 ClaimReview-URLs (27 %) auf den beiden
# Domains von Logically, die nicht mehr aufloesen bzw. nur noch 404
# liefern — und eine davon stand live in einer Quellenliste (Messung U).
# Ein DNS-Abruf je Host kostet nichts und findet genau diesen Fall.

#: getaddrinfo-Fehler, die "gibt es nicht" heissen. EAI_AGAIN (voruebergehend)
#: gehoert NICHT dazu — ein Netzschluckauf darf keine Domain beerdigen.
_DNS_NICHT_DA = {getattr(socket, n) for n in ("EAI_NONAME", "EAI_NODATA")
                 if hasattr(socket, n)}


async def tote_domains(urls, aufloesen=None) -> dict[str, int]:
    """Host -> Anzahl URLs, fuer jeden Host, der nicht aufloest."""
    je_host: Counter = Counter(_host(u) for u in urls if _host(u))
    loop = asyncio.get_running_loop()
    aufloesen = aufloesen or (lambda h: loop.getaddrinfo(h, 443))
    sem = asyncio.Semaphore(10)

    async def lebt(h):
        async with sem:
            try:
                await aufloesen(h)
                return True
            except socket.gaierror as e:
                return e.errno not in _DNS_NICHT_DA
            except Exception:
                return True

    hosts = sorted(je_host)
    ergebnisse = await asyncio.gather(*(lebt(h) for h in hosts))
    return {h: je_host[h] for h, ok in zip(hosts, ergebnisse) if not ok}


# ---------------------------------------------------------------------------
# Live-URL-Sammlung (optional)
# ---------------------------------------------------------------------------

LIVE_CLAIM_FILES = [
    "tools/stress_tests/esoterik.json",
    "tools/stress_tests/geschichte.json",
    "tools/stress_tests/verschwoerungen.json",
    "tools/stress_tests/fitness.json",
    "tools/stress_tests/lehrer.json",
]


async def fetch_live_urls(backend: str, api_key: str | None,
                          n_claims: int) -> set[str]:
    """Fire N claims at the backend, collect URLs from evidence and the
    source list (``raw_sources``). Only URLs are kept, never claim text."""
    all_claims: list[dict] = []
    for f in LIVE_CLAIM_FILES:
        try:
            with open(f, encoding="utf-8") as fh:
                data = json.load(fh)
        except FileNotFoundError:
            continue
        all_claims.extend(data.get("claims", []))

    if not all_claims:
        return set()

    # Bis 1.12.2026 fest Seed 42: jede Woche dieselben 30 Claims. Jetzt
    # wechselt die Auswahl mit dem Datum, bleibt aber nachvollziehbar.
    rng = random.Random(int(datetime.date.today().strftime("%Y%m%d")))
    sample = rng.sample(all_claims, min(n_claims, len(all_claims)))

    headers = {"Accept": "text/event-stream", "User-Agent": USER_AGENT}
    if api_key:
        headers["X-Evidora-Test-Key"] = api_key

    urls: set[str] = set()
    sem = asyncio.Semaphore(2)

    async def fire_one(client: httpx.AsyncClient, claim: dict):
        async with sem:
            try:
                async with client.stream(
                    "POST", f"{backend}/api/check",
                    json={"claim": claim["claim"]},
                    headers=headers,
                    timeout=httpx.Timeout(connect=10, read=300, write=10, pool=10),
                ) as r:
                    cur = None
                    async for line in r.aiter_lines():
                        if line.startswith("event:"):
                            cur = line.split(":", 1)[1].strip()
                        elif line.startswith("data:") and cur == "result":
                            try:
                                d = json.loads(line.split(":", 1)[1].strip())
                                for ev in d.get("evidence") or []:
                                    if ev.get("url"):
                                        urls.add(clean_url(ev["url"]))
                                # Auch die Quellenliste unter dem Verdict.
                                # In 20 Prod-Pruefungen (Messung U) waren
                                # das 422 Links, die Belege nur 40 davon —
                                # gut 90 % der angezeigten Links sah bisher
                                # niemand.
                                for gruppe in d.get("raw_sources") or []:
                                    for treffer in (gruppe or {}).get("results") or []:
                                        if isinstance(treffer, dict) and treffer.get("url"):
                                            urls.add(clean_url(treffer["url"]))
                            except Exception:
                                pass
                        elif cur == "done":
                            break
            except Exception as e:
                print(f"  live-fetch error for #{claim.get('id')}: {e}",
                      file=sys.stderr)

    print(f"[live] firing {len(sample)} claims at {backend} ...")
    async with httpx.AsyncClient() as client:
        await asyncio.gather(*[fire_one(client, c) for c in sample])
    print(f"[live] collected {len(urls)} unique URLs from evidence")
    return urls


# ---------------------------------------------------------------------------
# URL-Check
# ---------------------------------------------------------------------------

def werte_seite_aus(ergebnis: dict, html: str | None) -> dict:
    """Startseite, Soft-404 und Pruefseite aus Ziel-URL und <title>."""
    titel = titel_aus(html)
    if titel:
        ergebnis["titel"] = titel[:150]
    ergebnis["startseite"] = ist_startseite(ergebnis["url"], ergebnis.get("final_url"))
    ergebnis["soft404"] = ist_soft404_titel(titel)
    if ist_bot_titel(titel):
        ergebnis["bot_wall"] = True
    return ergebnis


async def _seite_ansehen(client: httpx.AsyncClient, ergebnis: dict) -> dict:
    """Nach einer Antwort < 400 die Seite selbst ansehen: wohin leitet sie,
    und was steht im Titel? Der Status allein uebersah 12 von 28 toten
    Belegen (Messung U). Gelesen werden hoechstens 64 KB, nur bei HTML."""
    # Die Umleitung kennt der erste Abruf schon. Sie wird bewertet, auch wenn
    # der Seitenblick scheitert (Messung W, 21.12.2026): Das Sozial- und das
    # Bildungsministerium leiten tote Unterseiten auf die Startseite um und
    # antworten dem Browser-UA zufaellig 200 oder 403. Bei 403 blieb die
    # Umleitung unbewertet — zwei falsche "wieder da" am 14.12.
    ergebnis["startseite"] = ist_startseite(ergebnis["url"], ergebnis.get("final_url"))
    try:
        async with client.stream("GET", ergebnis["url"], follow_redirects=True,
                                 timeout=15.0,
                                 headers={"User-Agent": BROWSER_UA}) as r:
            if r.status_code >= 400:
                return ergebnis          # HEAD/GET sagten 2xx — dabei bleiben
            ergebnis["final_url"] = str(r.url)
            art = r.headers.get("content-type", "")
            html = ""
            if "html" in art or not art:
                puffer = b""
                async for stueck in r.aiter_bytes():
                    puffer += stueck
                    if len(puffer) >= 65536:
                        break
                html = puffer[:65536].decode(r.encoding or "utf-8", errors="replace")
            return werte_seite_aus(ergebnis, html)
    except Exception:
        return ergebnis


async def check_one(client: httpx.AsyncClient, sem: asyncio.Semaphore,
                    url: str) -> dict[str, Any]:
    async with sem:
        # Stage 1: HEAD with polite UA
        try:
            r = await client.head(url, follow_redirects=True, timeout=10.0)
            if r.status_code < 400:
                return await _seite_ansehen(client, {
                    "url": url, "status": r.status_code,
                    "final_url": str(r.url), "method": "HEAD"})
        except Exception:
            pass

        # Stage 2: GET with polite UA (some servers don't allow HEAD)
        try:
            r = await client.get(url, follow_redirects=True, timeout=10.0)
            if r.status_code < 400:
                return await _seite_ansehen(client, {
                    "url": url, "status": r.status_code,
                    "final_url": str(r.url), "method": "GET"})
            polite_status = r.status_code
        except Exception as e:
            polite_status = None

        # Stage 3: GET with Browser-UA fallback (filters out UA-blocks)
        try:
            r = await client.get(url, follow_redirects=True, timeout=15.0,
                                 headers={"User-Agent": BROWSER_UA})
            try:
                rumpf = r.text if r.status_code >= 400 else None
            except Exception:
                rumpf = None          # Binaerantwort o. kaputtes Encoding
            ergebnis = {"url": url, "status": r.status_code,
                        "final_url": str(r.url), "method": "GET-browser-ua",
                        "polite_status": polite_status,
                        "bot_wall": ist_bot_wall(rumpf),
                        # Auch hinter 403: eine Unterseite, die auf die
                        # Startseite umleitet, ist weg — der Browser landet
                        # dort auch (Messung W). Eine Bot-Pruefung schlaegt
                        # das weiterhin (ist_tot).
                        "startseite": ist_startseite(url, str(r.url))}
            if r.status_code < 400:
                try:
                    werte_seite_aus(ergebnis, r.text[:65536])
                except Exception:
                    pass
            return ergebnis
        except Exception as e:
            return {"url": url, "status": None,
                    "error": f"{type(e).__name__}: {e}",
                    "method": "GET-browser-ua",
                    "polite_status": polite_status}


#: Hoechstens so viele gleichzeitige Abrufe je Host. Tier 2 sind 1.381
#: URLs auf parlament.gv.at und bmi.gv.at; mit 20 parallel gegen einen
#: Host waere der Waechter selbst die Last. Und EUvsDisinfo drosselte in
#: der Messung U nach einer Serie mit 429.
JE_HOST = 2


def _host(url: str) -> str:
    try:
        return (urlsplit(url).hostname or "").lower()
    except ValueError:
        return ""


async def check_urls(urls: set[str], concurrency: int = 20) -> list[dict[str, Any]]:
    sem = asyncio.Semaphore(concurrency)
    je_host: dict[str, asyncio.Semaphore] = {}
    headers = {"User-Agent": USER_AGENT}

    async def eins(client, u):
        h = je_host.setdefault(_host(u), asyncio.Semaphore(JE_HOST))
        async with h:
            return await check_one(client, sem, u)

    async with httpx.AsyncClient(headers=headers, http2=False) as client:
        tasks = [eins(client, u) for u in sorted(urls)]
        return await asyncio.gather(*tasks)


# ---------------------------------------------------------------------------
# Reporting
# ---------------------------------------------------------------------------

# Eine Bot-Sperre ist auch dann keine tote Seite, wenn sie 404 antwortet.
# Das BMF liefert auf JEDEN Pfad eine Myra-Cloud-Seite "Sicherheits-
# ueberpruefung" — am 2.11.2026 dreimal in Folge mit 503, beim Lauf davor
# aber mit 404. Damit wanderte ein lebender Beleg in die Tot-Liste. Der
# Status allein entscheidet also nicht: 404 heisst nur "weg", wenn im Rumpf
# auch eine Seite steht und keine Pruefung.
_BOT_WALL_MARKER = (
    "sicherheitsüberprüfung", "sicherheitsueberpruefung", "security check",
    "kein roboter", "not a robot", "not a bot", "are you human",
    "captcha", "cf-browser-verification", "cf_chl_opt", "myracloud",
    "attention required! | cloudflare", "ddos protection by",
)


def ist_bot_wall(text: str | None) -> bool:
    """Steht im Rumpf eine Bot-Pruefung statt einer Seite?"""
    if not text:
        return False
    return any(m in text[:20000].lower() for m in _BOT_WALL_MARKER)


# Nur diese Befunde sagen: der Link ist tot. Ein 403 ist eine Sperre, ein
# Timeout oder 5xx eine Stoerung — beides sagt etwas ueber den Abruf, nicht
# ueber die Seite (#171). Eine Domain, die nicht mehr aufloest, ist dagegen tot.
_DNS_TOT = ("nodename nor servname", "name or service not known",
            "getaddrinfo failed", "no address associated")


# --- Startseite und Soft-404 (Messung U, 1.12.2026) ------------------------
# Von 28 toten kuratierten Belegen sah dieser Waechter 23 nicht. 12 davon
# antworteten mit 200: auf die Startseite umgeleitet (BfR, BMSGPK,
# history.com) oder eine Fehlerseite mit Status 200 (DIW, BMLV, PV). Fuer
# den Status-Code lebten sie, im Browser waren sie weg.
#
# Soft-404 wird NUR am <title> erkannt. In der Handstichprobe trug die FTC
# ein verstecktes <h1>Page Not Found</h1> im Seitengeruest einer lebenden
# Seite — am <h1> waere das ein Fehlalarm gewesen. Und "404" in der URL
# zaehlt nie: parlament.gv.at/gegenstand/XXVII/A/404 ist Antrag Nr. 404.
_SOFT404_MARKER = (
    "not found", "nicht gefunden", "page not found", "seite nicht gefunden",
    "existiert nicht", "no longer available", "nicht mehr verfügbar",
    "page introuvable", "pagina non trovata", "página no encontrada",
)
_STARTSEITEN_PFADE = frozenset({
    "", "/index.html", "/index.htm", "/index.php", "/de", "/en", "/de/home",
    "/en/home", "/de/index.html", "/en/index.html", "/home",
})
# Eine Pruefseite mit Status 200 ist weder tot noch abrufbar (Messung U:
# Cloudflare "Just a moment...", Akamai "Access Denied").
_BOT_TITEL = (
    "just a moment", "nur einen moment", "access denied", "checking your browser",
    "making sure you", "bot check", "attention required", "security check",
    "sicherheitsüberprüfung", "dein browser wird geprüft", "pardon our interruption",
)
_TITEL_RE = re.compile(r"<title[^>]*>(.*?)</title>", re.S | re.I)


def titel_aus(html: str | None) -> str:
    """Der <title> einer Seite, Leerraum zusammengezogen, klein."""
    if not html:
        return ""
    m = _TITEL_RE.search(html[:65536])
    if not m:
        return ""
    t = re.sub(r"<[^>]+>", " ", m.group(1))
    return re.sub(r"\s+", " ", t).strip().lower()


def ist_soft404_titel(titel: str | None) -> bool:
    t = (titel or "").lower()
    if not t:
        return False
    if any(m in t for m in _SOFT404_MARKER):
        return True
    # "404" nur am Titelrand oder neben einem Fehlerwort — "Antrag 404 |
    # Parlament" ist ein Antrag, "Doctolib 404" eine Fehlerseite.
    if re.search(r"^404\b|\b404$|\b(error|fehler|page|seite)\s*[-:]?\s*404\b"
                 r"|\b404\s*[-:,]?\s*(error|page|seite|nichts|nicht)", t):
        return True
    # "Error" allein oder mit Code ist eine Fehlerseite, "Error handling in
    # Python" nicht.
    return bool(re.fullmatch(r"(error|fehler|oops)[ !.:|-]*", t)
                or re.search(r"\b(error|fehler)\s*[45]\d\d\b", t))


def ist_bot_titel(titel: str | None) -> bool:
    t = (titel or "").lower()
    return any(m in t for m in _BOT_TITEL)


def _pfad(url: str) -> str:
    try:
        return (urlsplit(url).path or "").rstrip("/").lower()
    except ValueError:
        return ""


def ist_startseite(url: str, ziel: str | None) -> bool:
    """Zeigte die URL auf eine Unterseite und landet sie auf einer Startseite?

    Eine Weiterleitung auf eine ANDERE Unterseite zaehlt nicht (Blick leitet
    einen Artikel auf seine neue Adresse um — abrufbar). Hatte die URL selbst
    keinen Pfad, ist die Startseite gemeint.
    """
    if not ziel:
        return False
    if _pfad(url) in _STARTSEITEN_PFADE:
        return False
    try:
        if urlsplit(ziel).query:
            return False
    except ValueError:
        return False
    return _pfad(ziel) in _STARTSEITEN_PFADE


def ist_abrufbar(r: dict) -> bool:
    """Ein Browser zeigt die zitierte Seite: 2xx/3xx, keine Sperre, keine
    Startseite, kein Soft-404. Sperre, Zeitueberschreitung und 5xx sind
    NICHT abrufbar — aber auch nicht tot (siehe ``ist_tot``)."""
    status = r.get("status")
    if status is None or status >= 400:
        return False
    return not (r.get("bot_wall") or r.get("startseite") or r.get("soft404"))


def ursache(r: dict) -> str:
    """Kurzname des Befunds fuer Statusdatei und Alarm."""
    if r.get("startseite"):
        return "Startseite"
    if r.get("soft404"):
        return "Soft-404"
    if r.get("status") in (404, 410):
        return str(r["status"])
    if r.get("status") is None:
        return "Domain"
    return str(r.get("status"))


def ist_tot(r: dict) -> bool:
    status = r.get("status")
    if r.get("bot_wall"):
        return False
    if r.get("startseite") or r.get("soft404"):
        return True
    if status in (404, 410):
        return True
    if status is None:
        fehler = str(r.get("error") or "").lower()
        return any(s in fehler for s in _DNS_TOT)
    return False


def lade_bekannt(pfad: str) -> dict[str, dict]:
    try:
        with open(pfad, encoding="utf-8") as f:
            return json.load(f).get("tot") or {}
    except FileNotFoundError:
        return {}


def bekannt_eintraege(tot: set[str], bekannt: dict, orte: dict, heute: str) -> dict:
    """Neue Liste bekannter toter Links. Handnotizen (z. B. "grund", warum
    ein Link nicht ersetzbar ist) ueberleben das Neuschreiben."""
    return {u: {**(bekannt.get(u) or {}),
                "dateien": orte.get(u, ["live"]),
                "seit": (bekannt.get(u) or {}).get("seit", heute)}
            for u in sorted(tot)}


def vergleiche(tot: set[str], bekannt: dict) -> tuple[list[str], list[str], list[str]]:
    """(neu tot, weiterhin bekannt tot, bekannt aber nicht mehr tot/gefunden)."""
    neu = sorted(tot - set(bekannt))
    weiter = sorted(tot & set(bekannt))
    erledigt = sorted(set(bekannt) - tot)
    return neu, weiter, erledigt


def stand_pfad(data_dir: str) -> str:
    return os.path.join(data_dir, STAND_UNTERORDNER, STAND_DATEI)


def lade_stand(pfad: str) -> tuple[set[str], str | None]:
    """(tote URLs beim letzten Lauf, Datum). Ohne Datei: (leer, None)."""
    try:
        with open(pfad, encoding="utf-8") as f:
            d = json.load(f)
        return set(d.get("tot") or []), d.get("stand")
    except (FileNotFoundError, json.JSONDecodeError):
        return set(), None


def schreibe_stand(pfad: str, tot: set[str], heute: str) -> None:
    os.makedirs(os.path.dirname(pfad) or ".", exist_ok=True)
    with open(pfad, "w", encoding="utf-8") as f:
        json.dump({"hinweis": "Maschinen-Gedaechtnis fuer check_urls.py: was "
                              "war beim letzten Lauf tot. NICHT von Hand "
                              "pflegen — dafuer ist url_bekannt_tot.json da.",
                   "stand": heute, "tot": sorted(tot)}, f,
                  ensure_ascii=False, indent=1)
        f.write("\n")


def aus_generiertem_cache(url: str, orte: dict) -> bool:
    """Steht die URL AUSSCHLIESSLICH in generierten Caches?

    Ausschliesslich, nicht irgendwo: steht dieselbe URL auch in einem
    kuratierten Pack, ist sie unser Beleg und damit unsere Aufgabe.
    """
    dateien = set(orte.get(url) or [])
    return bool(dateien) and dateien <= set(GENERIERTE_CACHES)


def teile_nach_herkunft(urls, orte: dict) -> tuple[list[str], list[str]]:
    """(unsere Belege, Fremdreferenzen aus generierten Caches)."""
    eigen, fremd = [], []
    for u in urls:
        (fremd if aus_generiertem_cache(u, orte) else eigen).append(u)
    return eigen, fremd


# --- Statusdatei (Messung U, Bauentwurf B1/B4) -------------------------
# Eigene Datei neben url_tot_stand.json, dessen Format Tests und Alarm-
# logik festhalten. Hier steht je totem Link, SEIT WANN er tot ist und ob
# zwei Laeufe ihn bestaetigt haben. Der Laufzeit-Schutz (B1) blendet nur
# bestaetigte Links aus; ein einzelner Schluckauf versteckt keinen Beleg.
# Liegt in data/_wartung/ (gitignored) — kein Cron schreibt eine
# getrackte Datei.
STATUS_DATEI = "url_status.json"

#: Ab so vielen Tagen meldet der Alarm einen offenen toten Beleg EINMAL
#: als ueberfaellig. Gemessen: Reparaturen dauerten im Median 7 Tage
#: (0–15), zwei Links standen 36 Tage offen (Messung U, M3).
UEBERFAELLIG_TAGE = 7

#: So lange behaelt der Waechter eine tote LIVE-URL im Gedaechtnis und prueft
#: sie jeden Lauf nach, auch wenn die Live-Stichprobe sie nicht mehr zieht.
#: Danach verlaesst sie den Stand, damit er nicht unbegrenzt waechst. Acht
#: woechentliche Laeufe. Kuratierte URLs brauchen keine Grenze: Sie bleiben,
#: solange sie in data/ stehen.
LIVE_GEDAECHTNIS_TAGE = 56


def nachzupruefen(vorher, geprueft, orte, alt_tot, heute) -> set[str]:
    """Tote URLs des letzten Laufs, die diesmal nicht ausgewaehlt wurden, aber
    weiter angezeigt werden koennen (Messung W, 21.12.2026).

    Die Live-Stichprobe wechselt mit dem Datum. 51 von 56 Live-Meldungen
    wurden im Folgelauf nicht wieder geprueft — damit fielen sie aus dem
    Stand, wurden nie ``bestaetigt`` (B1 blendete sie nie aus) und waren
    "neu", sobald die Stichprobe sie wieder traf.

    - steht die URL noch in data/: nachpruefen (Tier-3-Stichprobe, Tier 2)
    - war sie laut Statusdatei live und ist juenger als
      ``LIVE_GEDAECHTNIS_TAGE``: nachpruefen
    - sonst (ersetzt, geloescht, oder unbekannt): nicht — wie bisher
      "nicht mehr geprueft".
    """
    tag = datetime.date.fromisoformat(heute)
    raus = set()
    for u in vorher - geprueft:
        if orte.get(u):
            raus.add(u)
            continue
        e = alt_tot.get(u) or {}
        if e.get("dateien") != ["live"]:
            continue
        try:
            alter = (tag - datetime.date.fromisoformat(e.get("seit") or heute)).days
        except ValueError:
            continue
        if alter <= LIVE_GEDAECHTNIS_TAGE:
            raus.add(u)
    return raus


def lade_status(pfad: str) -> dict:
    try:
        with open(pfad, encoding="utf-8") as f:
            d = json.load(f)
        return d if isinstance(d, dict) else {}
    except (FileNotFoundError, json.JSONDecodeError):
        return {}


def baue_status(tot, ergebnis_von, verdeckt, vorher, domains_tot, alt, orte,
                geparkt, heute) -> dict:
    """Neue Statusdatei aus diesem Lauf und dem letzten.

    ``seit`` bleibt vom ersten Befund. ``bestaetigt`` heisst: auch im
    vorigen Lauf tot. ``gemahnt`` traegt das Datum, an dem der Alarm den
    Link als ueberfaellig nannte — einmal, nicht jede Woche (#128).
    Geparkte Links mahnt er nie: Dort hat jemand schon entschieden.
    """
    alt_tot = alt.get("tot") or {}
    tag = datetime.date.fromisoformat(heute)
    neu: dict[str, dict] = {}
    for u in sorted(tot):
        a = alt_tot.get(u) or {}
        r = ergebnis_von.get(u) or {}
        e = {"seit": a.get("seit", heute),
             "ursache": a.get("ursache") if u in verdeckt else ursache(r),
             "dateien": orte.get(u) or ["live"],
             "bestaetigt": u in vorher}
        if u in verdeckt and not e["ursache"]:
            e["ursache"] = "verdeckt"
        if a.get("gemahnt"):
            e["gemahnt"] = a["gemahnt"]
        elif (u not in geparkt and e["dateien"] != ["live"]
              and (tag - datetime.date.fromisoformat(e["seit"])).days >= UEBERFAELLIG_TAGE):
            e["gemahnt"] = heute
        neu[u] = e
    alt_dom = alt.get("tote_domains") or {}
    domains = {}
    for h, n in sorted(domains_tot.items()):
        a = alt_dom.get(h) or {}
        domains[h] = {"seit": a.get("seit", heute), "urls": n,
                      "bestaetigt": h in alt_dom}
    return {"hinweis": "Maschinen-Gedaechtnis von check_urls.py: tote Links mit "
                       "Alter und Bestaetigung. Liest der Laufzeit-Schutz. "
                       "NICHT von Hand pflegen.",
            "stand": heute, "tot": neu, "tote_domains": domains}


def schreibe_status(pfad: str, status: dict) -> None:
    os.makedirs(os.path.dirname(pfad) or ".", exist_ok=True)
    tmp = pfad + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(status, f, ensure_ascii=False, indent=1)
        f.write("\n")
    os.replace(tmp, pfad)


def alarm_zusatz(ueberfaellig, neue_domains, status) -> str:
    """Tote Domains als EINE Zeile je Domain (Logically: 2.914 URLs waeren
    sonst 2.914 Zeilen), danach die erstmals ueberfaelligen Belege mit
    Alter."""
    zeilen = []
    for h in neue_domains:
        zeilen.append(f"Domain tot: {h} ({status['tote_domains'][h]['urls']} URLs)")
    for u in ueberfaellig[:10]:
        e = status["tot"][u]
        zeilen.append(f"offen seit {e['seit']} ({e['ursache']}): "
                      f"{', '.join(e['dateien'])}: {u}")
    return ("\n\n" + "\n".join(zeilen)) if zeilen else ""


def alarm_text(neu_tot, wieder_da, tot, orte, stand_datum) -> str:
    """Der Push nennt die VERAENDERUNG zuerst, den Bestand danach.

    Vorher stand im Titel die Zahl aller nicht-geparkten toten Links — am
    12.10.2026 waren das 64, von denen 27 der 30 angezeigten schon in der
    Vorwoche gemeldet worden waren. Ein Waechter, der jede Woche dasselbe
    ruft, wird abgeschaltet (#128, #236).
    """
    neu_eigen, neu_fremd = teile_nach_herkunft(neu_tot, orte)
    best_eigen, best_fremd = teile_nach_herkunft(sorted(tot), orte)
    # Live-Links (kein Fundort in data/) stehen als EINE Zeile je Host nach
    # den kuratierten Belegen. Am 21.12.2026 waren 21 von 23 Zeilen live —
    # 7 CDC-Links aus einem RSS-Feed in 7 Zeilen, die zwei Belege, an denen
    # jemand arbeiten kann, gingen darin unter (Messung W).
    neu_live = [u for u in neu_eigen if not orte.get(u)]
    neu_kur = [u for u in neu_eigen if orte.get(u)]
    seit = f" seit {stand_datum}" if stand_datum else ""
    davon = f" (davon {len(neu_live)} live)" if neu_live else ""
    zeilen = [
        f"{len(neu_tot)} neu tot{seit}: "
        f"{len(neu_eigen)} in Belegen, {len(neu_fremd)} in generierten Caches{davon}",
        f"Bestand: {len(tot)} tot — {len(best_eigen)} in Belegen, "
        f"{len(best_fremd)} in generierten Caches",
    ]
    if wieder_da:
        zeilen.append(f"{len(wieder_da)} wieder erreichbar")
    zeilen.append("")
    for u in (neu_kur + neu_fremd)[:10]:
        zeilen.append(f"{', '.join(orte.get(u))}: {u}")
    je_host: dict[str, list[str]] = {}
    for u in neu_live:
        je_host.setdefault(_host(u), []).append(u)
    for h, us in sorted(je_host.items(), key=lambda x: (-len(x[1]), x[0]))[:10]:
        zeilen.append(f"live: {h} {len(us)} neu tot (z. B. {us[0]})")
    return "\n".join(zeilen)[:3800]


def post_alert(webhook: str, title: str, message: str) -> None:
    """ntfy-Push — gleiche Mechanik wie quellen_lebenszeichen."""
    if not webhook:
        print("WARN: kein EVIDORA_ALERT_WEBHOOK gesetzt — kein Push", file=sys.stderr)
        return
    import urllib.request
    try:
        req = urllib.request.Request(
            webhook, data=message.encode("utf-8"),
            headers={"Title": title, "Priority": "high", "Tags": "link"})
        urllib.request.urlopen(req, timeout=10)
        print("Alert gesendet.")
    except Exception as e:  # noqa: BLE001
        print(f"WARN: Alert-Push fehlgeschlagen: {e}", file=sys.stderr)


def categorize(status: int | None) -> str:
    if status is None:
        return "ERROR"
    if 200 <= status < 300:
        return "OK"
    if 300 <= status < 400:
        return "REDIRECT"
    if 400 <= status < 500:
        return f"4xx ({status})"
    if 500 <= status < 600:
        return f"5xx ({status})"
    return "OTHER"


def report(results_by_tier: dict[str, list[dict]]) -> None:
    print("\n=== URL Health Check ===")
    for tier, results in results_by_tier.items():
        n = len(results)
        if n == 0:
            continue
        cats = Counter(categorize(r["status"]) for r in results)
        ok = cats.get("OK", 0)
        print(f"\n{tier}: {n} URLs")
        for cat, count in sorted(cats.items()):
            pct = count / n * 100
            print(f"  {cat:12s}  {count:4d}  ({pct:.1f} %)")

        # List broken URLs
        broken = [r for r in results
                  if r["status"] is None or (r["status"] is not None and r["status"] >= 400)]
        if broken:
            print(f"\n  Broken / Error in {tier} ({len(broken)}):")
            for r in broken[:30]:  # limit output
                marker = r["status"] if r["status"] else r.get("error", "?")[:40]
                print(f"    [{marker}] {r['url']}")
            if len(broken) > 30:
                print(f"    ... and {len(broken) - 30} more (see --out file)")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

async def main_async(args: argparse.Namespace) -> int:
    data_dir = args.data_dir
    results_by_tier: dict[str, list[dict]] = {}

    # Static URLs from data/*.json
    tiers = collect_urls(args.tier, data_dir)
    for tier_label, urls in tiers.items():
        if not urls:
            continue
        print(f"[{tier_label}] checking {len(urls)} URLs ...")
        results = await check_urls(urls, concurrency=args.concurrency)
        results_by_tier[tier_label] = results

    # Tote Domains in den grossen externen Dumps (Tier 3)
    domains_tot: dict[str, int] = {}
    if args.tier in ("3", "all"):
        dump_urls = set()
        for f in TIER_3_FILES:
            dump_urls |= extract_urls(os.path.join(data_dir, f))
        domains_tot = await tote_domains(dump_urls)
        print(f"[tier3] {len(domains_tot)} von "
              f"{len({_host(u) for u in dump_urls})} Domains loesen nicht auf")

    # Live URLs (optional)
    if args.live > 0:
        live_urls = await fetch_live_urls(args.backend,
                                           args.api_key or os.getenv("EVIDORA_TEST_API_KEY"),
                                           args.live)
        if live_urls:
            print(f"[live] checking {len(live_urls)} URLs ...")
            results_by_tier["live"] = await check_urls(live_urls,
                                                       concurrency=args.concurrency)

    # Gedaechtnis: was beim letzten Lauf tot war und diesmal nicht gezogen
    # wurde, wird nachgeprueft (Messung W). Sonst wechselt die Live-Auswahl
    # die toten Links weg, bevor sie jemand bestaetigt.
    heute = datetime.date.today().isoformat()
    stand = args.stand or stand_pfad(data_dir)
    vorher, stand_datum = lade_stand(stand)
    status_pfad = getattr(args, "status", None) or os.path.join(
        os.path.dirname(stand) or ".", STATUS_DATEI)
    alt = lade_status(status_pfad)
    orte = herkunft(data_dir)
    schon = {r["url"] for ergebnisse in results_by_tier.values() for r in ergebnisse}
    nach = nachzupruefen(vorher, schon, orte, alt.get("tot") or {}, heute)
    if nach:
        print(f"[nachpruefung] checking {len(nach)} URLs, die beim letzten Lauf tot waren ...")
        results_by_tier["nachpruefung"] = await check_urls(nach, concurrency=args.concurrency)

    report(results_by_tier)

    if args.out:
        with open(args.out, "w", encoding="utf-8") as f:
            json.dump(results_by_tier, f, ensure_ascii=False, indent=2)
        print(f"\nFull results -> {args.out}")

    # Tot heisst 404/410 oder erloschene Domain. Frueher war der Exit-Code bei
    # JEDEM Status >= 400 gesetzt, auch bei den ~100 Sperren (403) — der Lauf
    # war damit immer "rot", schrieb in ein Log, das niemand las, und
    # alarmierte nie.
    tot = {r["url"] for results in results_by_tier.values() for r in results if ist_tot(r)}
    bekannt = lade_bekannt(args.bekannt)
    neu, weiter, erledigt = vergleiche(tot, bekannt)

    # Veraenderung gegen den LETZTEN LAUF — nicht gegen die handgepflegte
    # Parkliste. Die wird nur mit --schreibe-bekannt fortgeschrieben, und
    # der Cron tut das nicht; deshalb meldete dieser Waechter jede Woche
    # dieselben 60+ Links als "neu".
    # Tot bleibt tot, bis der Link wieder ABRUFBAR ist (Messung U,
    # 1.12.2026). CDC, ACSM und NABU antworteten nach dem 404 mit einer
    # Bot-Sperre (403) — der Waechter meldete sie als "wieder erreichbar",
    # im Browser waren sie weiter weg. Eine Sperre, ein Timeout oder 5xx
    # beweist nicht, dass ein toter Link lebt.
    ergebnis_von = {r["url"]: r for ergebnisse in results_by_tier.values()
                    for r in ergebnisse}
    verdeckt = {u for u in vorher - tot
                if u in ergebnis_von and not ist_abrufbar(ergebnis_von[u])}
    tot = tot | verdeckt
    neu, weiter, erledigt = vergleiche(tot, bekannt)
    neu_tot = sorted(tot - vorher) if stand_datum else []
    # Eine URL auf einer schon gemeldeten toten Domain ist keine Neuigkeit:
    # die Domain stand als EINE Zeile im Alarm, B1 blendet sie ueber den Host
    # aus. 39 von 98 Meldungen (7.–21.12.2026) lagen auf
    # www.logicallyfacts.com (Messung W). Im Stand und in der Statusdatei
    # bleiben sie.
    bekannte_domains = set(alt.get("tote_domains") or {})
    auf_toter_domain = [u for u in neu_tot if _host(u) in bekannte_domains]
    neu_tot = [u for u in neu_tot if _host(u) not in bekannte_domains]
    # "Wieder erreichbar" nur, wo diesmal tatsaechlich nachgesehen wurde.
    # Am 12.10.2026 meldete der Waechter die zehn Links, die #244 ERSETZT
    # hatte, als "wieder erreichbar" — `vorher - tot` verwechselt "lebt
    # wieder" mit "steht nicht mehr in den Daten". Fuer die Frage "muss
    # jemand etwas tun?" ist das der Unterschied zwischen einer guten
    # Nachricht und einer erledigten Aufgabe.
    geprueft = {r["url"] for ergebnisse in results_by_tier.values()
                for r in ergebnisse}
    wieder_da = sorted((vorher - tot) & geprueft)
    nicht_mehr_geprueft = sorted((vorher - tot) - geprueft)

    eigen, fremd = teile_nach_herkunft(sorted(tot), orte)
    print(f"\n=== Tote Links: {len(tot)} — {len(eigen)} in Belegen, "
          f"{len(fremd)} in generierten Caches (MITRE/CORDIS)")
    print(f"    Parkliste: {len(weiter)} geparkt, {len(neu)} ungeparkt, "
          f"{len(erledigt)} geparkte nicht mehr tot")
    gesperrt = [r["url"] for ergebnisse in results_by_tier.values()
                for r in ergebnisse if r.get("bot_wall")]
    if gesperrt:
        print(f"    Bot-Sperre statt Seite, nicht als tot gezaehlt: "
              f"{len(gesperrt)}")
        for u in gesperrt[:5]:
            print(f"  SPERRE   {', '.join(orte.get(u) or ['live'])[:40]:<40} {u}")
    if stand_datum:
        print(f"    Veraenderung seit {stand_datum}: {len(neu_tot)} neu tot, "
              f"{len(wieder_da)} wieder erreichbar, "
              f"{len(nicht_mehr_geprueft)} nicht mehr geprueft")
        if auf_toter_domain:
            print(f"    Dazu {len(auf_toter_domain)} auf bekannter toter Domain "
                  f"(nicht einzeln gemeldet): "
                  + ", ".join(sorted({_host(u) for u in auf_toter_domain})))
    else:
        print("    Keine Stand-Datei — dieser Lauf legt die Basislinie an, "
              "kein Alarm.")

    for u in neu_tot:
        print(f"  NEU TOT  {', '.join(orte.get(u) or ['live'])[:40]:<40} {u}")
    for u in wieder_da:
        print(f"  WIEDER DA {', '.join(orte.get(u) or ['live'])[:39]:<39} {u}")
    for u in nicht_mehr_geprueft:
        # Meist: aus den Daten entfernt (ersetzt oder geloescht). Bei
        # Live-URLs kann es auch heissen, dass diesmal andere Claims
        # gezogen wurden — deshalb die zurueckhaltende Formulierung.
        print(f"  NICHT MEHR GEPRUEFT{'':<30} {u}")
    # Der Rueckstand, an dem jemand arbeiten KANN: unsere eigenen Belege.
    offen_eigen = [u for u in eigen if u not in neu_tot]
    if offen_eigen:
        print(f"\n--- Rueckstand in Belegen ({len(offen_eigen)}), "
              f"die ersten 20:")
        for u in offen_eigen[:20]:
            print(f"  TOT  {', '.join(orte.get(u) or ['live'])[:40]:<40} {u}")

    if args.schreibe_bekannt:
        eintraege = bekannt_eintraege(tot, bekannt, orte, heute)
        with open(args.bekannt, "w", encoding="utf-8") as f:
            json.dump({"hinweis": "Bekannte tote Beleg-Links. Nur NEUE tote Links "
                                  "alarmieren. Reparierte Links hier entfernen "
                                  "(check_urls.py --schreibe-bekannt).",
                       "tot": eintraege}, f, ensure_ascii=False, indent=1)
            f.write("\n")
        print(f"Liste bekannter toter Links geschrieben: {args.bekannt} ({len(eintraege)})")

    schreibe_stand(stand, tot, heute)

    # Statusdatei fuer den Laufzeit-Schutz und das Alter im Alarm.
    status = baue_status(tot, ergebnis_von, verdeckt, vorher, domains_tot,
                         alt, orte, set(bekannt), heute)
    alt_tot = alt.get("tot") or {}
    ueberfaellig = [u for u, e in status["tot"].items()
                    if e.get("gemahnt") and not (alt_tot.get(u) or {}).get("gemahnt")]
    neue_domains = (sorted(h for h in status["tote_domains"]
                           if h not in alt.get("tote_domains", {}))
                    if stand_datum else [])
    schreibe_status(status_pfad, status)
    if verdeckt:
        print(f"    Weiter tot hinter Sperre/Stoerung (nicht 'wieder da'): "
              f"{len(verdeckt)}")
    for h in sorted(status["tote_domains"]):
        print(f"  TOTE DOMAIN {h}  ({status['tote_domains'][h]['urls']} URLs)")
    for u in ueberfaellig:
        print(f"  UEBERFAELLIG seit {status['tot'][u]['seit']}  {u}")

    if neu_tot or ueberfaellig or neue_domains:
        teile = []
        if neu_tot:
            n_live = sum(1 for u in neu_tot if not orte.get(u))
            teile.append(f"{len(neu_tot)} neu tote Beleg-Links"
                         + (f" (davon {n_live} live)" if n_live else ""))
        if neue_domains:
            teile.append(f"{len(neue_domains)} tote Domain(s)")
        if ueberfaellig:
            teile.append(f"{len(ueberfaellig)} seit {UEBERFAELLIG_TAGE}+ Tagen offen")
        text = (alarm_text(neu_tot, wieder_da, tot, orte, stand_datum)
                + alarm_zusatz(ueberfaellig, neue_domains, status))[:3800]
        post_alert(args.alert_webhook, "Evidora: " + ", ".join(teile), text)
        return 2
    return 0


def main() -> None:
    ap = argparse.ArgumentParser(description="Check URL health across data/*.json + optional live evidence URLs.")
    ap.add_argument("--tier", choices=["1", "2", "3", "all"], default="1",
                    help="Which tier(s) to check (default: 1)")
    ap.add_argument("--live", type=int, default=0,
                    help="Optionally fire N claims and check evidence URLs (default: 0)")
    ap.add_argument("--backend", default=os.getenv("EVIDORA_URL", "https://evidora.eu"))
    ap.add_argument("--api-key", default=None)
    ap.add_argument("--concurrency", type=int, default=20)
    ap.add_argument("--out", default=None,
                    help="Write full result JSON to this path")
    ap.add_argument("--data-dir", default="data")
    ap.add_argument("--bekannt", default=BEKANNT_TOT_PFAD,
                    help="Liste bekannter toter Links (nur neue alarmieren)")
    ap.add_argument("--stand", default=None,
                    help="Maschinen-Gedaechtnis (Default: "
                         "<data-dir>/_wartung/url_tot_stand.json). Daraus "
                         "wird die VERAENDERUNG seit dem letzten Lauf "
                         "berechnet — nicht aus der Parkliste.")
    ap.add_argument("--status", default=None,
                    help="Statusdatei mit Alter je totem Link (Default: neben "
                         "der Stand-Datei, <data-dir>/_wartung/url_status.json)")
    ap.add_argument("--schreibe-bekannt", action="store_true",
                    help="Liste bekannter toter Links aus diesem Lauf neu schreiben")
    ap.add_argument("--alert-webhook", default=os.getenv("EVIDORA_ALERT_WEBHOOK", ""))
    args = ap.parse_args()

    try:
        rc = asyncio.run(main_async(args))
    except KeyboardInterrupt:
        rc = 130
    sys.exit(rc)


if __name__ == "__main__":
    main()
