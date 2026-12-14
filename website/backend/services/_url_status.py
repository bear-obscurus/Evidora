"""Laufzeit-Schutz: bekannte tote Links erscheinen nicht als Link.

Anlass: Messung U (1.12.2026, ``Evidora Dokumente/links_abrufbar_2026-12-01/``).
- Zwei geparkte tote Belege standen 36 Tage lang als Link im Verdict
  (Amnesty, BMF). Die Parkliste ``tools/url_bekannt_tot.json`` las kein
  Dienst.
- Die Quellenliste unter dem Verdict (``raw_sources``) prueft zur Laufzeit
  niemand. In 20 Prod-Pruefungen waren das 382 von 422 angezeigten Links.
- 2.914 ClaimReview-URLs lagen auf den toten Logically-Domains, eine stand
  live in einer Quellenliste.

Was dieses Modul tut — KEIN HTTP im Request:
- Es liest die Statusdatei des Waechters ``data/_wartung/url_status.json``
  (``tools/check_urls.py`` schreibt sie, gitignored) und die Parkliste.
- Ausgeblendet wird nur, was ZWEI Waechter-Laeufe bestaetigt haben
  (``bestaetigt``), oder was jemand von Hand geparkt hat. Ein einzelner
  Netzschluckauf versteckt keinen lebenden Beleg.
- Die Dateien werden hoechstens alle ``PRUEF_INTERVALL`` Sekunden auf eine
  neue mtime geprueft und dann in einem Thread neu gelesen
  (``asyncio.to_thread``). Keine Dateiarbeit in der Event-Loop.

Ein ausgeblendeter Link verliert nur ``url``; der Eintrag bleibt stehen und
traegt ``url_tot`` (das Frontend zeigt dann den Titel ohne Link). Der
Beleg-Text bleibt, damit ``apply_unbelegt_cap`` nicht faelschlich greift.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from urllib.parse import urlsplit

logger = logging.getLogger("evidora")

_BACKEND = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
STATUS_PFAD = os.path.join(_BACKEND, "data", "_wartung", "url_status.json")
PARK_PFAD = os.path.join(_BACKEND, "tools", "url_bekannt_tot.json")

#: Sekunden zwischen zwei mtime-Pruefungen. Der Waechter laeuft woechentlich;
#: eine Minute Verzug nach seinem Lauf ist bedeutungslos.
PRUEF_INTERVALL = 60.0

_stand: dict = {"urls": frozenset(), "hosts": frozenset(), "mtimes": None, "geprueft": 0.0}
_sperre: asyncio.Lock | None = None


def _host(url: str) -> str:
    try:
        return (urlsplit(url).hostname or "").lower()
    except ValueError:
        return ""


def _mtime(pfad: str):
    try:
        return os.stat(pfad).st_mtime
    except OSError:
        return None


def lies(status_pfad: str = STATUS_PFAD, park_pfad: str = PARK_PFAD) -> tuple[frozenset, frozenset]:
    """(tote URLs, tote Hosts) aus Statusdatei und Parkliste. Synchron — nur
    in einem Thread oder in Tests aufrufen. Kaputte oder fehlende Dateien
    heissen: nichts ausblenden (lieber ein toter Link als ein verschwundener
    lebender)."""
    urls, hosts = set(), set()
    try:
        with open(status_pfad, encoding="utf-8") as f:
            d = json.load(f)
        for u, e in (d.get("tot") or {}).items():
            if isinstance(e, dict) and e.get("bestaetigt"):
                urls.add(u)
        for h, e in (d.get("tote_domains") or {}).items():
            if isinstance(e, dict) and e.get("bestaetigt"):
                hosts.add(h.lower())
    except (OSError, ValueError, AttributeError):
        pass
    try:
        with open(park_pfad, encoding="utf-8") as f:
            urls.update((json.load(f).get("tot") or {}).keys())
    except (OSError, ValueError, AttributeError):
        pass
    return frozenset(urls), frozenset(hosts)


async def aktuell() -> tuple[frozenset, frozenset]:
    """Die aktuelle Menge, bei Bedarf im Thread neu gelesen."""
    global _sperre
    jetzt = time.monotonic()
    if jetzt - _stand["geprueft"] < PRUEF_INTERVALL and _stand["mtimes"] is not None:
        return _stand["urls"], _stand["hosts"]
    if _sperre is None:
        _sperre = asyncio.Lock()
    async with _sperre:
        if time.monotonic() - _stand["geprueft"] < PRUEF_INTERVALL and _stand["mtimes"] is not None:
            return _stand["urls"], _stand["hosts"]
        mtimes = await asyncio.to_thread(lambda: (_mtime(STATUS_PFAD), _mtime(PARK_PFAD)))
        if mtimes != _stand["mtimes"]:
            urls, hosts = await asyncio.to_thread(lies)
            _stand.update(urls=urls, hosts=hosts, mtimes=mtimes)
        _stand["geprueft"] = time.monotonic()
        return _stand["urls"], _stand["hosts"]


def ist_tot(url: str, urls: frozenset, hosts: frozenset) -> bool:
    return bool(url) and (url in urls or _host(url) in hosts)


def _ohne_link(eintrag: dict) -> dict:
    neu = {k: v for k, v in eintrag.items() if k != "url"}
    neu["url_tot"] = eintrag["url"]
    return neu


def entlinke(ergebnis: dict, urls: frozenset, hosts: frozenset) -> int:
    """Nimmt bekannten toten Links in ``evidence`` und ``raw_sources`` das
    ``url``-Feld weg (-> ``url_tot``). Gibt die Zahl zurueck.

    Ersetzt nur die oberste Ebene von ``ergebnis`` durch neue Listen und
    Dicts; vorhandene Objekte werden NIE veraendert. ``raw_sources`` ist
    normalerweise eine tiefe Kopie, im Fehlerfall von
    ``sanitize_sources_for_export`` aber das Original — und das koennen
    Treffer aus dem Speicher-Cache eines Dienstes sein. Ein ``pop`` dort
    haette den Link fuer alle spaeteren Pruefungen geloescht.
    Reine Mengen-Abfragen, keine Ein-/Ausgabe.
    """
    if not urls and not hosts:
        return 0
    n = 0

    def neu_liste(liste):
        nonlocal n
        aus, geaendert = [], False
        for e in liste:
            if isinstance(e, dict) and ist_tot(e.get("url") or "", urls, hosts):
                aus.append(_ohne_link(e)); n += 1; geaendert = True
            else:
                aus.append(e)
        return aus, geaendert

    if isinstance(ergebnis.get("evidence"), list):
        liste, geaendert = neu_liste(ergebnis["evidence"])
        if geaendert:
            ergebnis["evidence"] = liste
    if isinstance(ergebnis.get("raw_sources"), list):
        gruppen, irgendwo = [], False
        for g in ergebnis["raw_sources"]:
            if isinstance(g, dict) and isinstance(g.get("results"), list):
                liste, geaendert = neu_liste(g["results"])
                if geaendert:
                    g = {**g, "results": liste}; irgendwo = True
            gruppen.append(g)
        if irgendwo:
            ergebnis["raw_sources"] = gruppen
    return n


async def schuetze(ergebnis: dict) -> dict:
    """Fuer ``main.py``: vor dem Ausliefern aufrufen. Fehler hier duerfen nie
    eine Pruefung kosten."""
    try:
        urls, hosts = await aktuell()
        n = entlinke(ergebnis, urls, hosts)
        if n:
            logger.info("Laufzeit-Schutz: %d bekannte tote Links ohne Link ausgeliefert", n)
    except Exception as exc:  # noqa: BLE001
        logger.warning("Laufzeit-Schutz uebersprungen: %s", exc)
    return ergebnis
