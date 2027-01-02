"""Kanarien-Lauf: Was bleibt von einem Claim im Arbeitsspeicher?

Kein Test, sondern das Programm, das ``test_claim_speicher.py`` in einem
EIGENEN Prozess startet. Der Lauf fuellt die Speicher aller Dienste mit
Antworten einer Attrappe; im selben Prozess wuerden spaetere Tests daraus
lesen.

Ablauf:
  1. Ein Kunstwort (``KANARIE``) laeuft in vielen Claims durch jeden Trigger
     und jeden Konnektor, den ``main.py`` importiert. Netz gibt es keins:
     Jede HTTP-Anfrage bekommt ``{}``, jede Verbindung wird verweigert.
  2. Jeder Modulspeicher unter ``services``, jeder ``lru_cache`` und der
     Musterspeicher von ``re`` wird nach dem Kunstwort durchsucht.
  3. Die ECHTE Raeum-Schleife laeuft mit vorgestellter Uhr, bis
     ``HOECHSTDAUER_S`` vergangen sind — ohne eine weitere Anfrage.
  4. Noch einmal suchen. Was dann noch da ist, bricht die Zusage in der
     Datenschutzerklaerung.

Ausgabe: eine JSON-Zeile mit ``vorher`` und ``nachher``.
"""

import ast
import asyncio
import functools
import gc
import glob
import importlib
import json
import logging
import random
import re
import socket
import sys
import time
import urllib.parse
from pathlib import Path

BACKEND = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BACKEND))
sys.dont_write_bytecode = True
logging.disable(logging.CRITICAL)

KANARIE = "zyxquarnel"

# Damit die Dienste mit eigenem Abfrage-Speicher sicher anspringen.
GEZIELT = [
    "Der Eisbär ist laut Roter Liste vom Aussterben bedroht",
    "Elfenbein vom Elefanten darf laut CITES gehandelt werden",
    "Aspirin hat laut FDA keine Nebenwirkungen",
    "Laut NBER Studie senkt der Mindestlohn die Beschäftigung",
    "Die Mona Lisa hängt im Louvre laut Europeana",
    "Log4j CVE-2021-44228 ist eine kritische Sicherheitslücke",
    "Das npm Paket lodash hat eine Schwachstelle",
    "Laut ERIC verbessert Hausübung die Lernleistung in der Schule",
    "Laut RIS ist Cannabis nach dem Suchtmittelgesetz verboten",
    "Die Hauptstadt von Australien ist Sydney",
    "Guntramsdorf liegt in Niederösterreich",
    "ChatGPT KI-Vorfall mit autonomem Auto laut AI Incident Database",
    "Der Barock ist ein Kunststil laut Getty",
    "Open Access Bücher über Klimawandel laut DOAB",
    "Die Website orf.at ist nicht barrierefrei laut WAVE",
    "Die Website orf.at ist unsicher laut Mozilla Observatory",
    "In Österreich gibt es 5 Millionen Katholiken und viele Kirchenaustritte",
    "Opioid-Therapie braucht laut AHRQ regelmäßige Wirksamkeitsprüfung",
    "Laut BIS steigen die Kredite an Haushalte in Österreich",
]


def _netz_abklemmen():
    import httpx

    def antwort(req):
        return httpx.Response(200, json={}, request=req)

    async def async_antwort(self, req):
        return antwort(req)

    httpx.AsyncHTTPTransport.handle_async_request = async_antwort
    httpx.HTTPTransport.handle_request = lambda self, req: antwort(req)

    def zu(*a, **k):
        raise OSError("Netz im Kanarien-Lauf gesperrt")

    socket.create_connection = zu
    socket.getaddrinfo = zu


def _trigger_und_konnektoren():
    """Alles, was ``main.py`` importiert — ohne ``main`` selbst zu laden."""
    trigger, konnektoren = {}, {}
    baum = ast.parse((BACKEND / "main.py").read_text(encoding="utf-8"))
    for n in ast.walk(baum):
        if not (isinstance(n, ast.ImportFrom) and (n.module or "").startswith("services.")):
            continue
        modul = importlib.import_module(n.module)
        for a in n.names:
            if a.name.startswith("claim_mentions"):
                trigger[a.name] = getattr(modul, a.name)
            elif a.name.startswith("search_"):
                konnektoren[a.name] = getattr(modul, a.name)
    return trigger, konnektoren


def _formulierungen(n):
    """Eine feste Stichprobe der dokumentierten Claim-Formulierungen."""
    alle = []

    def geh(x):
        if isinstance(x, dict):
            for k, v in x.items():
                if k == "claim_phrasings_handled" and isinstance(v, list):
                    alle.extend(s for s in v if isinstance(s, str))
                else:
                    geh(v)
        elif isinstance(x, list):
            for v in x:
                geh(v)

    for p in sorted(glob.glob(str(BACKEND / "data" / "*_pack.json"))):
        geh(json.loads(Path(p).read_text(encoding="utf-8")))
    random.Random(1).shuffle(alle)
    return alle[:n]


async def _pruefe(claim, trigger, konnektoren, alle_konnektoren):
    from services import _log_redaktion, cache, verdict_cache
    from services._reranker_backup import _encode_claim_cached

    claim = f"{claim} {KANARIE}"
    _log_redaktion.merke_anfrage(claim)
    # Ein paar dokumentierte Formulierungen sind ganz klein geschrieben. Die Stichprobe
    # wechselt mit jeder neuen Formulierung, dann steht hier das erste Wort.
    gross = [w for w in claim.split() if w[:1].isupper()][:4] or claim.split()[:1]
    analyse = {
        "claim": claim, "original_claim": claim, "category": "other",
        "subcategory": "", "confidence": 0.9, "ner_entities": {},
        "entities": gross + [f"{gross[0]} {KANARIE}", KANARIE],
        "pubmed_queries": [claim], "factcheck_queries": [claim],
        "spacy_keywords": [KANARIE, *gross],
    }
    module = set()
    for name, f in trigger.items():
        # Der einzige Trigger, der auch die Analyse sehen will.
        if f(claim, analyse) if name == "claim_mentions_trade" else f(claim):
            module.add(f.__module__)
    for name, f in konnektoren.items():
        if not (alle_konnektoren or f.__module__ in module):
            continue
        try:
            ergebnis = await asyncio.wait_for(f(analyse), 5)
        except Exception:       # die Attrappe liefert nicht jedes Format
            ergebnis = {"results": []}
        cache.put(name, analyse, ergebnis)
    # Ein Quellen-Ergebnis, das den Claim zitiert — die Attrappe liefert keins.
    cache.put("Kanarie", analyse, {"results": [{"titel": claim}]})
    _encode_claim_cached(_Modell(), claim)
    verdict_cache.put(claim, {"verdict": "true", "confidence": 0.95,
                              "summary": claim})


class _Modell:
    """Attrappe des Embedding-Modells, mit dem Wort-Cache des Tokenizers."""

    def __init__(self):
        self.woerter = {}
        self.tokenizer = self.backend_tokenizer = self.model = self

    def encode(self, text, **_):
        self.woerter[text] = 1
        return [0.0]

    def _clear_cache(self):
        self.woerter.clear()


def _hat(x, tiefe=0, gesehen=None):
    gesehen = set() if gesehen is None else gesehen
    if isinstance(x, str):
        return KANARIE in x.lower()
    if isinstance(x, _Modell):
        return _hat(x.woerter)
    if id(x) in gesehen or tiefe > 9:
        return False
    gesehen.add(id(x))
    if isinstance(x, dict):
        return any(_hat(k, tiefe + 1, gesehen) or _hat(v, tiefe + 1, gesehen)
                   for k, v in x.items())
    if isinstance(x, (list, tuple, set, frozenset)):
        return any(_hat(v, tiefe + 1, gesehen) for v in x)
    return False


def suche():
    """Namen aller Speicher, in denen das Kunstwort steht."""
    funde = set()
    for name, modul in list(sys.modules.items()):
        if name == "services" or name.startswith("services."):
            for k, v in list(vars(modul).items()):
                if _hat(v):
                    funde.add(f"{name.removeprefix('services.')}.{k}")
    for o in gc.get_objects():
        if type(o) is functools._lru_cache_wrapper:
            # Die Eintraege eines lru_cache: ein dict mit den Schluesseln, dazu
            # Schluessel und Ergebnisse als direkte Verweise.
            if any(_hat(r) for r in gc.get_referents(o)
                   if isinstance(r, (str, tuple, list))
                   or type(r) is dict and "__wrapped__" not in r):
                funde.add(f"{(o.__module__ or '').removeprefix('services.')}.{o.__qualname__}")
    for k in ("_cache", "_cache2"):
        if any(_hat(schluessel) for schluessel in getattr(re, k, ())):
            funde.add("re")
    return sorted(funde)


def _lass_zeit_vergehen(sekunden):
    """Die echte Raeum-Schleife, mit vorgestellter Uhr statt Wartezeit."""
    from services import _claim_speicher

    vorgestellt = 0.0
    echt_time, echt_mono, echt_sleep = time.time, time.monotonic, asyncio.sleep

    async def schnell(s, *_):
        nonlocal vorgestellt
        if vorgestellt + s > sekunden:
            raise asyncio.CancelledError
        vorgestellt += s
        await echt_sleep(0)

    time.time = lambda: echt_time() + vorgestellt
    time.monotonic = lambda: echt_mono() + vorgestellt
    asyncio.sleep = schnell
    try:
        asyncio.run(_claim_speicher.raeume_regelmaessig())
    except asyncio.CancelledError:
        pass
    finally:
        time.time, time.monotonic, asyncio.sleep = echt_time, echt_mono, echt_sleep


def main():
    from services import _claim_speicher, _st_model

    _netz_abklemmen()
    trigger, konnektoren = _trigger_und_konnektoren()
    claims = GEZIELT + _formulierungen(40)
    # Auch dort kein echtes Modell laden, wo sentence-transformers liegt.
    _st_model._unavailable = True

    async def alle():
        for i, c in enumerate(claims):
            await _pruefe(c, trigger, konnektoren, alle_konnektoren=i == 0)

    asyncio.run(alle())
    _st_model._model = _Modell()
    _st_model._model.encode(KANARIE)
    re.search(rf"\b{KANARIE}\b", "")     # wie _factcheck_rss._word_hit
    # Wie httpx ueber http.cookiejar, aber in jeder Python-Version: Seit 3.14
    # laeuft urlparse am Speicher von urlsplit vorbei, Prod hat 3.12.
    urllib.parse.urlsplit(f"https://example.org/?q={KANARIE}")
    vorher = suche()
    _lass_zeit_vergehen(_claim_speicher.HOECHSTDAUER_S)
    print(json.dumps({"claims": len(claims), "trigger": len(trigger),
                      "konnektoren": len(konnektoren),
                      "vorher": vorher, "nachher": suche()}))


if __name__ == "__main__":
    main()
