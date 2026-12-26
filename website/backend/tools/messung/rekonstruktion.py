#!/usr/bin/env python3
"""Baut aus einer Prod-Antwort die Nachricht nach, die das Sprachmodell gesehen hat.

Damit lassen sich Belege EINMAL auf Prod erfassen und danach nur die Synthese
wiederholen (im Container ``wartung``), ohne die Quellen neu abzufragen.

Das Problem dahinter: ``raw_sources`` in der Antwort ist fuer den Export bereinigt
(``services/_export_sanitize.py``). Der ``kernsatz_fuer_synthesizer`` und die
STRUKTURELL-Direktiven fehlen dort, das Modell hat sie aber gesehen. Dieses Werkzeug
laesst die statischen Dienste lokal noch einmal laufen (Netz gesperrt, kein Modell)
und fuehrt jeden bereinigten Text auf sein Original zurueck:
``_sanitize_text(original) == bereinigt``. Danach baut der ECHTE
``synthesize_results`` den Prompt; Reranker und Modellaufruf sind Attrappen.

Aufruf (lokal, Python ab 3.10):

    python3 tools/messung/rekonstruktion.py erfassung.jsonl nachrichten.json

``erfassung.jsonl``: je Zeile ``{"id", "claim", "frame"}``, ``frame`` ist das ganze
result-Objekt der SSE-Antwort. Ausgabe: ``[{"id", "messages"}]``. Oder im Skript:

    import rekonstruktion as R
    messages, info = await R.nachricht(frame, claim)

DER CODESTAND MUSS DER VON PROD BEI DER ERFASSUNG SEIN. Anderer Stand:
``EVIDORA_BACKEND=<pfad zu website/backend>`` setzen, bevor das Modul geladen wird.

Zwei Durchgaenge (Fehler vom 26.12.2026)
========================================
Bis dahin lag das Skript als Kopie in jedem Messordner, mit nur einem Durchgang.
Drei Luecken liessen Kernsaetze STILL aus dem Prompt fallen:

1. Fakten, die auf Prod nur ueber den Modell-Rueckfall (Cosine,
   ``services/_topic_match.find_matching_items``) kamen, findet der lokale Lauf
   nicht. Mit so einem Prompt ordnete das Modell in 6 von 9 Laeufen eine Zahl der
   falschen Schulstufe zu, mit dem vollstaendigen in 0 von 9.
2. Dienste, die den Kernsatz ueber eine allgemeine Feldschleife ausgeben
   (Eurobarometer, Destatis …), standen nicht in der Dienstliste.
3. Dienste, die ihre Ausgabe kappen (``oeif_zara``: 5 von 21).

Darum gibt im zweiten Durchgang jeder Dienst ALLE Fakten aus, notfalls einzeln. Er
fuellt nur die Zuordnung; die Auswahl der Belege bleibt die von Prod.

Zusage: Bleibt ein Text eines statischen Dienstes ohne Original, bricht
``nachricht`` mit ``NichtZugeordnet`` ab. ``streng=False`` (``--trotzdem``) baut
trotzdem und meldet auf stderr. Der haeufigste Grund ist ein falscher Codestand.

Grenzen
=======
- Quellen, die lokal gar nichts liefern, obwohl ihr Dienst Direktiven kennt (live
  abgefragte wie EMA oder Wikidata), stehen in ``info["nicht_pruefbar"]``.
- Der Export kuerzt auch Live-Texte (bei GDELT die Zeichenpositionen hinter den Themen,
  HTML-Entities). Das laesst sich nicht zurueckholen. Gegen die Tokenzahlen im Prod-Log
  vom 22.12.2026 geprueft, 20 Prompts, die von den Luecken oben nicht betroffen waren:
  14 ohne GDELT stimmen genau, 6 mit GDELT liegen 68 bis 201 Tokens darunter.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import copy
import glob
import importlib
import inspect
import json
import logging
import os
import re
import socket
import sys

BACKEND = os.path.abspath(
    os.environ.get("EVIDORA_BACKEND")
    or os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".."))
if BACKEND not in sys.path:
    sys.path.insert(0, BACKEND)

import services._topic_match as TM                                   # noqa: E402
import services.synthesizer as S                                     # noqa: E402
from services._export_sanitize import _TEXT_FIELDS, _sanitize_text   # noqa: E402

DIENST_TIMEOUT = 10
# Woran man einen Dienst erkennt, dessen Text der Export veraendern kann.
_SPUREN = ("find_matching_items", "ernsatz", "render_data_with_marker", "STRUKTURELL")
_KEINE_DIENSTE = {"synthesizer", "reranker", "verdict_postprocess"}
_DATEI = re.compile(r"[\w-]+\.json")
_ECHT = TM.find_matching_items


class NichtZugeordnet(RuntimeError):
    """Texte statischer Dienste ohne Original: der Prompt waere unvollstaendig."""


# --- Dienste -----------------------------------------------------------------

def _daten_mit_kernsatz() -> set[str]:
    """Datendateien mit Kernsatz. Sie verraten auch Dienste, in deren Code das Wort
    nicht vorkommt, weil eine allgemeine Schleife alle Felder ausgibt."""
    aus = set()
    for p in glob.glob(os.path.join(BACKEND, "data", "*.json")):
        with open(p, encoding="utf-8", errors="replace") as f:
            if "ernsatz" in f.read():
                aus.add(os.path.basename(p))
    return aus


def suchfunktionen() -> list[tuple[str, object]]:
    """Alle ``search_*`` der Dienste, deren Text der Export veraendern kann."""
    mit_kernsatz, aus = _daten_mit_kernsatz(), []
    for p in sorted(glob.glob(os.path.join(BACKEND, "services", "*.py"))):
        name = os.path.basename(p)[:-3]
        if name.startswith("_") or name in _KEINE_DIENSTE:
            continue
        with open(p, encoding="utf-8") as f:
            text = f.read()
        if not any(s in text for s in _SPUREN) and not mit_kernsatz & set(_DATEI.findall(text)):
            continue
        modul = importlib.import_module("services." + name)
        aus += [(name, f) for k, f in vars(modul).items()
                if k.startswith("search_") and inspect.iscoroutinefunction(f)
                and f.__module__ == modul.__name__]
    return aus


_SUCHE: list | None = None


def _suche() -> list:
    global _SUCHE
    if _SUCHE is None:
        _SUCHE = suchfunktionen()
    return _SUCHE


# --- Abgeschirmter Lauf ------------------------------------------------------

@contextlib.contextmanager
def _abgeschirmt():
    """Kein Netz und keine Logzeilen (sie koennten Claim-Text tragen), danach wie vorher."""
    def kein_netz(*a, **k):
        raise OSError("Netz in der Rekonstruktion gesperrt")
    alt = socket.socket.connect, socket.getaddrinfo, logging.root.manager.disable
    socket.socket.connect, socket.getaddrinfo = kein_netz, kein_netz
    logging.disable(logging.CRITICAL)
    try:
        yield
    finally:
        socket.socket.connect, socket.getaddrinfo = alt[0], alt[1]
        logging.disable(alt[2])


@contextlib.contextmanager
def _alle_fakten():
    """``find_matching_items`` gibt in jedem Dienst alle Fakten zurueck, mit der
    Herkunft ``exact=False`` wie beim Modell-Rueckfall.

    Liefert ein Steuer-Dict: ``nur`` waehlt einen einzelnen Fakt, ``angeboten`` sagt,
    wie viele der letzte Aufruf hatte."""
    stand = {"nur": None, "angeboten": 0}

    def alle(static_path, items_key, **_):
        fakten = list((TM.load_json_mtime_aware(static_path) or {}).get(items_key) or [])
        stand["angeboten"] = max(stand["angeboten"], len(fakten))
        if stand["nur"] is not None:
            fakten = fakten[stand["nur"]:stand["nur"] + 1]
        return TM._tag_provenance(fakten, exact=False)

    module = [m for m in list(sys.modules.values())
              if getattr(m, "find_matching_items", None) is _ECHT]
    for m in module:
        m.find_matching_items = alle
    try:
        yield stand
    finally:
        for m in module:
            m.find_matching_items = _ECHT


# --- Zuordnung ---------------------------------------------------------------

class Zuordnung:
    """Bereinigter Text -> Original, je Quelle und Feld."""

    def __init__(self):
        self.originale: dict[tuple, str] = {}
        self.quellen: set[str] = set()     # jeder befragte Dienst, auch ohne Treffer
        self.statisch: set[str] = set()    # Quellen, die ohne Netz Text liefern
        self.fehler: list[str] = []

    def merke(self, antwort: dict | None) -> int:
        quelle, ergebnisse = (antwort or {}).get("source"), (antwort or {}).get("results") or []
        if quelle:
            self.quellen.add(quelle)
        for r in ergebnisse:
            for feld in _TEXT_FIELDS:
                v = r.get(feld)
                if isinstance(v, str) and v:
                    self.statisch.add(quelle)
                    # Der erste gewinnt: Der exakte Durchgang kommt vor dem zweiten.
                    self.originale.setdefault((quelle, feld, _sanitize_text(v)), v)
        return len(ergebnisse)

    def offen(self, quellen: list) -> tuple[list[dict], list[str]]:
        """-> (Texte statischer Dienste ohne Original, Quellen ohne lokalen Vergleich)."""
        echte = {(q, f, v) for (q, f, _), v in self.originale.items()}
        offen, unpruefbar = [], set()
        for q in quellen:
            name = q.get("source")
            if name not in self.quellen:
                continue
            for r in q.get("results") or []:
                for feld in _TEXT_FIELDS:
                    t = r.get(feld)
                    if not isinstance(t, str) or not t:
                        continue
                    if name not in self.statisch:
                        unpruefbar.add(name)
                    elif (name, feld, t) not in self.originale and (name, feld, t) not in echte:
                        offen.append({"quelle": name, "feld": feld,
                                      "titel": str(r.get("indicator_name") or r.get("title") or "")[:80]})
        return offen, sorted(unpruefbar)


async def _frage(name: str, f, analysis: dict, z: Zuordnung, melden: bool) -> int:
    try:
        return z.merke(await asyncio.wait_for(f(copy.deepcopy(analysis)), DIENST_TIMEOUT))
    except Exception as e:                                      # noqa: BLE001
        if melden:
            z.fehler.append(f"{name}: {type(e).__name__}")
        return 0


async def zuordnung(analysis: dict) -> Zuordnung:
    """Laesst die Dienste zweimal laufen: erst wie auf Prod, dann mit allen Fakten."""
    z, suche = Zuordnung(), _suche()
    with _abgeschirmt():
        for name, f in suche:
            await _frage(name, f, analysis, z, melden=True)
        with _alle_fakten() as stand:
            for name, f in suche:
                stand.update(nur=None, angeboten=0)
                n = await _frage(name, f, analysis, z, melden=False)
                if n < stand["angeboten"]:      # Dienst kappt seine Ausgabe: Fakten einzeln
                    for i in range(stand["angeboten"]):
                        stand["nur"] = i
                        await _frage(name, f, analysis, z, melden=False)
    return z


# --- Nachbau -----------------------------------------------------------------

class _Fertig(Exception):
    pass


async def _baue(claim: str, analysis: dict, quellen: list, lang: str) -> list[dict]:
    """Der echte Prompt-Bau; Reranker (lief schon auf Prod) und Modell sind Attrappen."""
    halt = {}

    async def fang(messages, **_):
        halt["m"] = messages
        raise _Fertig
    alt = S.rerank_results, S.chat_completion
    S.rerank_results, S.chat_completion = (lambda c, s: s), fang
    try:
        with _abgeschirmt():
            await S.synthesize_results(claim, analysis, quellen, lang=lang)
    except _Fertig:
        pass
    finally:
        S.rerank_results, S.chat_completion = alt
    if "m" not in halt:
        raise RuntimeError("synthesize_results hat das Modell nicht aufgerufen")
    return halt["m"]


async def nachricht(frame: dict, claim: str, lang: str = "de", *, streng: bool = True) -> tuple[list[dict], dict]:
    """-> (messages, info). ``frame`` ist das result-Objekt aus der SSE-Antwort.

    ``info``: ``ersetzt`` (zurueckgesetzte Texte), ``nicht_zugeordnet``,
    ``nicht_pruefbar``, ``dienst_fehler``, ``quellen`` (mit Originaltexten).
    Wirft ``NichtZugeordnet``, wenn ein Text eines statischen Dienstes kein Original
    hat; mit ``streng=False`` nur eine Meldung auf stderr."""
    quellen, analysis = copy.deepcopy(frame["raw_sources"]), frame["analysis"]
    z = await zuordnung(analysis)
    offen, unpruefbar = z.offen(quellen)
    if offen:
        liste = "\n".join(f"  {o['quelle']} | {o['feld']} | {o['titel']}" for o in offen)
        text = (f"{len(offen)} Texte statischer Dienste ohne Original, ihr Kernsatz kann fehlen "
                f"(Codestand wie Prod bei der Erfassung? Backend: {BACKEND}):\n{liste}")
        if streng:
            raise NichtZugeordnet(text)
        print("WARNUNG: " + text, file=sys.stderr)
    ersetzt = 0
    for q in quellen:
        for r in q.get("results") or []:
            for feld in _TEXT_FIELDS:
                o = z.originale.get((q.get("source"), feld, r.get(feld)))
                if o is not None and o != r.get(feld):
                    r[feld] = o
                    ersetzt += 1
    messages = await _baue(claim, analysis, quellen, lang)
    return messages, {"ersetzt": ersetzt, "nicht_zugeordnet": offen, "nicht_pruefbar": unpruefbar,
                      "dienst_fehler": z.fehler, "quellen": quellen}


async def _haupt(args) -> int:
    aus, kaputt = [], 0
    with open(args.erfassung, encoding="utf-8") as f:
        eintraege = [json.loads(zeile) for zeile in f if zeile.strip()]
    for e in eintraege:
        try:
            m, info = await nachricht(e["frame"], e["claim"], lang=args.lang, streng=not args.trotzdem)
        except NichtZugeordnet as ex:
            kaputt += 1
            print(f"{e['id']}: ABGEBROCHEN, {ex}", file=sys.stderr)
            continue
        aus.append({"id": e["id"], "messages": m})
        print(f"{e['id']}: {len(m[1]['content'])} Zeichen, ersetzt {info['ersetzt']}, "
              f"nicht zugeordnet {len(info['nicht_zugeordnet'])}, nicht pruefbar {info['nicht_pruefbar']}, "
              f"Dienstfehler {info['dienst_fehler']}")
    if kaputt:
        print(f"{kaputt} von {len(eintraege)} Nachrichten unvollstaendig, nichts geschrieben.", file=sys.stderr)
        return 1
    with open(args.nachrichten, "w", encoding="utf-8") as f:
        json.dump(aus, f, ensure_ascii=False)
    return 0


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    p.add_argument("erfassung")
    p.add_argument("nachrichten")
    p.add_argument("--lang", default="de", choices=("de", "en"))
    p.add_argument("--trotzdem", action="store_true",
                   help="auch bauen, wenn Texte ohne Original bleiben (Meldung auf stderr)")
    return p


if __name__ == "__main__":
    sys.exit(asyncio.run(_haupt(_parser().parse_args())))
