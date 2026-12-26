#!/usr/bin/env python3
"""NUR die Synthese auf festen Nachrichten, im Einmal-Container ``wartung``.

Gestartet wird es lokal ueber ``synthese_lauf.sh``; das laedt hoch, rechnet
vorher den Verbrauch zusammen und holt das Ergebnis zurueck. Im Container:

    python3 synthese_lauf.py <ordner> --laeufe 3 --parallel 2

Liest ``<ordner>/nachrichten.json`` (``[{"id", "messages"}]``, gebaut mit
``rekonstruktion.py``) und haengt je Aufruf eine Zeile an
``<ordner>/synthese.jsonl``: ``{"id", "lauf", "content", "fehler",
"http_status", "dauer_s", "zeit_utc", "modell", "usage"}``. Gleicher Aufruf wie
Prod (Streaming, json_mode).

Abbruch beim Limit (Vorfall vom 26.12.2026)
===========================================
Der Container nutzt denselben Mistral-Schluessel wie Prod. Bis dahin lief das
Skript nach der ersten Ablehnung weiter, 54 von 78 Aufrufen scheiterten
nacheinander, und Prod stand still. Jetzt startet nach dem ersten
``MISTRAL_CREDITS_EXHAUSTED`` kein Aufruf mehr. Was schon laeuft, darf fertig
werden, denn seine Eingabe ist bezahlt. Ein abgelehnter Schluessel (401)
bricht genauso ab: Auch da scheitert jeder weitere Aufruf.

``services/ollama.py`` meldet 402 (Ausgabenlimit) und 429 (Ratenlimit) mit
demselben Text. Den Unterschied liest dieses Skript aus der Zeile, die httpx je
Anfrage loggt, und schreibt ihn als ``http_status`` ins Ergebnis.

Fortsetzen: Der gleiche Aufruf noch einmal holt nach, was fehlt. Als fertig gilt
``(id, lauf)`` mit Inhalt; Zeilen mit Fehler bleiben stehen und zaehlen nicht.
Die Auswertung muss sie also ueberspringen.

Exit-Code: 0 alles da, 3 Abbruch wegen Limit oder Schluessel, 4 einzelne Aufrufe
fehlen aus anderem Grund.
"""

from __future__ import annotations

import argparse
import asyncio
import contextvars
import json
import logging
import os
import re
import sys
import time

ABBRUCH_BEI = ("MISTRAL_CREDITS_EXHAUSTED", "Invalid MISTRAL_API_KEY")
ENDE_OK, ENDE_LIMIT, ENDE_LUECKEN = 0, 3, 4

_STATUS = re.compile(r'api\.mistral\.ai\S* "HTTP/[\d.]+ (\d{3})')
_MITSCHRIFT: contextvars.ContextVar = contextvars.ContextVar("mitschrift", default=None)


class Mitschreiber(logging.Handler):
    """Sammelt je Aufruf die ``llm_usage``-Zeilen und den HTTP-Status.

    Der Kontext gehoert zur asyncio-Task, parallele Aufrufe mischen sich nicht.
    """

    def emit(self, record):
        ziel = _MITSCHRIFT.get()
        if ziel is None:
            return
        text = record.getMessage()
        if text.startswith("llm_usage"):
            ziel["usage"].append(text)
        else:
            treffer = _STATUS.search(text)
            if treffer:
                ziel["http_status"] = int(treffer.group(1))


_MITSCHREIBER = Mitschreiber()


def mitschreiben() -> None:
    for name in ("evidora", "httpx"):
        logger = logging.getLogger(name)
        logger.setLevel(logging.INFO)
        logger.addHandler(_MITSCHREIBER)


def fertige(pfad: str) -> set:
    """``{(id, lauf)}`` aller Zeilen mit Inhalt. Eine abgeschnittene Zeile zaehlt nicht."""
    if not os.path.exists(pfad):
        return set()
    aus = set()
    with open(pfad, encoding="utf-8") as f:
        for zeile in f:
            try:
                z = json.loads(zeile)
                if z.get("content"):
                    aus.add((str(z["id"]), z["lauf"]))
            except (ValueError, KeyError, AttributeError):
                continue
    return aus


def offene(nachrichten: list, laeufe: int, fertig: set) -> list:
    """``[(nachricht, lauf)]``, die noch fehlen, Lauf fuer Lauf."""
    ids = [str(n["id"]) for n in nachrichten]
    if len(set(ids)) != len(ids):
        raise ValueError("ids in nachrichten.json sind nicht eindeutig")
    return [(n, lauf) for lauf in range(1, laeufe + 1) for n in nachrichten
            if (str(n["id"]), lauf) not in fertig]


async def lauf(auftraege: list, rufe, schreibe, parallel: int = 2, modell: str = "") -> dict:
    """Arbeitet ``auftraege`` ab; ``rufe(messages)`` liefert den Text oder wirft.

    Rueckgabe: ``{"ok", "fehler", "abbruch", "nicht_gestartet"}``; ``abbruch`` ist
    ``None`` oder ``"<Grund> (HTTP <Status>)"``.
    """
    stand = {"ok": 0, "fehler": 0, "abbruch": None}
    warteschlange = iter(auftraege)

    async def arbeiter():
        while stand["abbruch"] is None:
            auftrag = next(warteschlange, None)
            if auftrag is None:
                return
            nachricht, nr = auftrag
            mitschrift = {"usage": [], "http_status": None}
            _MITSCHRIFT.set(mitschrift)
            t0, inhalt, fehler = time.time(), None, None
            try:
                inhalt = await rufe(nachricht["messages"])
            except Exception as ex:  # noqa: BLE001 — Fehler gehoeren in die Ausgabe
                fehler = repr(ex)[:200]
                if any(grund in fehler for grund in ABBRUCH_BEI):
                    stand["abbruch"] = f"{ex} (HTTP {mitschrift['http_status'] or 'unbekannt'})"
            if fehler is None and not inhalt:
                fehler = "leere Antwort"
            stand["fehler" if fehler else "ok"] += 1
            schreibe({"id": nachricht["id"], "lauf": nr, "content": inhalt, "fehler": fehler,
                      "http_status": mitschrift["http_status"], "dauer_s": round(time.time() - t0, 1),
                      "zeit_utc": time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime()),
                      "modell": modell, "usage": mitschrift["usage"]})

    await asyncio.gather(*(asyncio.create_task(arbeiter()) for _ in range(parallel)))
    stand["nicht_gestartet"] = len(auftraege) - stand["ok"] - stand["fehler"]
    return stand


def main(argv: list | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    ap.add_argument("ordner")
    ap.add_argument("--laeufe", type=int, default=1)
    ap.add_argument("--parallel", type=int, default=2)
    a = ap.parse_args(argv)

    ziel = os.path.join(a.ordner, "synthese.jsonl")
    with open(os.path.join(a.ordner, "nachrichten.json"), encoding="utf-8") as f:
        nachrichten = json.load(f)
    auftraege = offene(nachrichten, a.laeufe, fertige(ziel))
    print(f"{len(auftraege)} von {len(nachrichten) * a.laeufe} Aufrufen offen", flush=True)
    if not auftraege:
        return ENDE_OK

    sys.path.insert(0, "/app")
    import services.ollama as O  # erst hier: Container-Pfad
    mitschreiben()

    async def nichts(_):
        return None

    async def rufe(messages):
        return await O.chat_completion_streaming(
            messages=messages, on_chunk=nichts, timeout=300.0, json_mode=True, kind="synthesis")

    def schreibe(zeile):
        with open(ziel, "a", encoding="utf-8") as f:
            f.write(json.dumps(zeile, ensure_ascii=False) + "\n")

    stand = asyncio.run(lauf(auftraege, rufe, schreibe, a.parallel, O.MISTRAL_MODEL))
    print(f"{stand['ok']} fertig, {stand['fehler']} gescheitert, "
          f"{stand['nicht_gestartet']} nicht gestartet", flush=True)
    if stand["abbruch"]:
        print(f"ABBRUCH: {stand['abbruch']}", flush=True)
        return ENDE_LIMIT
    return ENDE_LUECKEN if stand["fehler"] else ENDE_OK


if __name__ == "__main__":
    sys.exit(main())
