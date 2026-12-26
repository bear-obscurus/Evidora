#!/usr/bin/env python3
"""NUR die Analyse-Stufe (LLM) fuer eine Liste von Eingaben — im Wartungs-Container.

Laeuft im Einmal-Container ``wartung`` (224 MB), NIE im Prod-Container und
ohne NER. Der Aufruf mit flock steht in CLAUDE.local.md:

    scp tools/messung/analyse_lauf.py tools/messung/synthese_lauf.py eingaben.json <ssh>:/tmp/
    ssh <ssh> 'cd /opt/Evidora/website && flock -w 600 -E 75 /home/burrito/evidora-logs/.wartung.lock \\
      docker compose --profile wartung run --rm -T -v /tmp/analyse_lauf.py:/tmp/analyse_lauf.py:ro \\
      -v /tmp/synthese_lauf.py:/tmp/synthese_lauf.py:ro \\
      -v /tmp/eingaben.json:/tmp/eingaben.json:ro wartung python3 /tmp/analyse_lauf.py' > analyse.jsonl

``eingaben.json`` wie bei prod_pruefen.py (``id``/``nr`` und ``claim``/``text``).
Eine JSON-Zeile je Eingabe auf stdout: ``{"id", "analysis", "fehler", "dauer_s",
"vor_filter", "http_status", "zeit_utc", "usage"}``. ``usage`` sind die
Tokenzaehler, die ``verbrauch.py`` liest. ``vor_filter`` sind die drei
Suchfelder, wie sie VOR dem Jahres-Nachfilter waren (``None``, wenn der Filter
nicht lief, etwa bei der Notfall-Antwort oder auf einem Stand ohne Filter). Prod
aendert das nicht:
Nur hier, im Wartungs-Container, liegt eine Huelle um den Filter.
Parallel ``ANALYSE_PARALLEL`` (Standard 4), bei Fehler ein zweiter Versuch
nach 10 s. Der Wartungs-Container schreibt nicht ins Datei-Log; die Aufrufe
verfaelschen den Cache-Anteil also nicht.

Abbruch beim Limit: Der Container nutzt denselben Mistral-Schluessel wie Prod.
Nach dem ersten ``MISTRAL_CREDITS_EXHAUSTED`` (402 oder 429, siehe
``http_status``) oder einem abgelehnten Schluessel (401) startet keine Eingabe
mehr und kein zweiter Versuch; was schon laeuft, wird fertig. Exit-Code 3. Nicht
gestartete Eingaben haben keine Zeile. Ein neuer Lauf mit derselben Liste
bezahlt alles noch einmal: vorher auf die fehlenden ``id`` kuerzen.
"""

from __future__ import annotations

import asyncio
import contextvars
import copy
import json
import logging
import os
import sys
import time

from synthese_lauf import _MITSCHRIFT, ABBRUCH_BEI, ENDE_LIMIT, ENDE_OK, mitschreiben

PARALLEL = int(os.environ.get("ANALYSE_PARALLEL", "4"))
FILTER_FELDER = ("factcheck_queries", "pubmed_queries", "entities")
_VOR_FILTER: contextvars.ContextVar = contextvars.ContextVar("vor_filter", default=None)


def filter_mitschneiden(modul, name: str = "jahre_nachfiltern") -> bool:
    """Legt eine Huelle um ``modul.<name>``, die die drei Felder vor dem Filter
    festhaelt. Jede Eingabe laeuft in einer eigenen asyncio-Task und damit in
    einem eigenen Kontext; parallele Analysen mischen sich nicht."""
    original = getattr(modul, name, None)
    if original is None:
        return False

    def huelle(claim_text, analysis, *args, **kwargs):
        ziel = _VOR_FILTER.get()
        if ziel is not None and isinstance(analysis, dict):
            ziel.clear()
            ziel.update({f: copy.deepcopy(analysis.get(f)) for f in FILTER_FELDER})
        return original(claim_text, analysis, *args, **kwargs)

    setattr(modul, name, huelle)
    return True


def normalisiere(eingaben: list) -> list[dict]:
    aus = []
    for i, e in enumerate(eingaben):
        claim = e if isinstance(e, str) else (e.get("claim") or e.get("text"))
        kennung = str(i + 1) if isinstance(e, str) else str(e.get("id", e.get("nr", i + 1)))
        if not claim:
            raise ValueError(f"Eintrag {i} ohne claim/text")
        aus.append({"id": kennung, "claim": claim})
    return aus


def _abbruchgrund(analysis, fehler, http_status) -> str | None:
    """Warum jeder weitere Aufruf auch scheitern wuerde, sonst ``None``.

    Ist die erste Antwort kein JSON, fragt ``analyze_claim`` ein zweites Mal. Eine
    Ablehnung dort faengt es ab und liefert die Notfall-Antwort. Die saehe hier wie
    ein Ergebnis aus; verraten wird sie nur durch den HTTP-Status.
    """
    for grund in ABBRUCH_BEI:
        if grund in (fehler or ""):
            return grund
    if isinstance(analysis, dict) and analysis.get("_fallback") and http_status in (401, 402, 429):
        return ABBRUCH_BEI[1 if http_status == 401 else 0]
    return None


async def _eine(sem, e, analyze_claim, ausgabe, stand):
    async with sem:
        if stand["abbruch"]:
            stand["nicht_gestartet"] += 1
            return
        t0, a, err = time.time(), None, None
        vor: dict = {}
        _VOR_FILTER.set(vor)
        mitschrift = {"usage": [], "http_status": None}
        _MITSCHRIFT.set(mitschrift)
        for versuch in (1, 2):
            if versuch == 2:
                await asyncio.sleep(10)
                if stand["abbruch"]:
                    break
            vor.clear()
            try:
                a, err = await analyze_claim(e["claim"]), None
            except Exception as ex:  # noqa: BLE001 — Fehler gehoeren in die Ausgabe
                err = repr(ex)[:300]
            grund = _abbruchgrund(a, err, mitschrift["http_status"])
            if grund:
                stand["abbruch"] = f"{grund} (HTTP {mitschrift['http_status'] or 'unbekannt'})"
                a, err = None, err or f"{grund} beim zweiten Modellaufruf der Analyse"
            if grund or err is None:
                break
        ausgabe(json.dumps({"id": e["id"], "analysis": a, "fehler": err,
                            "dauer_s": round(time.time() - t0, 1),
                            "vor_filter": dict(vor) or None,
                            "http_status": mitschrift["http_status"],
                            "zeit_utc": time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime()),
                            "usage": mitschrift["usage"]}, ensure_ascii=False))


async def lauf(eingaben, analyze_claim, ausgabe=lambda z: print(z, flush=True)) -> dict:
    """Rueckgabe: ``{"abbruch", "nicht_gestartet"}``; ``abbruch`` ist ``None`` oder
    ``"<Grund> (HTTP <Status>)"``."""
    sem, stand = asyncio.Semaphore(PARALLEL), {"abbruch": None, "nicht_gestartet": 0}
    await asyncio.gather(*(_eine(sem, e, analyze_claim, ausgabe, stand) for e in eingaben))
    return stand


def main() -> int:
    pfad = sys.argv[1] if len(sys.argv) > 1 else "/tmp/eingaben.json"
    sys.path.insert(0, "/app")
    import services.claim_analyzer as ca  # erst hier: Container-Pfad
    if not filter_mitschneiden(ca):
        print("Hinweis: dieser Stand hat keinen Jahres-Nachfilter, vor_filter bleibt leer",
              file=sys.stderr)
    analyze_claim = ca.analyze_claim
    mitschreiben()
    # Mit eigenem Handler gibt Python Warnungen nicht mehr von selbst auf stderr aus.
    logging.getLogger("evidora").addHandler(logging.lastResort)
    with open(pfad, encoding="utf-8") as f:
        eingaben = normalisiere(json.load(f))
    stand = asyncio.run(lauf(eingaben, analyze_claim))
    if stand["abbruch"]:
        print(f"ABBRUCH: {stand['abbruch']}. {stand['nicht_gestartet']} von {len(eingaben)} Eingaben nicht "
              "gestartet. Bei HTTP 402 steht wahrscheinlich auch Prod: pruefen und melden.", file=sys.stderr)
        return ENDE_LIMIT
    return ENDE_OK


if __name__ == "__main__":
    sys.exit(main())
