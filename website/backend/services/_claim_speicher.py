"""Wie lange ein Claim im Arbeitsspeicher bleiben darf — und wer ihn räumt.

Die Datenschutzerklärung sagt: „… bleiben Behauptung, daraus gebildete
Suchbegriffe und Ergebnis nach der Prüfung bis zu 30 Minuten im
Arbeitsspeicher". Gemessen am 26.12.2026 stimmte das nicht. Ein Kunstwort,
durch alle Trigger und Konnektoren geschickt, lag danach in 53 Speichern, und
30 Minuten später in denselben 53. Einen Ablauf hatten manche davon, geprüft wurde er aber nur beim
LESEN: Fragte niemand dasselbe noch einmal, blieb der Eintrag bis zum
Neustart.

DREI REGELN
-----------
1. **Trigger merken sich nichts.** Jedes ``claim_mentions_*_cached`` läuft
   genau einmal je Prüfung. Die 36 Speicher davor sparten zusammen 1,6 ms,
   und das nur bei wortgleicher Wiederholung. (Der Name mit ``_cached`` ist
   geblieben; ``main.py`` importiert ihn über hundertmal.)
2. **Was Text aus dem Claim hält, meldet sich hier an** und wird alle
   ``LEER_INTERVALL_S`` ganz geleert::

       _search_cache: dict[str, tuple[float, dict]] = claim_speicher({})

       @claim_speicher
       @lru_cache(maxsize=4096)
       def wortgrenzen_fassung(claim_n: str) -> str: ...

   Ein eigener, längerer Ablauf im Dienst (24 h) greift dann nie. Er stört
   nicht, sagt aber nichts mehr über die Verweildauer.
3. **Was die vollen 30 Minuten braucht, räumt sich selbst**
   (``@raeumt_abgelaufene``): ``verdict_cache``, ``cache`` und die Wortliste
   der Log-Schwärzung. ``ABLAUF_S`` liegt um Räumabstand und Puffer unter der
   zugesagten Höchstdauer, wie beim Rate-Limit.

NICHT hierher gehören Speicher, deren Schlüssel nur feste Codes enthalten
(Land, Indikator, Jahr, Art aus einer Liste im Code): Aus „UNRATE" lässt sich
kein Claim ablesen.

Wer einen neuen Speicher anlegt und die Anmeldung vergisst, fällt in
``tests/test_claim_speicher.py`` auf: Der eine Test schickt ein Kunstwort durch
alle Dienste, lässt 30 Minuten vergehen und sucht es überall; der andere
verlangt für jeden Speicher im Quelltext die Anmeldung oder einen Eintrag in
der Liste der geprüften.
"""

from __future__ import annotations

import asyncio
import logging
import re
import time
import urllib.parse
from collections.abc import Callable
from typing import TypeVar

logger = logging.getLogger("evidora")

#: Die Zahl in der Datenschutzerklärung (tests/test_datenschutz_exakt.py).
HOECHSTDAUER_S = 1800

#: Abstand der Hintergrund-Räumung.
RAEUM_INTERVALL_S = 20

#: Ablauf für Speicher mit Zeitstempel: Höchstdauer minus Räumabstand minus
#: 10 s Puffer für eine kurz belegte Event-Loop.
ABLAUF_S = HOECHSTDAUER_S - RAEUM_INTERVALL_S - 10

#: So oft werden die angemeldeten Speicher ganz geleert. Der nächste Claim
#: füllt sie neu, das kostet einmalig rund 7 ms (15 -> 23 ms, Mac M4).
LEER_INTERVALL_S = 600

T = TypeVar("T")

_leeren: list[Callable[[], object]] = [
    # Python merkt sich bis zu 512 übersetzte Muster samt Quelltext. Einige
    # Dienste bauen Muster aus den Suchbegriffen (z. B. _factcheck_rss).
    re.purge,
    # ``urlsplit`` merkt sich die letzten 128 Adressen. httpx schickt jede
    # Anfrage ueber http.cookiejar dort durch (Python 3.12, nicht mehr 3.14) —
    # samt der Suchbegriffe darin.
    urllib.parse.clear_cache,
]
_raeumen: list[Callable[[], object]] = []


def claim_speicher(speicher: T) -> T:
    """Meldet einen Speicher mit Claim-Text zum regelmäßigen Leeren an.

    Nimmt ein Dict oder eine Funktion mit ``lru_cache`` und gibt genau dieses
    Objekt zurück. Ein angemeldetes Dict darf der Dienst nicht durch ein neues
    ersetzen, sonst leert die Schleife das alte.
    """
    _leeren.append(getattr(speicher, "cache_clear", None) or speicher.clear)
    return speicher


def raeumt_abgelaufene(f: T) -> T:
    """Meldet eine Funktion an, die ihre abgelaufenen Einträge selbst entfernt."""
    _raeumen.append(f)
    return f


def _rufe_alle(funktionen: list[Callable[[], object]]) -> None:
    """Ein Fehler in einem Speicher darf die übrigen nicht verschonen."""
    for f in funktionen:
        try:
            f()
        except Exception as e:
            name = getattr(f, "__qualname__", repr(type(f)))
            logger.warning(f"Claim-Speicher: {name} nicht geräumt: {type(e).__name__}")


def leere() -> None:
    """Leert alle angemeldeten Speicher."""
    _rufe_alle(_leeren)


def raeume_abgelaufene() -> None:
    """Entfernt abgelaufene Einträge — auch wenn niemand prüft."""
    _rufe_alle(_raeumen)


async def raeume_regelmaessig() -> None:
    """Hintergrund-Schleife für die Laufzeit des Dienstes (``main.py``).

    Die Speicher werden in der Event-Loop geleert, weil auch die Dienste sie
    nur dort benutzen. Der Wort-Cache des Tokenizers steht unter der
    Encode-Sperre, die ein Hintergrund-Thread sekundenlang halten kann;
    darauf wartet ein Thread, nicht die Event-Loop.
    """
    from services._st_model import leere_wort_cache

    zuletzt_geleert = time.monotonic()
    while True:
        await asyncio.sleep(RAEUM_INTERVALL_S)
        raeume_abgelaufene()
        if time.monotonic() - zuletzt_geleert >= LEER_INTERVALL_S:
            zuletzt_geleert = time.monotonic()
            leere()
            try:
                await asyncio.to_thread(leere_wort_cache)
            except Exception as e:
                logger.warning(f"Wort-Cache des Tokenizers nicht geleert: {type(e).__name__}")
