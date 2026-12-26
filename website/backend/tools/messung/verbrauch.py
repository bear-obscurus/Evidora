#!/usr/bin/env python3
"""Wie viele Mistral-Tokens der Monat schon gekostet hat, und was ein neuer Lauf dazulegt.

Prod und Messlaeufe teilen sich einen Schluessel und ein Monatslimit. Am
26.12.2026 haben Messlaeufe es erschoepft, und evidora.eu konnte bis zur
Anhebung nichts mehr pruefen. Niemand hatte den Verbrauch vorher
zusammengerechnet.

Aufruf (lokal, auf dem Mac), VOR jedem Lauf mit Modellaufrufen:

    export EVIDORA_SSH=<user>@<host>
    python3 tools/messung/verbrauch.py                                      # nur der Stand
    python3 tools/messung/verbrauch.py --nachrichten nachrichten.json --laeufe 3
    python3 tools/messung/verbrauch.py --aufrufe 878 --je-aufruf 1900       # etwa Analyse-Laeufe

Woher die Zahlen kommen
=======================
- Prod: ``llm_usage``-Zeilen in ``backend.log*``, per ssh. Nur diese Zeilen
  verlassen den Server; sie enthalten Zaehler, keinen Claim.
- Messlaeufe: alle ``*.jsonl`` unter ``~/Documents/Evidora Dokumente/``. Erkannt
  wird am FELD, nicht am Dateinamen: ``usage`` (Synthese-Laeufe) oder ``aufrufe``
  (Analyse-Laeufe vom November und Dezember 2026). Wer nur ``synthese*.jsonl``
  liest, uebersieht im Dezember 2026 mehr als die Haelfte.

Was fehlt, wird genannt, nicht uebergangen
==========================================
- Zeilen eines Modellaufrufs ohne Tokenangabe, getrennt nach Grund. Eine
  Ablehnung (``MISTRAL_CREDITS_EXHAUSTED``) hat nichts verbraucht; bei allen
  anderen ist der Verbrauch unbekannt und die Summe eine Untergrenze. Dazu
  zaehlt auch die Ausgabe von ``analyse_lauf.py`` bis zum 26.12.2026; seither
  schreibt es ``usage`` mit.
- Zeilen ohne ``zeit_utc``: Der Monat kommt dann aus dem Dateidatum.
- Unlesbare Zeilen, doppelte Zeilen (Kopien), Tage ohne Prod-Log.

Nicht zu sehen sind Laeufe, deren Ausgabe nicht im Ordner liegt, und Aufrufe, die
mitten im Stream abbrachen. Tokens sind kein Geld: Eine Ausgabe kostet mehr als
eine Eingabe, eine gecachte Eingabe weniger. Den Betrag zeigt nur das
Mistral-Konto.

Exit-Code: 0 vollstaendig, 2 Aufruffehler, 3 Prod-Logs nicht lesbar.
"""

from __future__ import annotations

import argparse
import calendar
import datetime as dt
import json
import os
import re
import subprocess
import sys
from collections import Counter

import synthese_lauf

ORDNER = os.path.expanduser("~/Documents/Evidora Dokumente")

#: Zeichen je Eingabe-Token. Gemessen an 883 Synthesen vom 22. und 26.12.2026:
#: 3,08 bis 3,27, Median 3,17. Der Wert liegt am unteren Rand, der Plan eher zu hoch.
ZEICHEN_JE_TOKEN = 3.1
#: Ausgabe je Aufruf fuer den Plan. Mittel im Dezember 2026: Synthese 471, Analyse 229.
AUSGABE_JE_AUFRUF = 500

FERN = ("cd /opt/Evidora/website/logs && ls -1 backend.log* && echo === && "
        "{{ grep -ah '^{monat}-.* llm_usage ' backend.log* || true; }}")

ABGELEHNT = "abgelehnt (Limit), nichts verbraucht"
MIT_FEHLER = "mit anderem Fehler, Verbrauch unbekannt"
OHNE_ANGABE = "ohne Tokenangabe, Verbrauch unbekannt"


def tokens(angabe) -> tuple | None:
    """``(art, eingabe, cache, ausgabe)`` aus einer ``llm_usage``-Zeile oder einem
    Eintrag aus ``aufrufe``; ``None``, wenn keine Tokenzahl darin steht."""
    if isinstance(angabe, str):
        felder = dict(re.findall(r"(\w+)=(\S+)", angabe))
    elif isinstance(angabe, dict):
        felder = angabe
    else:
        return None
    try:
        return (str(felder.get("kind") or "unbekannt"), int(felder["prompt_tokens"]),
                int(felder.get("cached_tokens") or 0), int(felder.get("completion_tokens") or 0))
    except (KeyError, TypeError, ValueError):
        return None


class Summe:
    """Tokens je Art des Aufrufs (analysis, synthesis …)."""

    def __init__(self):
        self.arten: dict[str, Counter] = {}

    def dazu(self, t: tuple) -> None:
        art, eingabe, cache, ausgabe = t
        self.arten.setdefault(art, Counter()).update(
            aufrufe=1, eingabe=eingabe, cache=cache, ausgabe=ausgabe)

    def gesamt(self) -> Counter:
        aus = Counter(aufrufe=0, eingabe=0, cache=0, ausgabe=0)
        for c in self.arten.values():
            aus.update(c)
        return aus


# --- Prod --------------------------------------------------------------------

def prod_lesen(ssh: str, monat: str, heute: dt.date, lauf=subprocess.run) -> dict:
    """Verbrauch von Prod im Monat. Wirft ``RuntimeError``, wenn die Logs nicht lesbar sind."""
    try:
        r = lauf(["ssh", "-o", "ConnectTimeout=20", ssh, FERN.format(monat=monat)],
                 capture_output=True, text=True, timeout=120)
    except (subprocess.TimeoutExpired, OSError) as ex:
        raise RuntimeError(type(ex).__name__) from ex
    kopf, trenner, rest = r.stdout.partition("===\n")
    if r.returncode or not trenner:
        raise RuntimeError(f"ssh endete mit {r.returncode}: {(r.stderr or '').strip()[:200]}")

    summe, ohne, tage = Summe(), 0, set(re.findall(r"^backend\.log\.(\d{4}-\d\d-\d\d)$", kopf, re.M))
    for zeile in rest.splitlines():
        if " llm_usage " not in zeile or not zeile.startswith(monat):
            continue
        tage.add(zeile[:10])
        t = tokens(zeile)
        if t:
            summe.dazu(t)
        else:
            ohne += 1
    return {"summe": summe, "ohne": ohne, "tage_ohne_log": _luecken(monat, heute, tage)}


def _luecken(monat: str, heute: dt.date, tage: set) -> list[str]:
    """Abgeschlossene Tage des Monats, zu denen es kein Log gibt (Aufbewahrung: 30 Tage)."""
    jahr, m = map(int, monat.split("-"))
    alle = (dt.date(jahr, m, t) for t in range(1, calendar.monthrange(jahr, m)[1] + 1))
    return [str(t) for t in alle if t < heute and str(t) not in tage]


# --- Messlaeufe --------------------------------------------------------------

def angaben(zeile) -> list | None:
    """Die Tokenangaben einer Ergebniszeile; ``None``, wenn sie kein Modellaufruf ist.

    Pruefungen gegen Prod (``prod_pruefen.py``) sind keine: Sie stehen im Prod-Log.
    """
    if not isinstance(zeile, dict):
        return None
    for feld in ("usage", "aufrufe"):
        if feld in zeile:
            wert = zeile[feld]
            return wert if isinstance(wert, list) else [wert]
    if "analysis" in zeile and "dauer_s" in zeile:     # analyse_lauf.py bis 26.12.2026: ohne Zaehler
        return []
    return None


def messlaeufe_lesen(ordner: str, monat: str) -> dict:
    summe, ohne, dateien = Summe(), Counter(), set()
    nach_dateidatum = doppelt = unlesbar = 0
    gesehen = set()
    for wurzel, _, namen in os.walk(ordner):
        for name in sorted(namen):
            if not name.endswith(".jsonl"):
                continue
            pfad = os.path.join(wurzel, name)
            dateimonat = dt.datetime.fromtimestamp(
                os.path.getmtime(pfad), dt.timezone.utc).strftime("%Y-%m")
            with open(pfad, encoding="utf-8", errors="replace") as f:
                for roh in f:
                    if not roh.strip():
                        continue
                    try:
                        zeile = json.loads(roh)
                    except ValueError:
                        unlesbar += dateimonat == monat
                        continue
                    liste = angaben(zeile)
                    if liste is None:
                        continue
                    zeit = zeile.get("zeit_utc")
                    if (str(zeit)[:7] if zeit else dateimonat) != monat:
                        continue
                    if zeit:                            # ohne Uhrzeit ist gleich nicht dasselbe
                        if roh in gesehen:
                            doppelt += 1
                            continue
                        gesehen.add(roh)
                    else:
                        nach_dateidatum += 1
                    dateien.add(os.path.relpath(pfad, ordner))
                    werte = [tokens(a) for a in liste]
                    for t in filter(None, werte):
                        summe.dazu(t)
                    if not werte or None in werte:
                        ohne[_grund(zeile.get("fehler"))] += 1
    return {"summe": summe, "ohne": ohne, "dateien": len(dateien), "nach_dateidatum": nach_dateidatum,
            "doppelt": doppelt, "unlesbar": unlesbar}


def _grund(fehler) -> str:
    if not fehler:
        return OHNE_ANGABE
    return ABGELEHNT if "MISTRAL_CREDITS_EXHAUSTED" in str(fehler) else MIT_FEHLER


# --- Plan --------------------------------------------------------------------

def plan_aus_nachrichten(pfad: str, laeufe: int) -> Counter:
    """Was ``synthese_lauf.py`` noch aufrufen wuerde; fertige Zeilen daneben zaehlen nicht."""
    with open(pfad, encoding="utf-8") as f:
        nachrichten = json.load(f)
    fertig = synthese_lauf.fertige(os.path.join(os.path.dirname(os.path.abspath(pfad)), "synthese.jsonl"))
    offen = synthese_lauf.offene(nachrichten, laeufe, fertig)
    zeichen = sum(len(m["content"]) for n, _ in offen for m in n["messages"])
    return Counter(aufrufe=len(offen), eingabe=round(zeichen / ZEICHEN_JE_TOKEN),
                   ausgabe=len(offen) * AUSGABE_JE_AUFRUF)


# --- Ausgabe -----------------------------------------------------------------

def _zahl(n: int) -> str:
    return f"{n:,}".replace(",", ".")


def _reihe(name: str, c: Counter, cache: str | None = None) -> str:
    return (f"{name:<24}{_zahl(c['aufrufe']):>9}{_zahl(c['eingabe']):>14}"
            f"{cache or _zahl(c['cache']):>14}{_zahl(c['ausgabe']):>12}")


def _block(name: str, summe: Summe) -> list[str]:
    return [_reihe(name, summe.gesamt())] + [
        _reihe(f"  {art}", c) for art, c in sorted(summe.arten.items())]


def bericht(monat: str, prod: dict | None, mess: dict, plan: Counter | None) -> str:
    aus = [f"Mistral-Tokens im Monat {monat} (UTC)", "",
           f"{'':<24}{'Aufrufe':>9}{'Eingabe':>14}{'davon Cache':>14}{'Ausgabe':>12}"]
    summe = Counter()
    if prod:
        aus += _block("Prod", prod["summe"])
        summe.update(prod["summe"].gesamt())
    else:
        aus.append("Prod                    NICHT LESBAR, fehlt in der Summe")
    aus += _block("Messläufe", mess["summe"])
    summe.update(mess["summe"].gesamt())
    aus.append(_reihe("Summe", summe))
    if plan is not None:
        aus += ["", _reihe("Geplant (geschätzt)", plan, "?"),
                _reihe("Summe mit Plan", summe + plan, "?")]

    bisher = mess["summe"].gesamt()
    aus += ["", f"Messläufe aus {mess['dateien']} Dateien."]
    if plan is not None and bisher["eingabe"]:
        aus.append(f"Cache-Anteil des Plans offen; bei den Messläufen des Monats waren es "
                   f"{100 * bisher['cache'] / bisher['eingabe']:.0f} %.")
    if prod and prod["ohne"]:
        aus.append(f"Prod: {_zahl(prod['ohne'])} Aufrufe {OHNE_ANGABE}")
    if prod and prod["tage_ohne_log"]:
        t = prod["tage_ohne_log"]
        aus.append(f"Prod: kein Log für {len(t)} Tage, die Summe ist eine Untergrenze: "
                   + (", ".join(t) if len(t) <= 5 else f"zwischen {t[0]} und {t[-1]}"))
    for grund, n in sorted(mess["ohne"].items()):
        aus.append(f"Messläufe: {_zahl(n)} Zeilen {grund}")
    for feld, text in (("nach_dateidatum", "Zeilen ohne Uhrzeit, nach Dateidatum zugeordnet"),
                       ("doppelt", "Zeilen doppelt (Kopien), einmal gezählt"),
                       ("unlesbar", "Zeilen unlesbar, nicht gezählt")):
        if mess[feld]:
            aus.append(f"Messläufe: {_zahl(mess[feld])} {text}")
    if not mess["summe"].arten:
        aus.append("Messläufe: kein einziger Aufruf mit Tokenangabe gefunden. Stimmt der Ordner?")
    return "\n".join(aus)


def main(argv: list | None = None, lauf=subprocess.run, jetzt: dt.datetime | None = None) -> int:
    jetzt = jetzt or dt.datetime.now(dt.timezone.utc)
    ap = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    ap.add_argument("--monat", default=jetzt.strftime("%Y-%m"), help="JJJJ-MM, Standard: laufender Monat (UTC)")
    ap.add_argument("--ordner", default=ORDNER)
    ap.add_argument("--ssh", default=os.environ.get("EVIDORA_SSH"),
                    help="user@host (Standard: $EVIDORA_SSH, siehe CLAUDE.local.md)")
    ap.add_argument("--nachrichten", help="nachrichten.json des geplanten Synthese-Laufs")
    ap.add_argument("--laeufe", type=int, default=1)
    ap.add_argument("--aufrufe", type=int, help="geplante Aufrufe, wenn es keine nachrichten.json gibt")
    ap.add_argument("--je-aufruf", type=int, help="Eingabe-Tokens je geplantem Aufruf")
    a = ap.parse_args(argv)
    if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", a.monat):
        ap.error("--monat erwartet JJJJ-MM")
    if (a.aufrufe is None) != (a.je_aufruf is None) or (a.aufrufe is not None and a.nachrichten):
        ap.error("entweder --nachrichten oder --aufrufe zusammen mit --je-aufruf")
    if not a.ssh:
        ap.error("kein Ziel: --ssh oder EVIDORA_SSH setzen (siehe CLAUDE.local.md)")
    if not os.path.isdir(a.ordner):
        ap.error(f"Ordner fehlt: {a.ordner}")

    plan = None
    if a.nachrichten:
        plan = plan_aus_nachrichten(a.nachrichten, a.laeufe)
    elif a.aufrufe is not None:
        plan = Counter(aufrufe=a.aufrufe, eingabe=a.aufrufe * a.je_aufruf,
                       ausgabe=a.aufrufe * AUSGABE_JE_AUFRUF)
    try:
        prod = prod_lesen(a.ssh, a.monat, jetzt.date(), lauf=lauf)
    except RuntimeError as ex:
        print(f"Prod-Logs nicht lesbar: {ex}", file=sys.stderr)
        prod = None
    print(bericht(a.monat, prod, messlaeufe_lesen(a.ordner, a.monat), plan))
    return 0 if prod else 3


if __name__ == "__main__":
    sys.exit(main())
