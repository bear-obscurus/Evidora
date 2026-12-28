#!/usr/bin/env python3
"""Refresh the static Parlament Voting-Records snapshot.

Datenquelle: parlament.gv.at Open-Data Filter-API
(``Filter/api/filter/data/101``).  Pro Verhandlungsgegenstand liefert
die API zusätzlich zu Metadaten (Datum, DOKTYP, Betreff) auch das
Klub-Abstimmungsverhalten in den Feldern ``Dafür`` / ``Dagegen`` als
JSON-Array (z.B. ``["ÖVP","SPÖ","GRÜNE","NEOS"]``).

ACHTUNG, zwei Daten: Das Feld ``Datum`` der Filter-API ist der Tag, an dem
der Gegenstand im Nationalrat EINGELANGT ist, nicht der Tag der Abstimmung
(gemessen am 28.12.2026: 1.260 von 1.260 Einträgen).  Ein Beschlussdatum
liefert die Liste nicht.  Es steht auf der Seite des Gegenstands
(``/gegenstand/…?json=true``) unter „Plenarberatungen NR“ beim Schritt
„Gesetzesvorschlag in dritter Lesung angenommen/abgelehnt“; von dort holt
es dieses Skript, eine Abfrage je Eintrag.

Wir filtern auf:
- NRBR = NR (Nationalrat — Bundesrat ist nicht abgedeckt in v1)
- DOKTYP IN (RV, A, BUA, BRA) — die vier Typen, in denen Voting-Daten
  systematisch vorhanden sind:
    * RV   = Regierungsvorlage
    * A    = Antrag (Initiativantrag)
    * BUA  = Bericht und Antrag aus Ausschuss
    * BRA  = Bericht
- Periode: seit GP XXVI (2017) — die letzten drei vollen
  Gesetzgebungsperioden plus die laufende.  Aelter ist seltener
  Faktencheck-relevant und blaeht den Snapshot auf.

Ausgabe-Schema (kompakt, pro Eintrag ~250 Bytes):

    {
      "datum": "18.10.2023",          # Tag der 3. Lesung im Nationalrat,
                                       # null = auf der Seite nicht gefunden
      "eingelangt": "20.09.2023",     # Tag des Einlangens im Nationalrat
      "betreff": "...",                # Kurzbeschreibung
      "doktyp": "RV",                  # Typ des Verhandlungsgegenstandes
      "gp": "XXVII",                   # roemische Periode
      "abstimmung_3l": 1,              # 1 = angenommen, 0 = abgelehnt
      "dafuer": ["OEVP","SPOe",...],   # Klubs die zugestimmt haben
      "dagegen": ["FPOe"],             # Klubs die abgelehnt haben
      "url": "https://...",            # Permalink zum Beschluss-PDF
      "abstimmungstext": null          # Optionaler Klartext-Kommentar
    }

Usage (from backend/):
    python3 scripts/refresh_abstimmungen.py
"""

import asyncio
import html
import json
import os
import re
import sys
import time

import httpx

HERE = os.path.dirname(os.path.abspath(__file__))
BACKEND_ROOT = os.path.dirname(HERE)
DATA_PATH = os.path.join(BACKEND_ROOT, "data", "abstimmungen.json")

PARLAMENT_FILTER_URL = (
    "https://www.parlament.gv.at/Filter/api/filter/data/101"
    "?showAll=false&js=eval"
)

BROWSER_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/605.1.15 (KHTML, like Gecko) "
        "Version/17.0 Safari/605.1.15"
    ),
    "Accept": "application/json",
    "Content-Type": "application/json",
}

# Gesetzgebungsperioden, die wir abdecken.  XXVIII ist laufend.
PERIODS = ["XXVI", "XXVII", "XXVIII"]
DOKTYPS = ["RV", "A", "BUA", "BRA"]

# Gleichzeitige Abfragen der Gegenstandsseiten und Versuche je Seite.
SEITEN_PARALLEL = 5
SEITEN_VERSUCHE = 3

_DRITTE_LESUNG = re.compile(r"in dritter Lesung (?:angenommen|abgelehnt)")


def tag_der_dritten_lesung(content: dict) -> str | None:
    """Tag (``TT.MM.JJJJ``) der dritten Lesung im Nationalrat, sonst ``None``.

    ``content`` ist der gleichnamige Teil der JSON-Fassung einer
    Gegenstandsseite.  Gelesen wird nur „Plenarberatungen NR“: Einlangen,
    Ausschuss und Bundesrat haben eigene Abschnitte mit eigenen Tagen.
    """
    tag = None
    for phase in content.get("phase") or []:
        if phase.get("name") != "Plenarberatungen NR":
            continue
        for schritt in phase.get("stages") or []:
            text = html.unescape(re.sub(r"<[^>]+>", " ", schritt.get("text") or ""))
            if _DRITTE_LESUNG.search(re.sub(r"\s+", " ", text)):
                tag = schritt.get("date") or tag
    return tag


async def trage_abstimmungstage_ein(client: httpx.AsyncClient,
                                    entries: list[dict]) -> list[str]:
    """Setzt ``datum`` je Eintrag; gibt die nicht lesbaren Seiten zurück."""
    sperre = asyncio.Semaphore(SEITEN_PARALLEL)
    fehler: list[str] = []

    async def einer(entry: dict) -> None:
        async with sperre:
            for versuch in range(SEITEN_VERSUCHE):
                try:
                    r = await client.get(entry["url"], params={"json": "true"})
                    r.raise_for_status()
                    entry["datum"] = tag_der_dritten_lesung(r.json()["content"])
                    return
                except (httpx.HTTPError, ValueError, KeyError, TypeError):
                    await asyncio.sleep(2 * (versuch + 1))
            fehler.append(entry["url"])

    await asyncio.gather(*(einer(e) for e in entries))
    return fehler


async def fetch_period(client: httpx.AsyncClient, gp: str) -> list[dict]:
    """Fetch all NR-Beschluesse with voting info for one GP."""
    body = {
        "NRBR": ["NR"],
        "DOKTYP": DOKTYPS,
        "GP_CODE": [gp],
    }
    r = await client.post(PARLAMENT_FILTER_URL, json=body)
    if r.status_code != 200:
        print(f"  GP {gp}: HTTP {r.status_code}", file=sys.stderr)
        return []
    payload = r.json()
    rows = payload.get("rows") or []
    header = [h.get("label") for h in (payload.get("header") or [])]

    # Header-Indizes auflösen
    def idx(name: str) -> int:
        try:
            return header.index(name)
        except ValueError:
            return -1

    i_datum = idx("Datum")
    i_betreff = idx("Betreff")
    i_doktyp = idx("DOKTYP")
    i_gp = idx("GP_CODE")
    i_abst = idx("Abstimmung 3. Lesung")
    i_dafuer = idx("Dafür")
    i_dagegen = idx("Dagegen")
    i_text = idx("Abstimmungstext")
    i_url = idx("HIS_URL")

    out: list[dict] = []
    for row in rows:
        # Nur Eintraege mit Voting-Info uebernehmen
        if not (row[i_abst] or row[i_dafuer] or row[i_dagegen]):
            continue

        def parse_clubs(cell):
            """Cell ist None, ein JSON-String oder bereits eine Liste."""
            if cell is None or cell == "":
                return []
            if isinstance(cell, list):
                return [str(c) for c in cell if c]
            if isinstance(cell, str):
                try:
                    parsed = json.loads(cell)
                    if isinstance(parsed, list):
                        return [str(c) for c in parsed if c]
                except json.JSONDecodeError:
                    pass
            return []

        dafuer = parse_clubs(row[i_dafuer])
        dagegen = parse_clubs(row[i_dagegen])
        if not dafuer and not dagegen:
            continue  # leere Voting-Cells -> uninteressant

        url_path = row[i_url] if i_url >= 0 else ""
        url = (
            f"https://www.parlament.gv.at{url_path}"
            if url_path and url_path.startswith("/")
            else url_path
        )

        out.append({
            "datum": None,  # setzt trage_abstimmungstage_ein()
            "eingelangt": row[i_datum],
            "betreff": row[i_betreff] or "",
            "doktyp": row[i_doktyp] or "",
            "gp": row[i_gp] or gp,
            "abstimmung_3l": row[i_abst],
            "dafuer": dafuer,
            "dagegen": dagegen,
            "abstimmungstext": (row[i_text] if i_text >= 0 else None) or None,
            "url": url,
        })
    return out


async def main() -> int:
    print(f"Refreshing Parlament Abstimmungen -> {DATA_PATH}")
    all_entries: list[dict] = []
    async with httpx.AsyncClient(timeout=60.0,
                                  headers=BROWSER_HEADERS) as client:
        for gp in PERIODS:
            entries = await fetch_period(client, gp)
            print(f"  GP {gp}: {len(entries)} voting records")
            all_entries.extend(entries)

        if not all_entries:
            print("ERROR: no entries fetched", file=sys.stderr)
            return 1

        print(f"  Tag der dritten Lesung: {len(all_entries)} Seiten ...")
        fehler = await trage_abstimmungstage_ein(client, all_entries)

    # Lieber der alte Snapshot als einer mit Lücken, die nur am Netz lagen.
    if fehler:
        print(f"ERROR: {len(fehler)} Seiten nicht lesbar, nichts geschrieben: "
              f"{fehler[:5]}", file=sys.stderr)
        return 1
    ohne = [e["url"] for e in all_entries if not e["datum"]]
    if ohne:
        print(f"  ohne dritte Lesung auf der Seite: {len(ohne)} {ohne[:5]}")

    # Sortieren: neueste zuerst
    def parse_date_key(d: str) -> tuple:
        # Datum kommt als "DD.MM.YYYY"
        try:
            day, month, year = d.split(".")
            return (int(year), int(month), int(day))
        except (ValueError, AttributeError):
            return (0, 0, 0)

    all_entries.sort(key=lambda e: parse_date_key(e.get("datum") or ""),
                     reverse=True)

    # Von Hand gepflegte Kopffelder (Kadenz für die Frische-Prüfung) behalten.
    try:
        with open(DATA_PATH, encoding="utf-8") as f:
            alt = json.load(f)
    except (OSError, json.JSONDecodeError):
        alt = {}
    payload = {
        **{k: alt[k] for k in ("refresh_kadenz", "kadenz_begruendung")
           if k in alt},
        "entries": all_entries,
        "fetched_at_iso": time.strftime("%Y-%m-%dT%H:%M:%S"),
        "source_url": (
            "https://www.parlament.gv.at/recherchieren/open-data/"
            "daten-und-lizenz/beschluesse"
        ),
        "license": "CC BY 4.0 — Parlament Oesterreich",
        "note": (
            "Generated by scripts/refresh_abstimmungen.py.  Filter: NR-"
            "Beschluesse seit GP XXVI mit DOKTYP in (RV, A, BUA, BRA) "
            "und nicht-leeren Voting-Daten (Dafuer/Dagegen).  datum = Tag der "
            "dritten Lesung im Nationalrat (Seite des Gegenstands), "
            "eingelangt = Feld 'Datum' der Filter-API."
        ),
    }
    os.makedirs(os.path.dirname(DATA_PATH), exist_ok=True)
    with open(DATA_PATH, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
    print(f"\nWrote {len(all_entries)} entries to {DATA_PATH}")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
