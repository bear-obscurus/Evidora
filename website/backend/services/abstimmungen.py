"""Parlament Voting Records — Abstimmungsverhalten der Klubs im Nationalrat.

Datenquelle: parlament.gv.at Open-Data Filter-API.  Pro Beschluss /
Verhandlungsgegenstand werden die Klubs in den Feldern ``Dafür`` /
``Dagegen`` als JSON-Listen ausgewiesen.

v1-Umfang:
- NR-Beschlüsse seit GP XXVI (2017–heute)
- DOKTYPs: RV (Regierungsvorlage), A (Antrag), BUA (Bericht und Antrag),
  BRA (Bericht)
- ~1260 Einträge mit Voting-Info, ~600 KB als JSON-Snapshot

Zwei Daten je Eintrag: ``datum`` ist der Tag der dritten Lesung im
Nationalrat, ``eingelangt`` der Tag, an dem der Gegenstand dort einlangte
(im Median 27 Tage früher, bis zu 566). Bis Dezember 2026 stand der zweite
in ``datum`` und ging als Abstimmungstag in den Prompt.

WICHTIG — Static-First-Architektur (analog zu volksbegehren/wahlen)
parlament.gv.at antwortet von Hetzner aus zwar (kein Myra-Block), aber
der Snapshot-Ansatz ist konsistent mit den anderen AT-Quellen und
entlastet den Hot-Path. Manuelles Refresh via
``scripts/refresh_abstimmungen.py``.

GUARDRAILS (siehe project_political_guardrails.md):
- Wir geben **nur** die offiziellen Abstimmungsergebnisse wieder
  (welche Klubs dafür/dagegen waren), keine Bewertung der Inhalte
  der Gesetze und keine Bewertung des Klub-Verhaltens.
- Keine Mehrheitsanalysen ("Welche Koalition ist möglich?") — nur
  faktische Stimmenverteilung.
- Bei Behauptungen wie "FPÖ war einzige Gegenstimme" liefern wir die
  rohen Klub-Listen. Der Synthesizer/User leitet daraus die Bewertung
  ab.

Lizenz: CC BY 4.0 (Parlament Österreich), Quelle: parlament.gv.at.
"""

import json
import logging
import os
import re
import time

import httpx
from services._schreibweise import normalisiere, norm_terme
from services._flexion import trifft as _flexion_trifft

logger = logging.getLogger("evidora")

STATIC_JSON_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "data",
    "abstimmungen.json",
)

CACHE_TTL = 86400  # 24 h — Snapshot ist Stand vom letzten Refresh

_cache: dict | None = None
_cache_time: float = 0.0


# Trigger-Vokabular: alles, was nach Klub-Abstimmungen riecht.
VOTING_KEYWORDS = [
    # Verben
    "abgestimmt", "abstimmung", "stimmten", "stimmte",
    "gestimmt", "abgelehnt", "beschlossen", "verabschiedet",
    "angenommen", "zugestimmt", "votierte", "votierten",
    # Substantive
    "abstimmungsverhalten", "fraktion", "fraktionen",
    "klub", "klubs", "klubobmann", "klubobfrau",
    "mehrheit", "minderheit", "gegenstimme", "gegenstimmen",
    "ja-stimme", "nein-stimme", "ja-stimmen", "nein-stimmen",
    "stimmenanteil",
    # Englisch
    "voted", "voting record", "parliamentary vote",
    "for the bill", "against the bill",
]

# Strikt-AT-Marker (Klubnamen sind genuin AT — kein DE/CH-Konflikt).
AT_MARKERS = [
    "österreich", "austria", "österreichisch",
    "nationalrat", "österreichisches parlament",
    "övp", "spö", "fpö", "neos", "grüne", "bzö",
    "kpö", "team stronach", "liste pilz", "jetzt", "mfg",
    "regierungsvorlage", "initiativantrag",
]

# Liste der bekannten Klub-Kürzel für die Klub-spezifische Trigger.
KNOWN_CLUBS = norm_terme("ÖVP", "SPÖ", "FPÖ", "NEOS", "GRÜNE", "BZÖ", "JETZT",
               "STRONACH")

# Stopwords für Betreff-Suche
_STOPWORDS = {
    "der", "die", "das", "und", "oder", "von", "zur", "zum", "des",
    "den", "dem", "ein", "eine", "einer", "eines", "für", "auf", "an",
    "in", "im", "mit", "ohne", "über", "unter", "bei",
    "österreich", "österreichs", "österreichisch", "österreichische",
    "österreichischen", "österreichischer",
    "bundesgesetz", "novelle", "änderung",
    "the", "and", "for", "with", "of", "on", "in", "to",
}


# Wörter, die in Titeln stehen, aber kein Gesetz benennen. Für die Suche im
# genannten Jahr zählen sie weiter; ein Gesetz aus einem ANDEREN Jahr braucht
# mehr als „ein Gesetz gegen …“ oder „am 6. Oktober“.
_KEIN_GESETZESNAME = {
    "gesetz", "gesetze", "bundes", "jahr", "jahre", "teil", "bereich",
    "begründung", "maßnahmen", "land", "länder", "allgemeine", "allgemeines",
    "neuen", "erstes", "zweites", "republik", "nationalrats", "nationalrates",
    "parteien", "gegen", "durch", "wird", "werden", "nicht", "sowie", "samt",
    "einen", "beim", "während", "aufgrund", "anderen", "bestimmte",
    "bestimmten", "geändert", "genehmigt", "sozialen", "öffentlichen",
    "öffentlicher", "jänner", "januar", "februar", "märz", "april", "juni",
    "juli", "august", "september", "oktober", "november", "dezember",
}


# Der Claim spricht davon, ein bestehendes Gesetz zu ändern. Gesucht wird im
# normalisierten Claim. Die Wortgrenze hält Namen wie „Strafrechtsänderungs-
# gesetz“ und das Wort „unverändert“ draußen.
_AENDERUNG = re.compile(
    r"\b(?:ab|ver)?(?:ge|zu)?aender(?!ungsgesetz)"
    r"|\bnovell"
    r"|\b(?:an(?:ge|zu)?pass|ueberarbeit|ergaenz|erweiter|verschaerf"
    r"|(?:ge)?locker|verlaenger|reform|reparier|neuregel|neu geregelt"
    r"|ab(?:ge|zu)?schaff|auf(?:ge|zu)?h[eo]b|aufhob|ge?strich|zu streichen"
    r"|ausser kraft)"
    r"|\bhob(?:en)?\b.*\bauf\b|\bschaff(?:t|te|ten)\b.*\bab\b"
    r"|\bpassten?\b.*\ban\b"
)


def _claim_mentions_voting(claim: str) -> bool:
    """True wenn der Claim auf Abstimmungsverhalten verweist."""
    cl = normalisiere(claim)
    has_kw = any(_flexion_trifft(cl, kw) for kw in VOTING_KEYWORDS)
    if not has_kw:
        return False
    has_at = any(_flexion_trifft(cl, kw) for kw in AT_MARKERS)
    return has_at


def claim_mentions_voting_cached(claim: str) -> bool:
    """Sync trigger gate — keyword-only, no I/O."""
    return _claim_mentions_voting(claim)


def _load_static_json() -> list[dict] | None:
    if not os.path.exists(STATIC_JSON_PATH):
        logger.warning(
            f"Parlament Abstimmungen: static JSON not found at "
            f"{STATIC_JSON_PATH}"
        )
        return None
    try:
        with open(STATIC_JSON_PATH, encoding="utf-8") as f:
            payload = json.load(f)
    except (OSError, json.JSONDecodeError) as e:
        logger.warning(f"Parlament Abstimmungen: load failed: {e}")
        return None
    return payload.get("entries") or None


async def fetch_abstimmungen(
    client: httpx.AsyncClient | None = None,
) -> dict | None:
    """Static-first loader for parliament voting records."""
    global _cache, _cache_time
    now = time.time()
    if _cache is not None and (now - _cache_time) < CACHE_TTL:
        return _cache

    entries = _load_static_json()
    if not entries:
        logger.warning("Parlament Abstimmungen: no entries available")
        return None

    _cache = {
        "entries": entries,
        "fetched_at": now,
        "source": "static",
    }
    _cache_time = now
    logger.info(
        f"Parlament Abstimmungen: {len(entries)} entries cached "
        f"(source=static)"
    )
    return _cache


# ---------------------------------------------------------------------------
# Search
# ---------------------------------------------------------------------------


def _significant_words(text: str) -> set[str]:
    """Extract content words for word-overlap matching."""
    return {
        w for w in re.findall(r"[a-zäöüß0-9]{4,}", text.lower())
        if w not in _STOPWORDS
    }


def _datum_key(datum: str | None) -> tuple[int, int, int]:
    """``TT.MM.JJJJ`` als sortierbares Tupel; ohne Datum ganz hinten."""
    try:
        tag, monat, jahr = (datum or "").split(".")
        return (int(jahr), int(monat), int(tag))
    except ValueError:
        return (0, 0, 0)


def _extract_year(claim: str, bis: int) -> int | None:
    """Letztes im Claim genanntes Jahr zwischen 2017 und ``bis``, dem
    jüngsten Abstimmungsjahr im Snapshot."""
    years = [int(y) for y in re.findall(r"\b(20[1-2]\d)\b", claim)]
    years = [y for y in years if 2017 <= y <= bis]
    return years[-1] if years else None


def _extract_clubs_in_claim(claim: str) -> list[str]:
    """Return canonical club shorts mentioned in the claim."""
    cl = normalisiere(claim)
    found: list[str] = []
    aliases = {
        "ÖVP": ("övp", "volkspartei"),
        "SPÖ": ("spö", "sozialdemokraten", "sozialdemokratisch"),
        "FPÖ": ("fpö", "freiheitliche"),
        "NEOS": ("neos",),
        "GRÜNE": ("grüne", "die grünen"),
        "BZÖ": ("bzö",),
        "JETZT": ("jetzt", "liste pilz"),
        "KPÖ": ("kpö",),
        "STRONACH": ("team stronach", "stronach"),
    }
    for short, als in aliases.items():
        if any(_flexion_trifft(cl, a) for a in als):
            found.append(short)
    return found


def _entry_matches_year(entry: dict, year: int | None) -> bool:
    """Jahr der ABSTIMMUNG (dritte Lesung), nicht des Einlangens."""
    if year is None:
        return True
    datum = entry.get("datum") or ""
    return datum.endswith(str(year))


def _score_entry(claim_words: set[str], entry: dict) -> tuple[int, int]:
    """Gemeinsame (Wörter, Zahlen) von Claim und Betreff.

    Getrennt, weil eine Jahreszahl kein Gesetz benennt: „Informationsfreiheits-
    gesetz 2024“ traf sonst jede „…-Novelle 2024“ genauso gut wie das Gesetz.
    """
    gemeinsam = claim_words & _significant_words(entry.get("betreff") or "")
    zahlen = sum(w.isdigit() for w in gemeinsam)
    return len(gemeinsam) - zahlen, zahlen


def _mit_anderen_jahren(claim: str, claim_words: set[str], entries: list[dict],
                        year: int, eigene: list[dict]) -> list[dict]:
    """Ergänzt das genannte Gesetz, wenn es in einem anderen Jahr beschlossen wurde.

    „Informationsfreiheitsgesetz 2023“ (beschlossen 2024) und „Bundesfinanz-
    gesetz 2024“ (beschlossen 2023) fanden sonst nichts. Ein Eintrag kommt dazu,
    wenn er besser passt als jeder aus dem genannten Jahr. Trägt er dieses Jahr
    im Namen, genügt Gleichstand: Zum Bundesfinanzgesetz 2023 gibt es das Gesetz
    aus 2022 und eine Novelle aus 2023.
    """
    namen = claim_words - _KEIN_GESETZESNAME

    def punkte(e: dict) -> tuple[int, int]:
        return _score_entry(namen, e)

    # Ein Eintrag aus einem anderen Jahr liest sich wie ein Gegenbeweis. Er ist
    # keiner, wenn der Beschluss im Datensatz unsichtbar sein kann; dann zählt
    # nur ein Titel, der das genannte Jahr trägt. Das gilt
    # - im ersten und letzten Jahr des Snapshots, sie sind nur teils erfasst;
    # - für Änderungen: Sammelgesetze nennen ihre Teile nicht im Titel, laut RIS
    #   fehlt dort jede zweite (31 von 60). Am Modell gemessen, neben dem
    #   RIS-Beleg aus #389: „2019 beschlossen, das Studentenheimgesetz zu
    #   ändern“ (falsch, es war der 12.12.2018) wurde mit dem Eintrag von 2018
    #   3-mal von 3 `mostly_true`, ohne ihn 3-mal `false`.
    jahre = [_datum_key(e.get("datum"))[0] for e in entries]
    unsichtbar = (year in (min(jahre), max(jahre))
                  or _AENDERUNG.search(normalisiere(claim)) is not None)

    messlatte = max((punkte(e) for e in eigene), default=(0, 0))
    fremde = [
        e for e in entries
        if not _entry_matches_year(e, year) and punkte(e)[0]
        and (punkte(e) >= messlatte if _jahr_im_namen(e, year)
             else punkte(e) > messlatte and not unsichtbar)
    ]
    if not fremde:
        return eigene
    beste = max(map(punkte, fremde))
    fremde = [e for e in fremde if punkte(e) == beste]
    fremde.sort(key=lambda e: _datum_key(e.get("datum")), reverse=True)
    # Der Prompt nimmt drei Ergebnisse. Andere Jahre füllen freie Plätze,
    # mindestens einen, und verdrängen sonst nichts aus dem genannten Jahr.
    fremde = fremde[:max(1, 3 - len(eigene))]
    # sorted ist stabil: bei Gleichstand bleibt das genannte Jahr vorne.
    return sorted(eigene + fremde, key=punkte, reverse=True)


def _jahr_im_namen(entry: dict, year: int) -> bool:
    return str(year) in _significant_words(entry.get("betreff") or "")


def _mit_jahreshinweis(ergebnis: dict, entry: dict, year: int) -> dict:
    """Sagt dem Prompt, dass der Eintrag nicht aus dem genannten Jahr stammt."""
    abgestimmt = _datum_key(entry.get("datum"))[0]
    if _jahr_im_namen(entry, year):
        hinweis = (f"{year} steht im Titel des Gesetzes, abgestimmt wurde "
                   f"{abgestimmt}")
        vorbehalt = ""
    else:
        hinweis = f"Die Behauptung nennt {year}, abgestimmt wurde {abgestimmt}"
        vorbehalt = (
            f"Aus {year} passt im Datensatz keine Abstimmung so gut. Titel mit "
            "„u.a.“ sind gekürzt, eine weitere Änderung in diesem Jahr ist "
            "damit nicht ausgeschlossen. ")
    return {
        **ergebnis,
        "display_value": f"{hinweis}. {ergebnis['display_value']}",
        "description": vorbehalt + ergebnis["description"],
    }


def _format_entry(entry: dict) -> dict:
    betreff = entry.get("betreff") or ""
    datum = entry.get("datum") or ""
    eingelangt = entry.get("eingelangt") or ""
    doktyp = entry.get("doktyp") or ""
    abst = entry.get("abstimmung_3l")
    dafuer = entry.get("dafuer") or []
    dagegen = entry.get("dagegen") or []
    text = entry.get("abstimmungstext") or ""
    url = entry.get("url") or "https://www.parlament.gv.at/"

    # display_value: kompakte Zusammenfassung
    pro = ", ".join(dafuer) if dafuer else "—"
    contra = ", ".join(dagegen) if dagegen else "—"
    status = "angenommen" if str(abst) == "1" else (
        "abgelehnt" if str(abst) == "0" else "—"
    )
    # Beide Daten stehen hier ausgeschrieben, nicht nur in der Methodik: Der
    # Prompt nimmt je Quelle drei Ergebnisse, die Methodik fällt meist weg.
    wann = (f"dritte Lesung im Nationalrat am {datum}" if datum
            else "Tag der Abstimmung nicht belegt")
    if eingelangt:
        wann += f", im Nationalrat eingelangt am {eingelangt}"
    display_value = (
        f"{status} ({wann}) · Dafür: {pro} · Dagegen: {contra}"
    )

    # description: zusätzlicher Klartext-Kommentar wenn vorhanden
    descr_parts = [
        f"DOKTYP: {doktyp}" if doktyp else "",
        f"Abstimmungstext: {text}" if text else "",
    ]
    description = ". ".join(p for p in descr_parts if p)
    if not description:
        description = (
            "Klub-Abstimmungsverhalten laut Open-Data des österreichischen "
            "Parlaments."
        )

    # year-Feld für Synthesizer-Heuristik
    year = ""
    if datum and "." in datum:
        year = datum.split(".")[-1]

    return {
        "indicator_name": (
            f"Nationalrats-Abstimmung {datum}: {betreff}" if datum
            else f"Nationalrats-Abstimmung: {betreff}"
        ),
        "indicator": "parl_voting",
        "country": "AUT",
        "country_name": "Österreich",
        "year": year,
        "value": status,
        "display_value": display_value,
        "description": description,
        "url": url,
    }


_METHODIK = (
    "Datenquelle: Parlament Österreich, Open-Data-Portal, Datensatz "
    "'Beschlüsse' (Filter-API ``data/101``). Pro Verhandlungsgegenstand "
    "werden die Klubs in 'Dafür' / 'Dagegen' als JSON-Listen ausgewiesen. "
    "Einschränkungen: "
    "(1) Nur Nationalrat — Bundesrat-Beschlüsse sind nicht abgedeckt. "
    "(2) Nur seit GP XXVI (2017) — ältere Beschlüsse sind beim Parlament "
    "vorhanden, aber nicht in diesem Snapshot. "
    "(3) DOKTYPs: Regierungsvorlagen (RV), Anträge (A), "
    "Berichte und Anträge aus Ausschüssen (BUA), Berichte (BRA). "
    "Andere Beschluss-Typen (z.B. Petitionen, Volksbegehren-Behandlungen) "
    "können fehlen. "
    "(4) Wir liefern nur die Stimmenverteilung, keine inhaltliche "
    "Bewertung der Gesetze und keine politische Einordnung des "
    "Klub-Verhaltens. "
    "(5) Bei '3. Lesung' — wenn ein Beschluss in mehreren Lesungen "
    "behandelt wird, zählt die finale 3. Lesung. Frühere Lesungs-"
    "Ergebnisse können abweichen. "
    "(6) Das Datum ist der Tag der dritten Lesung im Nationalrat. "
    "'Eingelangt' ist der Tag, an dem der Gegenstand im Nationalrat "
    "einlangte. Die Behandlung im Bundesrat und die Kundmachung im "
    "Bundesgesetzblatt haben eigene Tage, die hier nicht stehen."
)


async def search_abstimmungen(analysis: dict) -> dict:
    empty = {
        "source": "Parlament Abstimmungen",
        "type": "official_data",
        "results": [],
    }
    data = await fetch_abstimmungen()
    if not data:
        return empty
    entries = data.get("entries") or []
    if not entries:
        return empty

    claim = analysis.get("claim", "")
    if not _claim_mentions_voting(claim):
        return empty

    year = _extract_year(
        claim, bis=max(_datum_key(e.get("datum"))[0] for e in entries))
    clubs_in_claim = _extract_clubs_in_claim(claim)
    claim_words = _significant_words(claim)

    # 1) Year + Word-Overlap-Filter
    candidates = [e for e in entries if _entry_matches_year(e, year)]
    scored = [(e, _score_entry(claim_words, e)) for e in candidates]
    scored = [(e, s) for e, s in scored if any(s)]
    # Wörter vor Zahlen, bei Gleichstand die jüngste Abstimmung zuerst. Die
    # Reihenfolge der Datei folgt dem Einlangen und sagt darüber nichts.
    scored.sort(key=lambda kv: (kv[1], _datum_key(kv[0].get("datum"))),
                reverse=True)

    # 2) Wenn der Claim einen einzelnen Klub nennt + ein generisches
    #    Wort wie "einzige" / "alleine" / "allein", filtere zusätzlich auf
    #    Beschlüsse, in denen dieser Klub *isoliert* dafür/dagegen war.
    #    Hier genügt eine gemeinsame Zahl: Solche Claims nennen oft kein
    #    Gesetz, und der Klub-Filter hält Fremdes fern.
    cl = normalisiere(claim)
    isolation_intent = any(p in cl for p in [
        "einzige", "alleinig", "alleine ", "als einzige",
        "only party", "sole opposition",
    ])

    final: list[dict] = []
    if isolation_intent and clubs_in_claim:
        target = clubs_in_claim[0]
        for e, s in scored:
            dafuer = set(e.get("dafuer") or [])
            dagegen = set(e.get("dagegen") or [])
            # Klub war einzige Gegenstimme
            if dagegen == {target}:
                final.append(e)
            # oder einzige Zustimmung
            elif dafuer == {target}:
                final.append(e)
            if len(final) >= 5:
                break

    if not final:
        # Standard: top-5 nach word-overlap; eine Zahl allein ist kein Treffer
        final = [e for e, (worte, _zahlen) in scored if worte][:5]
        if year is not None:
            final = _mit_anderen_jahren(
                claim, claim_words, entries, year, final)[:5]

    if not final:
        return empty

    results: list[dict] = [
        _format_entry(e) if _entry_matches_year(e, year)
        else _mit_jahreshinweis(_format_entry(e), e, year)
        for e in final
    ]

    # Methodik-Caveat
    results.append({
        "indicator_name": "WICHTIGER KONTEXT: Parlament-Abstimmungs-Daten",
        "indicator": "context",
        "country": "AUT",
        "country_name": "Österreich",
        "year": "",
        "value": "",
        "display_value": "",
        "description": _METHODIK,
        "url": "https://www.parlament.gv.at/recherchieren/open-data/",
    })

    return {
        "source": "Parlament Abstimmungen",
        "type": "official_data",
        "results": results,
    }
