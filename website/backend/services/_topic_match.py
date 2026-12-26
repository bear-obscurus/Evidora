"""Helper für Static-First-Topic-Services.

Die 10 Services aus den Cluster-A/B-Etappen (eu_courts, eu_crime,
energy_charts, medientransparenz, rki_surveillance, education_dach,
at_courts, oecd_health, housing_at, transport_at) folgen alle demselben
Pattern: Static-JSON-Load + Substring/Composite-Trigger-Match +
Reranker-Backup-Fallback. Dieses Modul kapselt die Gemeinsamkeit.

Verwendung in einem Service:

    from services._topic_match import (
        substring_or_composite_match,
        find_matching_items,
    )

    STATIC_JSON_PATH = os.path.join(..., "data", "oecd_health.json")

    def _descriptor(f: dict) -> tuple[dict, str]:
        head = f.get("headline", "")
        notes = " ".join((f.get("context_notes") or [])[:2])
        return (f, f"{head}. {notes}"[:300])

    def claim_mentions_oecd_health_cached(claim: str) -> bool:
        if not claim:
            return False
        return bool(find_matching_items(
            STATIC_JSON_PATH, "facts",
            claim_lc=claim.lower(), full_claim=claim,
            descriptor_fn=_descriptor,
        ))

`find_matching_items` returnt:
  - eine Liste der substring/composite-Treffer (wenn vorhanden), ODER
  - die Top-3 Reranker-Backup-Treffer mit Cosine ≥ threshold (0.45 default), ODER
  - eine leere Liste.

Service-spezifisch bleibt nur:
  - der `descriptor_fn` (welche Felder als Cosine-Repräsentation),
  - der `search_X`-Result-Builder (was das Display-Value pro Topic macht).
"""

import logging
import os
from typing import Callable

from services._static_cache import load_json_mtime_aware
from services._englisch import englisch_match, englische_fassung
from services._flexion import trifft_mit_wortgrenze, wortgrenzen_fassung
from services._schreibweise import normalisiere, norm_terme
from services._umlaut_plural import plural_trifft, plural_woerter
from services._mengenfrage import mit_mengenfrage
from services._wortformen import mit_wortformen
from services._tippfehler import tippfehler_match
from services._reranker_backup import best_matches as _backup_best_matches

logger = logging.getLogger("evidora")

DEFAULT_BACKUP_THRESHOLD = 0.45
DEFAULT_BACKUP_TOP_N = 3


def substring_or_composite_match(item: dict, claim_lc: str) -> bool:
    """Trifft das Item den Claim via Substring (any-of) ODER
    Composite-AND-of-OR-Tupel?

    Erwartet:
      - ``trigger_keywords``: Liste von Substring-Strings (any-of-Match)
      - ``trigger_composite``: Liste von Alternations-Listen — alle müssen
        mindestens einen Treffer haben (AND zwischen Listen, OR innerhalb)
      - ``trigger_all``: Optional, eine zweite Composite-Variante (Liste von
        Composite-Regeln, jeweils ihrerseits eine Liste von Alternations-
        Tupeln)

    Claim UND Trigger laufen seit 2026-09-06 durch
    ``services._schreibweise.normalisiere`` — Umlaut-Faltung und
    Trennzeichen-Vereinheitlichung. Gemessen trafen vorher 371 von 2.656
    dokumentierten Phrasings (14 %) nicht mehr, sobald man sie in einer
    anderen ueblichen Schreibweise eingab ("Oesterreich", "Massen
    Ueberwachung", "Soros NGOs").
    """
    # Der Claim wird EINMAL normalisiert, die Trigger je Vergleich — sonst
    # zahlt man die Faltung fuer jeden der teils hunderten Tokens erneut.
    claim_n = normalisiere(claim_lc)
    claim_w = wortgrenzen_fassung(claim_n)
    # Entumlautete Fassung der Claim-Woerter, einmal pro Claim. Leer, wenn
    # der Claim gar keinen Umlaut traegt — dann kostet der Zusatz nichts.
    claim_p = plural_woerter(claim_n)

    def trifft(tok) -> bool:
        # Seit 2026-09-08 flexionstolerant fuer MEHRWORT-Begriffe: bei
        # „freie wahlen" flektiert das VORDERE Wort („freien Wahlen") und der
        # Substring reisst. Einwort-Begriffe sind unveraendert — dort waechst
        # die Endung hinten an und `in` haelt. Siehe services/_flexion.py.
        # Seit 2026-09-26 zaehlen fuer gebundene Tokens (" ki ") auch
        # Claim-Rand und Satzzeichen als Wortgrenze — vorher fand " ki "
        # „KI ersetzt …" nicht. Siehe services/_flexion.py, WORTGRENZEN.
        if trifft_mit_wortgrenze(claim_n, claim_w, tok):
            return True
        # Seit 2026-09-28 zuletzt der Umlaut-Plural: "Aufsichtsräte" wird
        # normalisiert zu "aufsichtsraete", und darin steckt das Token
        # "aufsichtsrat" nicht. Siehe services/_umlaut_plural.py.
        return bool(claim_p) and plural_trifft(claim_p, tok)

    for kw in item.get("trigger_keywords") or ():
        if trifft(kw):
            return True
    # Seit 2026-09-27 zaehlen in den Alternations-Gruppen auch die
    # attestierten WORTFORMEN ihrer Mitglieder: Eine Gruppe mit "frauen"
    # trifft auch "weibliche". Gemessen war "Österreich 2024: mehr
    # männliche als weibliche Mordopfer" unverifiable, waehrend drei
    # andere Formulierungen derselben Frage den Fakt trafen. Nur hier,
    # NICHT bei trigger_keywords — siehe services/_wortformen.py.
    composite = item.get("trigger_composite") or []
    if composite and all(
        isinstance(alt, (list, tuple))
        and any(trifft(tok) for tok in mit_mengenfrage(mit_wortformen(alt)))
        for alt in composite
    ):
        return True
    # Optional 2. Pattern: Liste von Regeln, je AND-of-OR
    for rule in item.get("trigger_all") or ():
        if rule and all(
            isinstance(alt, (list, tuple))
            and any(trifft(tok) for tok in mit_mengenfrage(mit_wortformen(alt)))
            for alt in rule
        ):
            return True
    return False


def find_matching_items(
    static_path: str,
    items_key: str,
    *,
    claim_lc: str,
    full_claim: str | None = None,
    descriptor_fn: Callable[[dict], tuple[dict, str]] | None = None,
    threshold: float = DEFAULT_BACKUP_THRESHOLD,
    top_n: int = DEFAULT_BACKUP_TOP_N,
) -> list[dict]:
    """Lade JSON aus ``static_path``, finde Items unter ``items_key``,
    die den Claim treffen — Substring/Composite zuerst, sonst Reranker-
    Backup-Fallback (Cosine ≥ threshold, top_n).

    Returns: Liste der gematchten Items (kann leer sein).
    """
    data = load_json_mtime_aware(static_path)
    if data is None:
        return []
    if items_key not in data:
        logger.warning(
            f"{os.path.basename(static_path)} missing '{items_key}' key"
        )
        return []
    items = data.get(items_key) or []
    matches = [it for it in items if substring_or_composite_match(it, claim_lc)]
    if matches:
        return _tag_provenance(matches, exact=True)
    # Zweiter Pass, tippfehler-tolerant (2026-09-26). Er laeuft NUR, wenn der
    # exakte Pass leer blieb — ein Fakt, der exakt ankert, gewinnt immer. Und
    # er laeuft VOR dem Cosine-Backup: schreibweisen-nah ist ein literales
    # Signal, Cosinus ein semantisches. Gemessen holt er 45,8 % der durch
    # EINEN Tippfehler verlorenen Treffer zurueck und fuegt dabei 9 neue
    # dienst-fremde Treffer auf 1,4 Mio. gepruefte Paare hinzu. Provenance
    # bewusst exact=False: ein toleranter Treffer darf kein "strukturell
    # falsch" behaupten. Siehe services/_tippfehler.py.
    tolerant = [it for it in items if tippfehler_match(it, claim_lc)]
    if tolerant:
        return _tag_provenance(tolerant, exact=False)
    # Dritter Pass, englisch (2026-09-26). Die Trigger sind deutsch; ein
    # englischer Claim bekommt die deutschen Begriffe aus einem kuratierten
    # Glossar daneben geschrieben, und dieselbe Trigger-Logik laeuft darauf.
    # Nur bei positivem englischem Sprachsignal, nur wenn exakt UND tolerant
    # leer blieben, und nie an einem Partei-Korruptions-Superlativ vorbei:
    # Der Guard sieht die glossierte Fassung mit (siehe politik_guard_action)
    # und greift hier zentral — auch fuer Packs, die ihn selbst nicht rufen.
    # Provenance exact=False wie beim toleranten Pass. Siehe
    # services/_englisch.py.
    if englische_fassung(claim_lc):
        englisch = [it for it in items if englisch_match(it, claim_lc)]
        if politik_guard_action(claim_lc) != "pass":
            # Filtern statt sperren (27.9.2026, dieselbe Lehre wie in
            # services/demokratie_pack.py): Bis hierher uebersprang der
            # englische Pass bei einem Partei-Korruptions-Superlativ ALLE
            # Packs. Gemeint war, Laenderquellen (CPI, WGI, V-Dem)
            # fernzuhalten — getroffen wurde auch der eine Fakt, der die
            # Frage beantwortet. Der deutsche Claim bekam seit #213 die
            # richtige Antwort, der englische nicht. Fakten tragen die
            # Eignung selbst; ohne Markierung bleibt es beim Block.
            englisch = [it for it in englisch if it.get("partei_korruption_tauglich")]
        if englisch:
            return _tag_provenance(englisch, exact=False)
    if not full_claim or descriptor_fn is None:
        return []
    # ``nur_exakt``: Der Fakt kommt nur über seine Trigger, nie über Ähnlichkeit.
    # Er soll auch keinem anderen einen der ``top_n`` Plätze nehmen.
    pairs = [descriptor_fn(it) for it in items if not it.get("nur_exakt")]
    backup = _backup_best_matches(full_claim, pairs,
                                  threshold=threshold, top_n=top_n)
    return _tag_provenance(backup, exact=False)


def _tag_provenance(items: list, *, exact: bool) -> list:
    """Tag Match-Provenance in ``data._matched_exact`` (Bug #47 Wurzel-Fix).

    ``exact=True``  → via Substring/Composite-Trigger gematcht.
    ``exact=False`` → nur via Cosine-Backup-Fallback gematcht (schwaches
    Signal — taugt nicht, um „strukturell falsch" zu behaupten, wenn ein
    anderer Pack denselben Claim exakt ankert; siehe
    ``services/_struct_marker.render_data_with_marker`` +
    ``services/reranker.resolve_struct_marker_provenance``).

    Gibt SHALLOW COPIES zurück (data eigene Kopie) — die mtime-gecachten
    Quell-Dicts dürfen NICHT mutiert werden.
    """
    out: list = []
    for it in items:
        if not isinstance(it, dict):
            out.append(it)
            continue
        it2 = dict(it)
        d = dict(it2.get("data") or {})
        d["_matched_exact"] = exact
        it2["data"] = d
        out.append(it2)
    return out


def stamp_provenance(results: list, facts: list) -> list:
    """Trage die Match-Provenance (``data._matched_exact``) von ``facts`` auf
    die per Position zugehörigen Result-Dicts. Lässt den Reranker eine
    strengere Schwelle auf Cosine-Backup-Treffer anwenden, ohne dass jeder
    Pack das Flag manuell durchreichen muss.

    Sicheres No-op, wenn ``results`` und ``facts`` nicht 1:1 sind (manche
    Packs filtern) — dann bleibt das aktuelle Reranker-Verhalten erhalten.
    Aufruf am Pack-Ende:  ``"results": stamp_provenance(results, matches)``.
    """
    if not results or len(results) != len(facts):
        return results
    for res, fact in zip(results, facts):
        if isinstance(res, dict) and isinstance(fact, dict):
            res.setdefault(
                "_matched_exact",
                (fact.get("data") or {}).get("_matched_exact", True),
            )
    return results


def load_items(static_path: str, items_key: str) -> list[dict]:
    """Convenience: lade items aus dem Static-JSON. Für `fetch_X`-Funktionen."""
    data = load_json_mtime_aware(static_path)
    if data is None:
        return []
    return data.get(items_key) or []


# ===========================================================================
# Politik-Tabu-Guard (2.0-Härtung)
# ===========================================================================
#
# Pattern: Cross-Cluster-Trigger (CPI, V-Dem, Demokratie-Konsens) können
# unbeabsichtigt Politik-Tabu #1 verletzen, wenn sie auf Partei-Korruptions-
# Claims (z.B. "FPÖ hat höchste Korruption") feuern. Country-Level-Daten
# werden dann für Partei-Bewertung missbraucht — Kategorienverwechslung.
#
# Aber: Pauschal-Block ist zu strikt — empirisch-prüfbare Sub-Claims über
# konkrete Affären/Personen ("Strache Ibiza", "ÖVP-Chats 2021") müssen
# weiter triggern dürfen, weil sie methodisch valide prüfbar sind.
#
# Lösung: Differenzierte Detection. Block NUR wenn:
#   (1) Partei-Token + Korruptions-Token UND
#   (2) Normativer Superlativ/Vergleichs-Anspruch ohne empirische Skala UND
#   (3) KEIN konkreter Affären-/Personen-/Zahlen-Anker
#
# Sonst: pass — Service feuert normal.

# ALLE fuenf Listen laufen durch ``norm_terme`` und werden gegen den
# ebenfalls normalisierten Claim geprueft (siehe ``politik_guard_action``).
# Ohne das oeffnet eine voellig uebliche Schreibweise den Guard: „Meinl
# Reisinger" ohne Bindestrich wurde nicht als Partei-Token erkannt, der Guard
# gab „pass", und vdem/wgi/demokratie_pack feuerten auf eine
# Partei-Korruptions-Aussage — genau der Kategorienfehler, den er verhindern
# soll. Gemessen: 10 von 14 Muss-Blocks trafen, 4 rutschten durch.
#
# Die Richtung des Ausfalls unterscheidet sich je Liste, beide sind falsch:
#   PARTY / CORRUPTION / SUPERLATIVE  verfehlt -> „pass"  (Loch)
#   SPECIFIC_ANCHOR / AFFAIR_PERSON   verfehlt -> „block" (Ueber-Block:
#                                     ein Claim MIT konkretem Anker verliert
#                                     die Laender-Quellen, die er verdient)
#
# ASCII-Zwillinge („fpoe" neben „fpö") sind entfallen — norm_terme faltet
# beide auf dieselbe Form.
_PARTY_TOKENS: tuple[str, ...] = norm_terme(
    # Die generische Rede von "einer Partei" (26.9.2026). Ohne sie lief
    # "Welche Partei in Österreich hatte die meisten Korruptionsfälle?" am
    # Guard vorbei — genau die Frage, bei der ein Länderwert (CPI, WGI) am
    # meisten Schaden anrichtet, weil sie nach einem Vergleich verlangt, den
    # kein Länderindex leisten kann. Der Guard bleibt trotzdem eng: Er
    # verlangt zusätzlich ein Korruptionswort, einen Superlativ UND das
    # Fehlen jedes konkreten Ankers.
    "partei",
    # AT-Parteien
    "fpö", "spö", "övp",
    "neos", "grüne ", "kpö", "bzö",
    "team-stronach",
    # DE-Parteien
    "afd", "cdu", "csu", "spd", "fdp", "linke", "die linke",
    "die grünen", "bsw", "republikaner",
    # AT-Politiker:innen (Spitzenkandidat:innen + Top-Funktionsträger)
    "kickl", "babler", "stocker", "kogler", "meinl-reisinger",
    "nehammer", "kurz", "van der bellen", "rendi-wagner",
    "strache",  # historisch relevant
)

_CORRUPTION_TOKENS: tuple[str, ...] = norm_terme(
    "korruption", "korrupt", "skandal", "bestechung",
    "geldwäsche", "schmiergeld", "kickback",
    "vorteilsannahme", "untreue",
)

# Normative/Vergleichs-Superlative ohne empirische Mess-Skala
_SUPERLATIVE_TOKENS: tuple[str, ...] = norm_terme(
    "höchste", "korrupteste", "schlimmste",
    "am korruptesten", "die meisten", "am meisten",
    "größte korruption",
    "am schlimmsten", "alle ", "jede partei", "jeder politiker",
)

# Konkrete Affären-/Personen-Anker (machen Claim faktisch-prüfbar)
_SPECIFIC_ANCHOR_TOKENS: tuple[str, ...] = norm_terme(
    # Konkrete AT-Affären
    "ibiza", "casinos-affäre",
    "övp-chats", "bvt-affäre",
    "inseratenaffäre",
    "telegram-chats", "kurz-chats",
    "buwog", "eurofighter", "hypo-alpe-adria",
    # DE-Affären
    "cum-ex", "maskenaffäre",
    "wirecard", "amthor", "spahn-masken",
)

# Konkrete Personen-Anker — sind in PARTY_TOKENS schon enthalten,
# aber wir prüfen extra auf NICHT-Spitzenkandidaten-Ebene Affären-Akteure
_AFFAIR_PERSON_TOKENS: tuple[str, ...] = norm_terme(
    "schmid", "sidlo", "blümel", "fellner",
    "grasser",  # BUWOG
    "amon", "pilnacek",
)

# Optional: numerische Anker (X Verfahren, Y Verurteilungen) — regex-Pattern
import re as _re
_NUMERIC_ANCHOR_RE = _re.compile(
    r"\b(\d{1,4})\s*(verfahren|verurteilung|anklage|prozess|"
    r"ermittlung|untersuchung|beschuldigt)",
    _re.IGNORECASE,
)


def politik_guard_action(claim_lc: str) -> str:
    """Politik-Tabu-Guard 2.0 (Lehrgeld 2026-05-17, FPÖ-Korruptions-Test).

    Returns:
      - "pass": Service darf normal feuern (Default, kein Politik-Tabu)
      - "block_country_sources": Service darf NICHT feuern, weil der Claim
        eine Partei-Korruptions-Aussage mit Superlativ-Anspruch ist UND
        keinen konkreten faktischen Anker hat. Country-Level-Quellen
        (CPI, WGI, V-Dem etc.) würden Kategorienfehler erzeugen.

    Wenn ein Service diese Funktion aufruft, soll er bei
    "block_country_sources" return False geben (kein Trigger).

    Hinweis: Wikipedia + Faktencheck-RSS-Services rufen die Guard NICHT auf
    — sie dürfen weiter feuern (Wikipedia-only-Cap-Pattern).
    """
    if not claim_lc:
        return "pass"

    # Der Guard normalisiert SELBST, statt sich auf den Aufrufer zu verlassen.
    # 16 Aufrufstellen reichen mal `claim.lower()`, mal `claim_lc`, mal eine
    # bereits gefaltete Variable herein; ``normalisiere`` ist idempotent, also
    # ist das an jeder dieser Stellen richtig. Vorher musste jeder Aufrufer
    # die ungefaltete Form durchreichen — eine Regel, die kein Test kannte.
    claim_lc = normalisiere(claim_lc)

    # Englische Claims (2026-09-26): Die Token-Listen sind deutsch. „The FPÖ
    # is the most corrupt party in Austria" gab „pass", und transparency
    # (CPI) feuerte — der deutsche Satz wird blockiert. Deshalb prueft der
    # Guard die glossierte Fassung mit („corrupt" -> „korrupt", „the most" ->
    # „die meisten"). Fuer deutsche Claims ist sie None, nichts aendert sich.
    uebertragen = englische_fassung(claim_lc)
    if uebertragen:
        claim_lc = claim_lc + " " + uebertragen

    has_party = any(tok in claim_lc for tok in _PARTY_TOKENS)
    has_corruption = any(tok in claim_lc for tok in _CORRUPTION_TOKENS)

    if not (has_party and has_corruption):
        return "pass"

    # Partei + Korruption — jetzt prüfen ob Superlativ ODER konkreter Anker
    has_superlative = any(tok in claim_lc for tok in _SUPERLATIVE_TOKENS)
    has_specific_anchor = (
        any(tok in claim_lc for tok in _SPECIFIC_ANCHOR_TOKENS)
        or any(tok in claim_lc for tok in _AFFAIR_PERSON_TOKENS)
        or bool(_NUMERIC_ANCHOR_RE.search(claim_lc))
    )

    # Superlativ-Quantifizierungs-Anspruch ohne empirischen Anker
    if has_superlative and not has_specific_anchor:
        return "block_country_sources"

    return "pass"


def is_party_corruption_superlative_claim(claim_lc: str) -> bool:
    """Convenience-Shortcut: Wahr, wenn die Guard "block_country_sources"
    zurückgeben würde. Pro Service Single-Line-Check:
        if is_party_corruption_superlative_claim(claim_lc): return False
    """
    return politik_guard_action(claim_lc) == "block_country_sources"
