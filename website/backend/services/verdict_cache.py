"""Verdict-Cache mit semantischer Ähnlichkeit (Hebel #4 der Latenz-
Optimierung).

Während `services/cache.py` einzelne Datenquellen-Resultate cached
(per source × analysis), cached `verdict_cache.py` das KOMPLETTE
synthetische Verdict-Dict (verdict, confidence, summary, evidence,
source_coverage, ...) auf Claim-Ebene — und zusätzlich semantisch:
derselbe Satz in anderer Form ('Spinat enthält viel Eisen.' vs 'Enthält
Spinat viel Eisen?') trifft denselben Cache-Eintrag, sofern die Cosine-
Ähnlichkeit ≥ Threshold ist und beide dieselben Inhaltswörter
in derselben Reihenfolge haben.

Latenz-Effekt: bei Cache-Hit kann die gesamte Pipeline (Analyzer +
30+ Datenquellen + Synthesizer) übersprungen werden — Antwort
in <100 ms statt 8-15 s.

Konservative Defaults:
  - Exact-Match-Cache: TTL knapp 30 Min, identisch zu services/cache.py;
    geräumt wird im Hintergrund, auch ohne neue Anfrage
    (services/_claim_speicher.py)
  - Semantic-Cache: Threshold 0.92 UND dieselben Inhaltswörter in
    derselben Reihenfolge (services/_gleiche_woerter.py)
  - Nur Verdicts mit Confidence ≥ 0.8 werden in den Semantic-Cache
    gepackt (vermeidet, dass schwache 'unverifiable'-Verdicts
    semantische Treffer kontaminieren)
  - Hot-Reload-aware: data_version-Bump invalidiert alle Cache-Einträge

Sicherheit gegen False-Positives:
  - Der Threshold allein trennt Gegenteile NICHT: 'im Dezember 2021
    beschlossen' und 'im November 2021 beschlossen' liegen bei 0.98.
    Darum zählt ein Treffer nur, wenn beide Claims dieselben
    Inhaltswörter in derselben Reihenfolge haben und `_polarity_mismatch`
    nichts findet.
  - Cache wird per (claim_text, data_version) verschlüsselt — bei
    Datendaten-Änderung automatisch invalidiert.
  - Cache-Hit wird im Log markiert mit Cosine + Original-Claim, damit
    bei Nutzer-Beschwerden nachvollziehbar ist, welcher Claim den Hit
    geliefert hat.
"""

import logging
import re
import time
from typing import Optional

# numpy wird nur im semantischen Pfad (np.dot) gebraucht und lazy in get()
# importiert. So bleibt das Modul auch ohne ML-Stack importierbar — die
# reine Guard-Logik (_polarity_mismatch) ist dadurch ohne numpy/torch
# unit-testbar.
from services._claim_speicher import ABLAUF_S, raeumt_abgelaufene
from services._gleiche_woerter import andere_aussage
from services._reranker_backup import _get_model as _get_st_model
from services._static_cache import get_data_version
from services._log_redaktion import claim_kennung
from services._menge_gruppe import andere_gruppe, andere_menge, andere_zahl
from services._orte import orte

logger = logging.getLogger("evidora")

# In-Memory-Stores: claim_lc -> (timestamp, embedding, result_dict, data_version)
_verdict_store: dict[str, tuple[float, "np.ndarray | None", dict, str]] = {}

DEFAULT_TTL = ABLAUF_S  # 30 Min minus Räumabstand — wie services/cache.py
SEMANTIC_THRESHOLD = 0.92  # Cosine-Ähnlichkeit für Cache-Hit
MIN_CONFIDENCE_FOR_CACHE = 0.8  # nur sicher genug Verdicts cachen
MAX_STORE_SIZE = 500  # FIFO-Limit, damit Memory nicht unbegrenzt wächst


def _normalize(claim: str) -> str:
    """Trim + lowercase claim für Exact-Match-Lookup."""
    return claim.strip().lower()


# --- Negations-/Polaritäts-Guard für den semantischen Cache ---------------
# MiniLM-Embeddings sind NEGATIONS-BLIND: "Spinat ist eisenreich" und
# "Spinat ist NICHT eisenreich" liegen auf paraphrase-multilingual-MiniLM
# häufig > 0.92 Cosine, haben aber gegenteilige Bedeutung. Ohne diesen
# Guard würde der semantische Cache für einen negierten Claim das
# invertierte Verdict des Gegenteils ausliefern — die gefährlichste
# Fehlerklasse, weil sie mit Confidence ≥ 0.8 daherkommt und im Log nur
# als harmloser "SEMANTIC HIT" sichtbar ist.
_NEGATION_TOKENS = frozenset({
    # Deutsch
    "nicht", "kein", "keine", "keinen", "keiner", "keinem", "keines",
    "nie", "niemals", "nichts", "niemand", "ohne", "weder", "kaum",
    # Englisch
    "not", "no", "never", "none", "without", "neither", "nor",
})

_NUMBER_RE = re.compile(r"\d[\d.,]*")

# --- Richtungs-Blindheit bei Vergleichs-Claims (QA100, 2026-07-27) --------
# Satz-Embeddings kodieren die ARGUMENT-REIHENFOLGE praktisch nicht: die
# Log-Belege aus der Live-Verifikation zeigten
#   cos=0.961  'Windkraft liefert mehr Strom als Photovoltaik'
#          ->  'photovoltaik liefert mehr strom als windkraft'
#   cos=0.976  'Kernkraft klimaschädlicher als Kohle'
#          ->  'kohle klimaschädlicher als kernkraft'
#   cos=0.967  'Kohle klimaFREUNDLICHER als Kernkraft'
#          ->  'kohle klimaSCHÄDLICHER als kernkraft'
# Alle drei liegen weit über SEMANTIC_THRESHOLD und sind bedeutungs-
# gegenteilig. Der Negations-Guard greift nicht: es gibt keine Negation,
# und die Zahlen sind identisch bzw. fehlen. Zwei zusätzliche Prüfungen
# schließen die Lücke — vertauschte Vergleichs-Operanden und getauschte
# Richtungswörter.

# Funktionswörter, die nach "als" kein Vergleichs-Operand sein können.
_ALS_STOP = frozenset({
    "der", "die", "das", "den", "dem", "des", "ein", "eine", "einen",
    "einem", "einer", "eines", "in", "im", "bei", "beim", "von", "vom",
    "zu", "zum", "zur", "auf", "für", "fuer", "mit", "und", "oder",
    "ist", "sind", "war", "waren", "wird", "werden", "es", "man", "sich",
    "ja", "wohl", "doch", "noch", "auch", "the", "a", "an", "of", "in",
})

# Richtungs-Antonyme als Wortstämme (Substring-Match auf Tokens, damit
# Komposita und Flexion mitgehen: "klimaSCHÄDLICHer", "preisGÜNSTIGer").
_POLARITY_ANTONYMS = (
    ("schädlich", "freundlich"), ("schaedlich", "freundlich"),
    ("gefährlich", "sicher"), ("gefaehrlich", "sicher"),
    ("höher", "niedriger"), ("hoeher", "niedriger"),
    ("höher", "geringer"), ("hoeher", "geringer"),
    ("mehr", "weniger"),
    ("größer", "kleiner"), ("groesser", "kleiner"),
    ("teurer", "billiger"), ("teurer", "günstiger"),
    ("besser", "schlechter"),
    ("schneller", "langsamer"),
    ("stärker", "schwächer"), ("staerker", "schwaecher"),
    ("steigt", "sinkt"), ("anstieg", "rückgang"), ("anstieg", "rueckgang"),
    ("zunahme", "abnahme"), ("mehrheit", "minderheit"),
    ("more", "less"), ("higher", "lower"), ("increase", "decrease"),
    # QA50D (2026-08-08) im Container reproduziert: bei diesen Paaren
    # schwieg der Guard, waehrend die Kontrollen (Operanden-Tausch,
    # schaedlich/freundlich) korrekt griffen. Produktionswirkung: wer die
    # Gegenfrage stellt, bekommt das gegenteilige Verdict mit voller
    # Konfidenz, ohne dass die Pipeline laeuft.
    # `_operands_swapped` fing sie nicht auf, weil auf beiden Seiten
    # dasselbe Vergleichsobjekt steht ("... als Maenner").
    ("häufiger", "seltener"), ("haeufiger", "seltener"),
    ("öfter", "seltener"), ("oefter", "seltener"),
    ("wärmer", "kälter"), ("waermer", "kaelter"),
    ("länger", "kürzer"), ("laenger", "kuerzer"),
    ("älter", "jünger"), ("aelter", "juenger"),
    ("früher", "später"), ("frueher", "spaeter"),
    ("reicher", "ärmer"), ("reicher", "aermer"),
    ("dicker", "dünner"), ("dicker", "duenner"),
    ("leichter", "schwerer"),
    ("gesünder", "ungesünder"), ("gesuender", "ungesuender"),
)


# MESSGRÖSSEN-Paare (2026-08-17, bei der Live-Verifikation von #321 gemessen).
#
# Keine Richtungs-Antonyme, sondern zwei VERSCHIEDENE Größen für dasselbe
# Thema — dieselbe Zahl ist bei der einen richtig und bei der anderen falsch.
# Das Embedding trennt sie überhaupt nicht: `SEMANTIC HIT cos=0.985` zwischen
# „Der Fleischverzehr in Österreich liegt bei fast 65 Kilo" und „Der
# Fleischverbrauch …" — und cos=0.963 auch bei deutlich umformulierter
# Gegenfrage („Österreich kommt beim Pro-Kopf-Verbrauch von Fleisch auf etwa
# 65 Kilogramm"). Produktionswirkung wie bei den Polaritäts-Paaren (PR #92):
# wer die andere Messgröße erfragt, bekommt das gegenteilige Verdict mit
# voller Konfidenz, ohne dass die Pipeline läuft.
#
# LIVE GEMESSEN ist nur verbrauch/verzehr. Die beiden anderen Paare stammen
# aus dokumentierten Fällen derselben Klasse in diesem Repo (QA100 #44: eine
# plausible Zahl aus der falschen Messgröße — installierte KAPAZITÄT statt
# ERZEUGUNG; Fakten, die bewusst brutto UND netto nennen) und sind bewusst
# konservativ gewählt: ein False-Positive kostet nur einen Cache-Miss.
_MEASURE_PAIRS = (
    ("verbrauch", "verzehr"),
    ("kapazität", "erzeugung"), ("kapazitaet", "erzeugung"),
    ("brutto", "netto"),
)


def _negation_present(tokens: set[str]) -> bool:
    return bool(tokens & _NEGATION_TOKENS)


def _has_stem(tokens: set[str], stem: str) -> bool:
    """Stamm in irgendeinem Token — aber NICHT, wenn ihm das negierende
    Präfix 'un' unmittelbar vorausgeht ('unsicher' ist kein 'sicher',
    'ungefährlich' kein 'gefährlich')."""
    for tok in tokens:
        idx = tok.find(stem)
        if idx < 0:
            continue
        if idx >= 2 and tok[idx - 2:idx] == "un":
            continue
        return True
    return False


def _comparison_operands(text: str):
    """(Tokens vor 'als', erster inhaltstragender Begriff nach 'als')
    für Vergleichs-Claims — sonst None."""
    m = re.search(r"\bals\b", text.lower())
    if not m:
        return None
    pre = set(re.findall(r"\w+", text[:m.start()].lower()))
    for w in re.findall(r"\w+", text[m.end():].lower()):
        if len(w) >= 3 and w not in _ALS_STOP:
            return pre, w
    return None


def _operands_swapped(a: str, b: str) -> bool:
    """True, wenn beide Claims dieselben zwei Dinge vergleichen, aber in
    VERTAUSCHTER Rolle ('A mehr als B' vs. 'B mehr als A'). Das Vergleichs-
    Objekt der einen Seite steht dann auf der anderen Seite vor dem 'als'
    — und umgekehrt."""
    oa, ob = _comparison_operands(a), _comparison_operands(b)
    if not oa or not ob:
        return False
    pre_a, obj_a = oa
    pre_b, obj_b = ob
    return (obj_a != obj_b and obj_a in pre_b and obj_b in pre_a)


def _direction_flipped(ta: set[str], tb: set[str]) -> bool:
    """True, wenn die eine Seite ein Richtungswort trägt und die andere
    genau dessen Gegenteil (und keine Seite beide) — 'klimafreundlicher'
    vs. 'klimaschädlicher', 'mehr' vs. 'weniger'. Verlangt bewusst die
    Anwesenheit BEIDER Pole (je einer pro Seite): ein einseitig fehlendes
    Richtungswort ist bloß eine Umformulierung, kein Gegenteil."""
    return _exactly_one_pole_each(ta, tb, _POLARITY_ANTONYMS)


def _exactly_one_pole_each(ta: set[str], tb: set[str], pairs) -> bool:
    """True, wenn die eine Seite genau einen Pol eines Paares trägt und die
    andere Seite genau den anderen. Trägt eine Seite BEIDE (ein Fakt, der
    Verbrauch und Verzehr nebeneinander nennt), ist es kein Gegensatz."""
    for x, y in pairs:
        ax, ay = _has_stem(ta, x), _has_stem(ta, y)
        bx, by = _has_stem(tb, x), _has_stem(tb, y)
        if (ax and not ay and by and not bx) or (ay and not ax and bx and not by):
            return True
    return False


def _measure_mismatch(ta: set[str], tb: set[str]) -> bool:
    """True, wenn die beiden Claims dieselbe Frage über VERSCHIEDENE
    Messgrößen stellen (Verbrauch vs. Verzehr, Kapazität vs. Erzeugung,
    brutto vs. netto). Getrennt von ``_direction_flipped`` gehalten, weil es
    keine Richtungs-Umkehr ist, sondern ein Bezugsgrößen-Wechsel — die
    Fehlerklasse ist dieselbe, die Semantik nicht."""
    return _exactly_one_pole_each(ta, tb, _MEASURE_PAIRS)


def _extract_numbers(text: str) -> set[str]:
    """Signifikante Zahlen aus dem Claim (Tausender-Punkte/Dezimal-Kommata
    entfernt). 'über 1.000' → {'1000'}, 'PISA 2018' → {'2018'}."""
    out: set[str] = set()
    for raw in _NUMBER_RE.findall(text):
        cleaned = raw.replace(".", "").replace(",", "")
        if cleaned.isdigit():
            out.add(cleaned)
    return out


# --- Einseitige oder gedrehte Schwellenzahl (Live-Fund 2026-09-26) -------
# Gemessen nach dem Deploy von PR #202:
#   cos=0.9334  'In Österreich wurden 2024 mehr als 200 Frauen ermordet'
#           ->  'in österreich wurden 2024 mehr frauen als männer ermordet'
# Der Treffer lieferte das true@0.9 der ANDEREN Frage, obwohl die PKS 2024
# 40 vollendete Morde an Frauen ausweist. Die Zahlen-Regel in
# `_polarity_mismatch` bustet nur bei DISJUNKTEN Mengen: {'2024','200'} und
# {'2024'} schneiden sich in der Jahreszahl, also kein Bust. Die Schwelle
# ist aber genau die Behauptung — eine Antwort kann nicht gleichzeitig für
# "mehr als 200" und für eine Frage ohne Schwelle stimmen.
#
# Dieselbe Messung zeigte eine zweite Lücke: 'über 300' gegen 'unter 300'
# war ein HIT. 'mehr'/'weniger' stehen in _POLARITY_ANTONYMS, 'über'/'unter'
# nicht — deshalb wird hier die RICHTUNG mitkodiert und nicht nur die Zahl.
_SCHWELLE_RE = re.compile(
    r"\b(über|ueber|mehr\s+als|mindestens|unter|weniger\s+als|höchstens|"
    r"hoechstens|more\s+than|at\s+least|over|less\s+than|fewer\s+than|"
    r"at\s+most|under)\s+(\d[\d.,]*)"
)
# Untergrenze: der Claim behauptet, der Wert liege DARÜBER.
_SCHWELLE_UNTEN = frozenset({
    "über", "ueber", "mehr als", "mindestens", "more than", "at least", "over",
})


def _threshold_claims(text: str) -> set[str]:
    """Schwellen des Claims als ``richtung:zahl`` ("mehr als 1.000" ->
    {'min:1000'}, "unter 300" -> {'max:300'}). Ohne Schwelle leer.

    Das Dezimalkomma bleibt als Wert erhalten ("2,5" -> 2.5): anders als
    `_extract_numbers`, das Komma und Punkt gleich behandelt, ist die Zahl
    hier das EINZIGE Signal — "unter 2,5 %" und "unter 25 %" duerfen nicht
    denselben Schluessel bekommen.
    """
    out: set[str] = set()
    for op, raw in _SCHWELLE_RE.findall(text.lower()):
        roh = raw.rstrip(".,")
        try:
            wert = float(roh.replace(".", "").replace(",", "."))
        except ValueError:
            continue
        op = re.sub(r"\s+", " ", op)
        out.add(f"{'min' if op in _SCHWELLE_UNTEN else 'max'}:{wert:g}")
    return out


# --- Anderer Ort (Live-Fund 2026-12-25, 22:44 UTC) -----------------------
#   cos=0.926  'Tschechien hat eine der höchsten Förderschulquoten in Europa.'
#          ->  'die slowakei hat eine der höchsten förderschulquoten in europa.'
# Ausgeliefert wurde wörtlich die Antwort zur Slowakei. Für den Ort gab es
# keine Regel, und das Embedding trennt Nachbarn schlecht: derselbe Satz mit
# getauschtem Bundesland lag in 240 von 952 Paaren über der Schwelle.
def _place_mismatch(a: str, b: str) -> bool:
    """True, wenn die Claims nicht dieselben Orte in derselben Reihenfolge
    nennen.

    Auch ein EINSEITIG genannter Ort zählt: „Die Armut sinkt weltweit" und
    „Die Armut sinkt" (cos 0,921) sind zwei Fragen. Die Reihenfolge zählt,
    weil sie die Rollen verteilt: „Österreich exportiert mehr Strom nach
    Deutschland" und die Umkehrung liegen bei cos 0,990.
    """
    return orte(a) != orte(b)


def _polarity_mismatch(a: str, b: str) -> bool:
    """Heuristik gegen die Negations-Blindheit des semantischen Caches.
    Läuft in ``get`` nach ``andere_aussage`` und ist seither fast immer die
    zweite Prüfung: andere und vertauschte Wörter fängt jene zuerst.

    Returns True, wenn a und b wahrscheinlich VERSCHIEDENE Aussagen sind:
      (1) eine Negation steht nur auf EINER der beiden Seiten, ODER
      (2) beide nennen Zahlen, die disjunkt sind (z.B. Jahr 2018 vs. 2022,
          'über 1000' vs. 'über 2000'), ODER
      (3) die Vergleichs-Operanden sind VERTAUSCHT ('A mehr als B' vs.
          'B mehr als A'), ODER
      (4) ein Richtungswort ist durch sein Gegenteil ersetzt
          ('klimafreundlicher' vs. 'klimaschädlicher'), ODER
      (5) es ist dieselbe Frage über eine ANDERE MESSGRÖSSE
          ('Fleischverzehr' vs. 'Fleischverbrauch') — dieselbe Zahl ist
          dann bei der einen richtig und bei der anderen falsch.
      (6) die SCHWELLEN unterscheiden sich — eine Seite nennt eine
          ('mehr als 200'), die andere keine oder eine andere Zahl bzw.
          die andere Richtung ('unter 300' vs. 'über 300'), ODER
      (7) sie nennen nicht dieselben ORTE ('Tschechien' vs. 'die Slowakei',
          'in Wien' vs. 'in Graz', 'in der EU' vs. 'in Europa') oder
          dieselben in anderer Reihenfolge ('A schuldet B' vs. 'B schuldet A'),
          ODER
      (8) beide nennen eine MENGE, aber nicht dieselbe ('fast die Hälfte' vs.
          'die Mehrheit'), ODER
      (9) beide nennen eine GRUPPE, aber nicht dieselbe ('Volksschule' vs.
          'Mittelschule', 'Frauen' vs. 'Männer') oder mit vertauschten
          Rollen, ODER
     (10) jede Seite nennt eine ZAHL, die der anderen fehlt. (2) sieht das
          nicht, sobald beide das Jahr teilen ('2024 … 40' vs. '2024 … 80').

    (8) bis (10) stehen mit Messung und Grenzen in `_menge_gruppe.py`.

    (3) und (4) kamen 2026-07-27 dazu, nachdem die Live-Verifikation der
    QA100-Fixes zeigte, dass Satz-Embeddings die Argument-Reihenfolge
    kaum kodieren (cos 0.96-0.98 zwischen gegenteiligen Vergleichs-
    Claims) — die Fehlerklasse trifft ausgerechnet die Claims, für die
    der L4-Layer eigene Muster hat.

    Bewusst konservativ in die SICHERE Richtung: ein False-Positive bewirkt
    nur einen Cache-Miss (die volle Pipeline läuft und liefert ein korrektes
    Ergebnis), während ein False-Negative das invertierte Verdict liefern
    würde — genau der Bug, den dieser Guard schließt.
    """
    ta = set(re.findall(r"\w+", a.lower()))
    tb = set(re.findall(r"\w+", b.lower()))
    if _negation_present(ta) != _negation_present(tb):
        return True
    na, nb = _extract_numbers(a), _extract_numbers(b)
    if na and nb and na.isdisjoint(nb):
        return True
    if _operands_swapped(a, b):
        return True
    if _direction_flipped(ta, tb):
        return True
    if _measure_mismatch(ta, tb):
        return True
    if _threshold_claims(a) != _threshold_claims(b):
        return True
    if _place_mismatch(a, b):
        return True
    if andere_menge(a, b) or andere_gruppe(a, b) or andere_zahl(a, b):
        return True
    return False


#: Sprachen, fuer die der Dienst eigene Prompts fuehrt. Alles andere
#: faellt in ``synthesize_results`` ohnehin auf "de" zurueck; der Cache
#: tut dasselbe, damit ein Tippfehler im Feld keinen eigenen Eimer anlegt,
#: der nie wieder getroffen wird.
BEKANNTE_SPRACHEN = ("de", "en")


def _schluessel(lang: str, norm: str) -> tuple[str, str]:
    """Der Store-Schluessel: Sprache UND normalisierter Claim.

    Gemessen am 13.10.2026 gegen prod. Dreimal dieselbe Behauptung, nur
    das Cache-Bust-Suffix unterschied sich, und das Sprachfeld wechselte:

        {"claim": "Austria has the highest …", "lang": "en"}  -> 10,3 s
        {"claim": "Austria has the highest …", "lang": "de"}  ->  0,6 s
        {"claim": "Austria has the highest …", "language": "en"} -> 0,9 s

    Der zweite Lauf wollte Deutsch und bekam Wort fuer Wort den
    englischen Text des ersten. Im Log: ``SEMANTIC HIT cos=0.999``. Der
    Schluessel war nur der normalisierte Claim — wer zuerst fragt, legt
    die Sprache fuer alle anderen fest, bis die TTL ablaeuft.

    Das ist dieselbe Fehlerfamilie wie #203 (die Richtung fehlte im
    Schluessel) und #118 (die Messgroesse fehlte): Was die Antwort
    bestimmt, gehoert in den Schluessel.

    NICHT beobachtet, und darum hier auch nicht behauptet: dass eine
    echte UEBERSETZUNG die Grenze springt. "Oesterreich gibt mehr fuer
    Bildung aus als Deutschland" blieb gegen die englische Fassung unter
    SEMANTIC_THRESHOLD und lief frisch. Der Sprachfilter in der
    semantischen Schleife deckt den Fall trotzdem ab — er kostet einen
    Vergleich und der Schwellenwert ist nichts, worauf man sich
    verlassen sollte.
    """
    return (lang if lang in BEKANNTE_SPRACHEN else "de", norm)


@raeumt_abgelaufene
def _purge_expired() -> None:
    """Entfernt abgelaufene Einträge."""
    now = time.time()
    expired = [k for k, (ts, *_) in _verdict_store.items()
               if now - ts > DEFAULT_TTL]
    for k in expired:
        del _verdict_store[k]


def _enforce_size_limit() -> None:
    """FIFO-Eviction wenn Store über MAX_STORE_SIZE."""
    if len(_verdict_store) <= MAX_STORE_SIZE:
        return
    # Älteste Einträge zuerst rausschmeißen
    items = sorted(_verdict_store.items(), key=lambda kv: kv[1][0])
    overflow = len(items) - MAX_STORE_SIZE
    for k, _ in items[:overflow]:
        del _verdict_store[k]


def _embed(text: str) -> Optional["np.ndarray"]:
    """Berechnet Sentence-BERT-Embedding (multilingual MiniLM-L12-v2).
    Returns None wenn Modell nicht verfügbar."""
    model = _get_st_model()
    if model is None:
        return None
    try:
        emb = model.encode(text, convert_to_numpy=True, normalize_embeddings=True)
        return emb
    except Exception as e:
        logger.warning(f"verdict_cache: embedding failed: {e}")
        return None


def get(claim: str, lang: str = "de") -> Optional[dict]:
    """Liefert ein gecachtes Verdict für ``claim`` in ``lang``, falls da.

    Probiert in Reihenfolge:
      1. Exact-Match (Trim + lowercase) — sehr schnell, ohne Embedding
      2. Semantic-Match (Cosine ≥ SEMANTIC_THRESHOLD) — ~30 ms

    Returns das gecachte result-Dict oder None.
    """
    if not claim:
        return None
    _purge_expired()
    current_dv = get_data_version()

    # 1) Exact match
    norm = _normalize(claim)
    entry = _verdict_store.get(_schluessel(lang, norm))
    if entry is not None:
        ts, emb, result, dv = entry
        if dv == current_dv and time.time() - ts <= DEFAULT_TTL:
            logger.info(
                f"verdict_cache: EXACT HIT [{lang}] for {claim_kennung(claim)}")
            return _annotate_hit(result, "exact", 1.0)

    # 2) Semantic match
    if not _verdict_store:
        return None
    query_emb = _embed(claim)
    if query_emb is None:
        return None  # st-Modell nicht verfügbar — semantic-Pfad deaktiviert

    import numpy as np  # lazy: nur der semantische Pfad braucht numpy

    best_score = 0.0
    best_key = None
    best_result = None
    for key, (ts, emb, result, dv) in _verdict_store.items():
        if emb is None or dv != current_dv:
            continue
        if time.time() - ts > DEFAULT_TTL:
            continue
        # Fremde Sprache ueberspringen. Das Embedding ist MEHRSPRACHIG
        # (paraphrase-multilingual-MiniLM) — eine Uebersetzung desselben
        # Satzes liegt dort nah beieinander, und ohne diese Zeile
        # beantwortet ein deutscher Claim sich aus einem englischen
        # Eintrag. Siehe die Begruendung an _schluessel().
        if key[0] != lang:
            continue
        # Cosine: beide normalisiert -> Skalarprodukt. Zuerst gerechnet, weil
        # es ein Bruchteil der Regeln kostet: Die laufen dann nur für die
        # wenigen Kandidaten über der Schwelle statt für jeden Eintrag. Der
        # Ausgang ist derselbe, und die Event-Loop steht nicht still.
        score = float(np.dot(query_emb, emb))
        if score < SEMANTIC_THRESHOLD or score <= best_score:
            continue
        # Ein Wort, das nur ein Claim enthält, kann die Aussage umdrehen
        # („November" statt „Dezember", „nur in Ausnahmefällen"), dieselben
        # Wörter in anderer Reihenfolge auch („der EU mehr als der Regierung").
        if andere_aussage(claim, key[1]):
            continue
        # Negations-/Polaritäts-Guard: MiniLM ist negations-blind, ein
        # semantischer Treffer auf eine GEGENTEILIGE Aussage würde das
        # invertierte Verdict liefern. Solche Kandidaten überspringen —
        # der Claim läuft dann durch die volle Pipeline (sicher).
        if _polarity_mismatch(claim, key[1]):
            continue
        best_score = score
        best_key = key
        best_result = result

    if best_score >= SEMANTIC_THRESHOLD and best_result is not None:
        logger.info(
            f"verdict_cache: SEMANTIC HIT [{lang}] cos={best_score:.3f} "
            f"for {claim_kennung(claim)} -> matched {claim_kennung(best_key[1])}"
        )
        return _annotate_hit(best_result, "semantic", best_score)
    return None


def _annotate_hit(result: dict, hit_type: str, score: float) -> dict:
    """Annotiert das Cache-Hit-Result mit Metadata für Debugging.
    Mutiert das Dict NICHT — gibt eine Kopie zurück.

    Ohne den gespeicherten Claim: Das Ergebnis geht so an den Browser. Bis
    26.12.2026 stand darin als ``matched_claim`` der Wortlaut einer früheren,
    fremden Eingabe. Fürs Debuggen reicht die Kennung im Log."""
    annotated = dict(result)
    annotated["_cache_hit"] = {
        "type": hit_type,
        "score": round(score, 4),
    }
    return annotated


def put(claim: str, result: dict, lang: str = "de") -> None:
    """Speichert ein Verdict-Result für späteren Cache-Lookup.

    Cache-Filter:
      - Confidence muss ≥ MIN_CONFIDENCE_FOR_CACHE sein
      - Verdict darf NICHT 'unverifiable' sein (Stream-Loss-Artefakte
        + low-info Verdicts werden nicht gecached)
      - Result muss gültiges JSON-Dict mit 'verdict' + 'confidence' sein
    """
    if not claim or not result:
        return
    verdict = result.get("verdict")
    confidence = result.get("confidence")
    if not verdict or verdict == "unverifiable":
        return
    if confidence is None or confidence < MIN_CONFIDENCE_FOR_CACHE:
        return

    norm = _normalize(claim)
    emb = _embed(claim)
    dv = get_data_version()
    _verdict_store[_schluessel(lang, norm)] = (time.time(), emb, result, dv)
    _enforce_size_limit()
    logger.info(
        f"verdict_cache: STORED [{lang}] {claim_kennung(claim)} "
        f"(verdict={verdict}, conf={confidence}, store_size={len(_verdict_store)})"
    )


def clear() -> None:
    """Vollständige Cache-Leerung (z.B. für Tests)."""
    _verdict_store.clear()


def stats() -> dict:
    """Cache-Stats für Diagnose."""
    now = time.time()
    valid = sum(1 for ts, *_ in _verdict_store.values()
                if now - ts <= DEFAULT_TTL)
    with_emb = sum(1 for _, emb, *_ in _verdict_store.values()
                   if emb is not None)
    return {
        "total": len(_verdict_store),
        "valid_unexpired": valid,
        "with_embedding": with_emb,
        "max_size": MAX_STORE_SIZE,
        "ttl_seconds": DEFAULT_TTL,
        "semantic_threshold": SEMANTIC_THRESHOLD,
    }
