"""Verdict-Post-Processing — die Override-Kaskade nach der LLM-Synthese.

Aus ``synthesizer.synthesize_results`` ausgelagert (verhaltens-erhaltend),
damit die Ausfuehrungs-Reihenfolge EXPLIZIT an einer Stelle steht und jeder
Override einzeln unit-testbar ist (ohne LLM-Call).

Reihenfolge (kritisch! mehrere Schritte muessen NACH dem Consistency-Check
laufen, sonst werden sie zurueckueberschrieben):
  1. STRUKTURELL-FALSCH-Override (+ Tier-1/Tier-2-Relevanz-Guards)
  2. Confidence-Cap fuer unverifiable
  3. Wikipedia-only + normativer Term -> mixed
  4. 4-Tier-Consistency-Check (Summary vs. Verdict)
  5. Factual-Content-Consistency (Superlativ / Rekord-Jahr / "ueber X" /
     Medical-Healing-Denial / Kompetenz-Urteil / Trend-"kaum")
  6. Consistency-Fix anwenden
  7. AMS/ILO-Dual-Methodik-Guard (NACH 6)
  8. Zaehlweisen-Guard (NACH den Vergleichsmustern O/P, die sonst eine
     Richtung setzen, die der Guard gleich wieder aufhebt)
  9. Wahlprognose-Guard / Politik-Tabu (NACH 6, finale Autoritaet)

Eingang: ``result`` (LLM-Output-Dict), ``source_results`` (gerankte Quellen),
``original_claim``. Mutiert ``result`` und gibt es zurueck.
"""

import datetime
import json
import logging
import os
import re

from services._meisten_satz import meisten_satz_offen
from services._satzgrenzen import teile_in_einheiten
from services._schreibweise import normalisiere, norm_terme
from services._zaehlweise import (
    claim_nennt_zaehlweise,
    namen_aus_text as zaehlweisen_aus_text,
)

logger = logging.getLogger("evidora")

# STRUKTURELL-Override im SCHATTENBETRIEB (4.11.2026). Audit vom 3.11.
# (Memo "Audit_STRUKTURELL_Markierung", Abschnitt 3): In 84 Live-Laeufen
# brauchte KEIN Mythos den Override — das Modell selbst lieferte 0 von 69 Mal
# true/mostly_true —, und alle 5 an diesem Tag beobachteten Feuerungen gingen
# gegen ein RICHTIGES Modell-Urteil ("Vaeter nehmen in Oesterreich selten
# Karenz": true @ 0,95 -> mostly_false). Ob ein richtiges true durchkam, hing
# am Anteil markierter Treffer, also daran, wie viele andere Quellen zufaellig
# antworteten. Gemessen waren nur die kanonischen Formulierungen; gebaut wurde
# der Override fuer schwierigere ("in seltenen Faellen ist X moeglich"). Den
# Bedarf DORT liefert der Schattenbetrieb: Der Override entscheidet weiter,
# schreibt die Entscheidung auf, aendert das Verdict aber nicht.
# "aktiv" stellt das alte Verhalten wieder her.
STRUKTURELL_OVERRIDE_MODUS = os.getenv("STRUKTURELL_OVERRIDE", "schatten")

# Protokoll OHNE Claim-Text: Die Datenschutzerklaerung sagt "Deine
# eingegebenen Behauptungen werden nicht geloggt" und "keine dauerhafte
# Speicherung". Aufgeschrieben wird nur, was uns gehoert — Datum, Modell-
# Urteil, Anteil, Entscheidung und die Themen der markierten Fakten. Im
# Unterordner, weil check_urls die Dateien direkt unter data/ als Fundorte
# einliest (siehe tools/check_urls.py, STAND_UNTERORDNER); data/ ist im
# Container ein rw-Mount und ueberlebt den Deploy, anders als das Log.
SCHATTEN_PROTOKOLL = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "data", "_wartung", "strukturell_schatten.jsonl",
)


def _schatten_eintrag(entscheidung: str, result: dict, markiert: int,
                      gesamt: int, themen: list) -> None:
    """Eine Zeile je Begegnung von Marker und true/mostly_true.

    Alle Entscheidungen, nicht nur "wuerde feuern" — erst die Tier-Spruenge
    zeigen, wie oft der Marker ueberhaupt auf ein positives Urteil trifft.
    Ein Schreibfehler darf keine Anfrage kosten.
    """
    zeile = {
        "datum": datetime.date.today().isoformat(),
        "modus": STRUKTURELL_OVERRIDE_MODUS,
        "entscheidung": entscheidung,
        "verdict": result.get("verdict"),
        "confidence": result.get("confidence"),
        "markiert": markiert,
        "treffer": gesamt,
        "themen": sorted(set(themen)),
    }
    try:
        os.makedirs(os.path.dirname(SCHATTEN_PROTOKOLL), exist_ok=True)
        with open(SCHATTEN_PROTOKOLL, "a", encoding="utf-8") as f:
            f.write(json.dumps(zeile, ensure_ascii=False) + "\n")
    except OSError as e:
        logger.warning(f"STRUKTURELL-Schattenprotokoll nicht geschrieben: {e}")


_COMPARISON_COUNTRIES = (
    "deutschland", "schweiz", "niederlande", "frankreich", "italien",
    "rumänien", "kroatien", "slowakei", "tschechien", "ungarn", "polen",
    "spanien", "schweden", "dänemark", "norwegen", "belgien", "österreich",
    "luxemburg", "portugal", "griechenland", "finnland", "irland",
    "bulgarien", "slowenien", "estland", "lettland", "litauen", "malta",
    "zypern",
)

# Muster M (QA50F, 2026-09-25): Die Summary deutet die Zahl DES CLAIMS um
# ("Die Behauptung von 'ueber 300' bezieht sich auf alle weiblichen Opfer,
# nicht nur auf Partnerschaftskontext") — und das Label sagt trotzdem
# ``true``. Dreimal hintereinander reproduziert, identische Summary: keine
# Varianz, sondern ein Label, das seiner eigenen Begruendung widerspricht.
# Der Dienst behauptet damit das Gegenteil dessen, was er erklaert.
_UMDEUTUNG_MUSTER = re.compile(
    r"behauptung[^.]{0,60}?\d[^.]{0,60}?"
    r"\b(?:bezieht sich|beziehen sich|meint|bezeichnet)\b"
    r"[^.]{0,220}?"
    # Der zweite Teil sagt, dass die Zahl fuer die behauptete Sache NICHT
    # stimmt. Live am 25.9. zweimal beobachtet, beide Male anders formuliert:
    # "… nicht nur auf Partnerschaftskontext" und "… ist aber fuer den
    # Partnerschaftskontext zu hoch angesetzt". Eine Wortform allein reicht
    # nicht — die Liste bleibt trotzdem klein, weil die
    # Bestaetigungs-Ausnahme unten den Schaden begrenzt.
    r"\b(?:nicht|zu hoch|zu niedrig|überschätzt|ueberschaetzt|unterschätzt|"
    r"unterschaetzt|übertrieben|uebertrieben|irreführend|irrefuehrend)\b"
)

# Sagt die Summary IRGENDWO ausdruecklich, dass die Behauptung zutrifft,
# ist die Umdeutung nur eine Praezisierung — dann nicht abwerten.
_BESTAETIGUNG_MUSTER = re.compile(
    r"\b(?:ist|sind)\s+(?:damit\s+|somit\s+|daher\s+|dennoch\s+|trotzdem\s+)?"
    r"(?:bestätigt|korrekt|richtig|zutreffend|wahr|belegt)\b"
    r"|\btrifft\s+(?:damit\s+|somit\s+)?zu\b"
)


# Die linke Wortgrenze ist noetig, nicht kosmetisch (12.10.2026): ohne sie
# lieferte "frauen WERDEN MEISTENS von ihren Partnern getötet" den Treffer
# "den meistens" — das "den" kam aus "werden". Dieselbe Falle bei "die
# Zahlen WERDEN GRÖSSTENTEILS bestätigt". Gefunden beim Zaehlweisen-Guard,
# der die Phrase fuer die CLAIM-Seite mitbenutzt; die drei aelteren
# Fundstellen lesen SUMMARIES und konnten denselben Fehlgriff machen.
_SUPERLATIVE_PHRASE = (
    r"(?<![a-zäöüß])"
    r"(?:(?:die|der|das|den)\s+"
    r"(?:höchste|niedrigste|geringste|größte|meiste\w*|stärkste)\w*"
    r"|spitzenreiter|an erster stelle|an der spitze|schlusslicht)"
)

# Adjektive für den Verneinungs-Zweig — muss dasselbe Adjektiv wie im
# Claim sein, damit "nicht die höchste" einen "niedrigste"-Claim nicht
# fälschlich als widerlegt markiert.
_SUPERLATIVE_ADJECTIVES = (
    "höchste", "niedrigste", "geringste", "größte", "meisten", "stärkste",
)

#: Superlativ-GEFORMTE Woerter, die keinen Rang auf einer messbaren
#: Groesse behaupten: Reihenfolge ("der erste Covid-Patient", "die
#: naechsten 100 Jahre") und Aktualitaet ("die aktuellste Studie", "der
#: juengste Ausbruch"). Im Korpus gemessen die haeufigste Gruppe
#: ueberhaupt — "ersten" allein 24x. ``_ATTR_STOPWORDS`` fuehrt die
#: Reihenfolge-Woerter aus demselben Grund.
#:
#: ⚠️ "juengste" und "aelteste" liegen auf verschiedenen Seiten: "der
#: juengste Ausbruch" ist zeitlich, "zu den aeltesten Deutschen" ist ein
#: echter Rang auf dem Alter. Im Korpus war jeder "juengste"-Treffer
#: zeitlich und jeder "aelteste" ein Rang — so gemessen, nicht geraten.
_SUPERLATIV_OHNE_RANG = (
    "erste", "zweite", "dritte", "vierte", "fuenfte", "fünfte",
    "letzte", "vorletzte", "naechste", "nächste", "uebernaechste",
    "übernächste", "neueste", "aktuellste", "juengste", "jüngste",
)

#: Superlativ am bestimmten Artikel — ueber die ORTHOGRAFIE, nicht ueber
#: eine Wortliste.
#:
#: ``_SUPERLATIVE_PHRASE`` kennt sechs Adjektive (hoechste, niedrigste,
#: geringste, groesste, meiste, staerkste). Gemessen an 11.032 echten
#: Claims trifft diese Liste 34 Claims — die allgemeine Form findet 61.
#: "laengste" fehlte, weshalb der Zaehlweisen-Guard Fluss-Claims NIE
#: gesehen hat (#287). Aufzaehlen von Formen ist die Schwachstelle
#: (#140/#141).
#:
#: ⚠️ Die naive Form ``[a-z]+ste[nrms]?`` ist VERSCHMUTZT und wurde
#: gemessen verworfen: Sie zieht 69 "Adjektive" an, die groesstenteils
#: Substantive auf -ste/-sten sind — Kosten, Polizisten, Immunsystem,
#: Briefkaesten, Proteste, Liste, Fenster, Westen, Kueste, Alster,
#: Zivilisten. Dieselbe Klasse wie "dina" in Kardinaele (#283).
#:
#: Was sie trennt, ist die deutsche GROSS-/Kleinschreibung: Das
#: Substantiv ist gross, das Adjektiv klein (#278). Deshalb laeuft diese
#: Regex auf dem ORIGINALTEXT — mit ``[a-zäöüß]`` statt ``\w``. Gemessen
#: ergibt das 27 neue Claims und NULL Substantiv-Fehltreffer.
#:
#: ⚠️ Mein erster Messlauf hat den Claim vorher kleingeschrieben und
#: damit genau dieses Signal zerstoert (#227).
#:
#: Die linke Wortgrenze ist Pflicht: Ohne sie kommt das "den" aus
#: "werden" ("frauen WERDEN MEISTENS") — der Fehler aus dem
#: Phrasings-Sweep in test_zaehlweise.
_SUPERLATIV_ORTHO = re.compile(
    r"(?<![A-Za-zÄÖÜäöüß])(?:[Dd]ie|[Dd]er|[Dd]as|[Dd]en)\s+"
    r"([a-zäöüß]+ste[nrms]?)(?![A-Za-zäöüß])")


def nennt_superlativ(text: str) -> str:
    """Der Superlativ am bestimmten Artikel, oder "".

    Arbeitet auf dem ORIGINALTEXT — die Gross-/Kleinschreibung IST das
    Unterscheidungsmerkmal.

    ⚠️ Bewusst OHNE Rueckfall fuer durchgehend grossgeschriebene
    Eingaben (gemessen 21 im Korpus), anders als die Komparativ-Pruefung
    in #278. Der Rueckfall war zuerst drin, und ein eigener Test hat ihn
    erledigt: Ohne Schreibung ist „DIE KOSTEN SIND ZU HOCH" ein
    Superlativ — der Rueckfall holt genau die Substantive zurueck, wegen
    derer diese Funktion existiert. Er ist auch unnoetig: Die sechs
    Woerter aus ``_SUPERLATIVE_PHRASE`` werden weiter auf der
    kleingeschriebenen Fassung geprueft, grossgeschriebene Eingaben
    verlieren also nichts gegenueber heute.
    """
    if not text:
        return ""
    for m in _SUPERLATIV_ORTHO.finditer(text):
        wort = m.group(1)
        if any(wort.startswith(r) for r in _SUPERLATIV_OHNE_RANG):
            continue
        return wort
    return ""


# AT-Bundesländer für den numerischen Entitäts-Vergleich (Pattern G) —
# QA50B #8 2026-07-12: "Kärnten höher als NÖ" wurde false@0.9, obwohl die
# Summary selbst "Kärnten 13,94 %, NÖ 12,57 %" nannte. Umlaut-Varianten,
# weil Claims/Summaries beide Schreibungen tragen.
_AT_BUNDESLAENDER = (
    "wien", "niederösterreich", "niederoesterreich", "oberösterreich",
    "oberoesterreich", "salzburg", "tirol", "vorarlberg", "kärnten",
    "kaernten", "steiermark", "burgenland",
)

# Negativ-Prädikate für den L2-Tier-2b-Skip (QA50B #48): Ein Claim, der
# ein NEGATIVES Prädikat VERNEINT ("so schlecht ist X gar nicht"), zeigt
# in dieselbe Richtung wie der Mythos-widerlegende STRUKTURELL-Marker —
# der Override würde ein korrektes true invertieren. Mythos-Claims
# verneinen dagegen neutrale/positive Fakten ("nicht menschengemacht"),
# die hier bewusst NICHT gelistet sind.
_NEGATIVE_PREDICATES = (
    "schlecht", "katastrophal", "unpünktlich", "unpuenktlich",
    "unzuverlässig", "unzuverlaessig", "marode", "kaputt", "gescheitert",
    "miserabel", "chaotisch", "überlastet", "ueberlastet",
)


# Generische Nicht-Entitäten für Pattern G2 (QA100 #44): großgeschriebene
# Wörter, die im Claim vorkommen, aber nie das VERGLICHENE Ding sind —
# Maßgrößen, Struktur-Substantive, Institutionen. Ohne diese Liste würde
# "Wien hat mehr Einwohner als Hamburg" die Maßgröße "Einwohner" als
# Vergleichs-Entität aufgreifen.
_G2_NON_ENTITIES = frozenset((
    "einwohner", "einwohnern", "prozent", "anteil", "anteile", "quote",
    "rate", "menschen", "personen", "leute", "zahl", "anzahl", "jahr",
    "jahre", "jahren", "millionen", "milliarden", "euro", "bevölkerung",
    "bevoelkerung", "eu", "europa", "union", "behauptung", "aussage",
    "daten", "statistik", "durchschnitt", "schnitt", "gesamt", "summe",
))

# Antonym-Paare in KOMPARATIV-Form für Pattern K (QA100 #24). Der
# Anti-Mythos-Claim "Dass X klimaschädlicher wäre als Y, ist Unsinn"
# ist genau dann WAHR, wenn die Summary X als klimaFREUNDLICHER als Y
# ausweist. Beide Richtungen werden geprüft; deutsche Komparative sind
# teils unregelmäßig (hoch→höher, gut→besser), deshalb explizite
# Formen statt Suffix-Arithmetik.
_ANTONYM_COMPARATIVES = (
    ("schädlicher", "freundlicher"),
    ("schaedlicher", "freundlicher"),
    ("gefährlicher", "sicherer"),
    ("gefaehrlicher", "sicherer"),
    ("schlechter", "besser"),
    ("teurer", "billiger"),
    ("teurer", "günstiger"),
    ("höher", "niedriger"),
    ("hoeher", "niedriger"),
    ("größer", "kleiner"),
    ("groesser", "kleiner"),
    ("schmutziger", "sauberer"),
    ("dreckiger", "sauberer"),
    ("langsamer", "schneller"),
)

# Funktionswörter auf -er, die kein Komparativ sind (Pattern K).
_K_COMPARATIVE_STOP = frozenset((
    "oder", "aber", "unter", "über", "ueber", "immer", "wieder", "eher",
    "hier", "dieser", "jeder", "unser", "euer", "einer", "keiner",
    "welcher", "solcher", "später", "spaeter", "vorher", "nachher",
))

# Umgangssprachliche Zurückweisungen, die einen Claim zum META-Claim
# machen ("P ist Unsinn" behauptet ¬P). Bewusst NUR starke, eindeutige
# Dismissals — "falsch"/"widerlegt" sind absichtlich NICHT dabei, weil
# sie auch in neutralen Referaten vorkommen.
_ANTI_MYTHOS_DISMISSALS = (
    "unsinn", "quatsch", "blödsinn", "bloedsinn", "humbug", "märchen",
    "maerchen", "schmarrn", "ein mythos", "eine mär", "eine maer",
    # QA50D #305 (2026-08-14): "Dass Zugfahren gefährlicher ist als
    # Autofahren, ist doch SCHWACHSINN" fiel durch — das Wort fehlte.
    # Live 6/6 falsch, obwohl die Summary ¬P sauber belegte.
    "schwachsinn", "unfug", "nonsens", "nonsense", "larifari",
    # Bewusst NICHT aufgenommen: "käse" und "topfen" — beide sind im
    # Deutschen/Österreichischen zugleich Lebensmittel und würden auf
    # Ernährungs-Claims feuern (der Cluster-B-Fakt zu Magertopfen ist
    # genau so ein Fall).
)


def _claim_negates_negative_predicate(claim_lower):
    """True bei Doppel-Verneinungs-Claims wie 'So schlecht ist die
    ÖBB-Pünktlichkeit gar nicht'. Die Negation muss ANS PRÄDIKAT
    GEBUNDEN sein (Review-Befund 2026-07-12: ein freies Fenster ließ
    'Die ÖBB ist schlecht, weil KEIN Zug pünktlich fährt' — also die
    BEHAUPTUNG des Negativ-Prädikats — den Override aushebeln). Zwei
    gebundene Formen: (a) Negation direkt vor dem Prädikat, (b)
    'so <Prädikat> … gar nicht' im selben Teilsatz (kein Komma-
    Übersprung)."""
    for pred in _NEGATIVE_PREDICATES:
        if re.search(
                r"\b(?:nicht|keineswegs|gar nicht)\s+"
                r"(?:so\s+|besonders\s+|wirklich\s+)?" + re.escape(pred),
                claim_lower):
            return True
        if re.search(
                r"\bso\s+" + re.escape(pred) +
                r"\b[^.,;!?]{0,60}?\b(?:gar nicht|nicht|keineswegs)\b",
                claim_lower):
            return True
    return False


def _claim_negates_superlative(claim_lower):
    """True, wenn der Claim seinen Superlativ selbst VERNEINT ('kriegt
    gar nicht die meisten Inserate'). Pattern A/E dürfen dann nicht
    confirm-true flippen: Summary bestätigt den Superlativ fürs
    Claim-Subjekt → der negierte Claim ist damit WIDERLEGT, das
    LLM-false ist korrekt (QA50B #19: false→true-Flip, 3× reproduziert)."""
    return bool(re.search(
        r"(?:gar nicht|nicht|keineswegs)\s+(?:die|der|das|den)\s+"
        r"(?:" + "|".join(_SUPERLATIVE_ADJECTIVES) + r")",
        claim_lower))


def _parse_de_number(raw, tail=""):
    """'9.197.213' / '11,7' / '1,9' + Mio/Mrd-Suffix im tail → float."""
    cleaned = raw.replace("\xa0", "").replace(" ", "").replace(".", "")
    cleaned = cleaned.replace(",", ".")
    try:
        val = float(cleaned)
    except ValueError:
        return None
    if re.match(r"\s*(?:mio\.?|millionen?)", tail):
        val *= 1_000_000
    elif re.match(r"\s*(?:mrd\.?|milliarden?)", tail):
        val *= 1_000_000_000
    return val


# Hier endet der Satzteil, zu dem eine Zahl gehört. Komma und Punkt IN einer
# Zahl ("13,9", "1.050") zählen nicht, deshalb der Leerraum dahinter. Mit "ae"
# und "ue", weil Muster P auf gefaltetem Text sucht.
_SATZTEIL_ENDE_RE = re.compile(
    r"[,.;](?=\s|$)|[():/–—]|\s-\s|\b(?:und|aber|sondern|w(?:ä|ae)hrend|sowie|"
    r"gegen(?:über|ueber)?|statt|als|wie|vor|hinter|nach|über|ueber|unter|"
    r"neben|bzw)\b")


def _traeger_folgt_im_satzteil(text, start, ende, stellen):
    """Die erste der ``stellen``, die im Satzteil der Zahl ``start``–``ende``
    HINTER ihr steht ('61 % entfallen auf Tirol') — None, wenn keine folgt
    oder schon davor eine steht ('in Tirol 61 %')."""
    anfang = max((m.end() for m in _SATZTEIL_ENDE_RE.finditer(text, 0, start)),
                 default=0)
    if any(anfang <= x < start for x in stellen):
        return None
    m = _SATZTEIL_ENDE_RE.search(text, ende)
    schluss = m.start() if m else len(text)
    return min((x for x in stellen if ende <= x < schluss), default=None)


# Zwischen Name und Zahl trennen nur Komma und Bindewort. "in Österreich laut
# Eurostat (2024: 2,9 %)" und "nach AMS-Methodik bei 7,0 %" gehören zusammen.
_NEUER_SATZTEIL_RE = re.compile(
    r",\s|\b(?:und|aber|sondern|während|sowie|gegen(?:über)?|statt|bzw)\b")

_REIHE_DAVOR_RE = re.compile(
    r"\d\s*(?:%|prozent)\s*(?:,|bzw\.?|und|oder)\s+$")
_REIHE_DANACH_RE = re.compile(
    r"\s*(?:%|prozent)\s*(?:,|bzw\.?|und|oder)\s+\d+(?:,\d+)?\s*(?:%|prozent)")


def _in_zahlenreihe(text, start, ende):
    """Folgen zwei Prozentzahlen direkt aufeinander ('55 % bzw. 61 %')? Dann
    sagt die Stellung zum Namen nicht, welche ihm gehört."""
    return bool(_REIHE_DAVOR_RE.search(text[:start])
                or _REIHE_DANACH_RE.match(text, ende))


def _prozent_davor(summary_norm, start):
    """Die Prozentzahl, die im selben Satzteil VOR der Stelle steht
    ('61 % dem eigenen Parlament'), sonst None.

    Live 2.1.2027: '55 % … der EU, aber 61 % dem eigenen Parlament und 59 %
    der eigenen Regierung' gab dem Parlament die 59 % der Regierung."""
    davor = re.split(r"[.;]", summary_norm[:start])[-1]
    zahlen = list(re.finditer(r"(\d{1,3}(?:,\d+)?)\s*%", davor))
    if not zahlen or _SATZTEIL_ENDE_RE.search(davor, zahlen[-1].end()):
        return None
    return _parse_de_number(zahlen[-1].group(1))


def _entity_percent_from_summary(entity, summary_norm, exclude=None,
                                 word_boundary=False, others=None,
                                 window_len=55):
    """Den EINDEUTIGEN Prozentwert, den die Summary der Entität
    zuschreibt ('kärnten 13,94 %').

    Live-Härtungen 2026-07-12: (1) ALLE Vorkommen scannen — das erste
    ist oft die wertlose Claim-Wiederholung ('… sagt, der Anteil in
    Kärnten sei höher …'); (2) pro Fenster nur der ERSTE Wert (nächste
    Attribution), Fenster endet an Satzgrenze und nächster Entität;
    (3) Verlaufsangaben 'von X % auf Y %' machen das Vorkommen
    mehrdeutig → skip (Review-Befund: historischer Wert drehte die
    Relation); (4) Werte über Vorkommen hinweg dürfen nur Rundungs-
    Varianten sein ('13,94' vs. '13,9', ±0,1 pp) — sonst None;
    (5) optional ``exclude``: Schwellen-Echo ('… also unter 10 %')
    zählt nicht als Entitäts-Wert; (6) die Schwelle einer Definition
    ('überlastet (>40 % des Einkommens)') ist kein Wert, und was danach
    kommt, gehört oft schon zum Nächsten — dann None (27.12.2026);
    (7) hinter Komma oder Bindewort gehört die Zahl nicht mehr zum Namen
    ('61 % dem Parlament | und 59 % der Regierung'), und in einer
    Zahlenreihe ('bei Tirol und Salzburg 59 % und 61 %') ist offen, wem sie
    gehört. Eine Zahl, die im Satzteil VOR dem Namen steht, ist nur
    Gegenprobe: Sie verwirft einen anderen Wert, liefert aber selbst keinen
    (2.1.2027).
    Kein Fix ist besser als ein falscher.

    QA100 2026-07-26 (Pattern G2): ``word_boundary`` erzwingt Wort-
    grenzen für generische Entitäten — ohne \\b würde 'strom' in
    'stromproduktion' matchen und den Wert der NACHBAR-Entität
    einsammeln. ``others`` überschreibt die Abschneide-Liste, damit
    G2 am jeweils anderen Vergleichs-Begriff kappt statt an
    Bundesländern. ``window_len``: das Default-Fenster von 55 Zeichen
    schnitt beim Live-Fall #44 ausgerechnet das '%' hinter '13,8' ab
    ("… stromproduktion 2024 bei 13,8 %") — G2 fährt deshalb 90, was
    gefahrlos ist, weil die Entitäts-Kappung davor greift."""
    vals = []
    davor = []
    _pat = (r"\b" + re.escape(entity) + r"\b" if word_boundary
            else re.escape(entity))
    _others = (tuple(others) if others is not None
               else _AT_BUNDESLAENDER + _COMPARISON_COUNTRIES)
    for m in re.finditer(_pat, summary_norm):
        zahl_davor = _prozent_davor(summary_norm, m.start())
        if zahl_davor is not None:
            davor.append(zahl_davor)
        window = summary_norm[m.end():m.end() + window_len]
        window = re.split(r"[.;]", window)[0]
        cut = len(window)
        for other in _others:
            if other == entity or other in entity or entity in other:
                continue
            if word_boundary:
                om = re.search(r"\b" + re.escape(other) + r"\b", window)
                pos = om.start() if om else -1
            else:
                pos = window.find(other)
            if 0 <= pos < cut:
                cut = pos
        window = window[:cut]
        if re.search(r"von\s+\d[\d,]*\s*%\s+auf\s+", window):
            continue
        v = None
        for pm in re.finditer(r"(\d{1,3}(?:,\d+)?)\s*%", window):
            # Schranken-Angaben ("liegt unter 15 %") sind KEINE
            # Punktwerte — Live-Variante #9 (2026-07-12): das zweite
            # Vorkommen trug "unter 15 %" und brach das Cluster.
            before = window[max(0, pm.start() - 22):pm.start()]
            if re.search(r"(?:unter|über|ueber|weniger als|mehr als|"
                         r"bis zu|maximal|mindestens|höchstens|"
                         r"hoechstens)\s*$", before):
                continue
            cand = _parse_de_number(pm.group(1))
            if cand is None:
                continue
            if (exclude is not None and exclude > 0
                    and abs(cand - exclude) / exclude <= 0.005):
                continue
            if _ist_definitionsschwelle(window, pm.start(), pm.end(1)):
                return None
            trenner = (_NEUER_SATZTEIL_RE if zahl_davor is None
                       else _SATZTEIL_ENDE_RE)
            if (trenner.search(window, 0, pm.start())
                    or _in_zahlenreihe(window, pm.start(), pm.end(1))):
                break
            v = cand
            break
        if v is None:
            continue
        vals.append(v)
    if not vals:
        return None
    ref = vals[0]
    return ref if all(abs(v - ref) <= 0.1 for v in vals + davor) else None


# Ein Name im Vergleich: ein Hauptwort ab vier Buchstaben oder ein Kürzel.
_G2_NAME_RE = re.compile(
    r"\b([A-ZÄÖÜ][\wäöüß-]{3,}|[A-ZÄÖÜ]{2,3}(?![\wäöüß-]))")


def _generic_comparison_pair(original_claim):
    """Die zwei verglichenen Entitäten eines Claims der Form
    '… <Komparativ> … als B' — für Pattern G2 (QA100 #44).

    Pattern G kannte nur Bundesländer und Länder; 'Windkraft liefert in
    Österreich mehr Strom als Photovoltaik' fiel deshalb durch, obwohl
    die Summary beide Werte nannte (13,8 % / 7,5 %). Deutsche Substantiv-
    Großschreibung ist hier das Extraktions-Signal:

    - B = erstes großgeschriebenes Wort NACH 'als'
    - A-Kandidaten = großgeschriebene Wörter DAVOR, ohne Geografie
      (die gehört Pattern G) und ohne Maßgrößen (``_G2_NON_ENTITIES``)
    - Kürzel (EU, ORF) halten nur ihren Platz frei: Als B gibt es kein
      Paar, und gerechnet wird mit ihnen nicht. Vorher rückte ein anderes
      Hauptwort nach, aus 'vertrauen der EU mehr als dem Parlament' wurde
      'Österreicher gegen Parlament' (live 2.1.2027).

    Gibt ``(a_kandidaten, b)`` zurück; die Eindeutigkeit von A entscheidet
    erst der Wert-Lookup in der Summary — genau ein Kandidat mit
    eindeutigem Wert, sonst kein Fix."""
    cm = re.search(
        r"\b(mehr|höher\w*|hoeher\w*|größer\w*|groesser\w*|weniger|"
        r"niedriger\w*|geringer\w*|kleiner\w*)\b", original_claim, re.I)
    if not cm:
        return None
    am = re.search(r"\bals\b", original_claim[cm.end():], re.I)
    if not am:
        return None
    head = original_claim[:cm.end() + am.start()]
    tail = original_claim[cm.end() + am.end():]
    bm = _G2_NAME_RE.search(tail)
    if not bm or len(bm.group(1)) < 4:
        return None
    b = bm.group(1).lower()
    geo = set(_AT_BUNDESLAENDER + _COMPARISON_COUNTRIES)
    if b in geo or b in _G2_NON_ENTITIES:
        return None
    cands = []
    for w in _G2_NAME_RE.findall(head):
        wl = w.lower()
        kuerzel = len(w) < 4  # auch "EU", obwohl sie als Geografie gilt
        if wl == b or (not kuerzel
                       and (wl in geo or wl in _G2_NON_ENTITIES)):
            continue
        if wl not in cands:
            cands.append(wl)
    if not cands:
        return None
    return cands, b


def _antimythos_flip(original_claim, claim_lower, summary_lower):
    """True, wenn ein Anti-Mythos-META-Claim ('Dass X klimaschädlicher
    wäre als Y, ist ja wohl Unsinn') von der Summary BESTÄTIGT wird,
    das Label aber false/mostly_false sagt (QA100 #24, 5/5).

    Der Claim behauptet ¬P. Die Summary hat P widerlegt, wenn sie das
    ANTONYM des Claim-Komparativs auf dasselbe Objekt anwendet
    ('klimafreundlicher als Kohle'). Drei Bedingungen, alle nötig:

    1. Umgangssprachliche Zurückweisung im Claim (``_ANTI_MYTHOS_DISMISSALS``)
    2. Komparativ '<adj>er als <B>' im eingebetteten Satz
    3. Die Summary widerlegt P — auf EINEM von zwei Wegen (Live-
       Verifikation 27.07.: das LLM formuliert dieselbe Sachlage
       abwechselnd so oder so, Fixtures hätten nur Weg A getroffen):

       A) Antonym-Komparativ, ans selbe B gebunden (60-Zeichen-Fenster),
          und der Claim-Komparativ kommt in der Summary NICHT vor
          ("Damit ist Kernkraft deutlich klimafreundlicher als Kohle")
       B) explizite Widerlegungs-Formel, die P ZITIERT — die Formel-
          Spanne enthält Claim-Komparativ UND Objekt, aber KEIN
          Dismissal-Token ("Die Behauptung, Kernkraft sei klima-
          schädlicher als Kohle, ist damit widerlegt")

    Weg B ist der Grund, warum K die 4-Tier-Schlussformel überstimmen
    DARF: die Formel bezieht sich auf die eingebettete Aussage, nicht
    auf den Meta-Claim. Das Dismissal-Verbot in der Spanne trennt
    sauber "der Mythos ist widerlegt" von "deine Zurückweisung ist
    widerlegt".

    Bedingung 2 ist zugleich der Schutz für die Gegenrichtung: ein Claim
    wie 'Dass Bio mehr Fläche braucht, ist doch längst widerlegt' hat
    keinen '<adj>er als'-Vergleich und wird nicht angefasst."""
    if not any(d in claim_lower for d in _ANTI_MYTHOS_DISMISSALS):
        return False
    if not re.search(
            r"\b(?:ist|sind|wär\w*|waer\w*|war\w*)\s+"
            # QA50D #305: das Gate erlaubte weder den UNBESTIMMTEN ARTIKEL
            # noch gängige Verstärker. Dadurch fiel sogar "ist EIN Schmarrn"
            # durch, obwohl "schmarrn" im Literal-Set steht — im Container
            # reproduziert (5 von 8 geprüften Formulierungen scheiterten).
            r"(?:ja\s+)?(?:wohl\s+|doch\s+|ein\s+|eine\s+|einer\s+|"
            r"der\s+|die\s+|das\s+|völliger\s+|voelliger\s+|"
            r"kompletter\s+|reiner\s+|reinster\s+|reinste\s+|blanker\s+|"
            r"totaler\s+|purer\s+|absoluter\s+|glatter\s+|grober\s+|"
            r"ausgemachter\s+|schierer\s+)*"
            r"(?:" + "|".join(_ANTI_MYTHOS_DISMISSALS) + r")", claim_lower):
        return False
    # Zwischen Komparativ und "als" darf ein Hilfsverb stehen
    # ("klimaschädlicher WÄRE als Kohle") — Live-Fall #24. Enges
    # 20-Zeichen-Fenster + Stoppliste, damit Funktionswörter auf -er
    # ("oder", "unter", "über") nicht als Komparativ durchgehen.
    claim_comp = obj = None
    for cm in re.finditer(r"\b([a-zäöüß]{4,}er)\b[^.,;]{0,20}?\bals\s+"
                          r"(?:die\s+|der\s+|das\s+|den\s+)?"
                          r"([a-zäöüß]{3,})", claim_lower):
        if cm.group(1) in _K_COMPARATIVE_STOP:
            continue
        claim_comp, obj = cm.group(1), cm.group(2)
        break
    if not claim_comp:
        return False

    # Weg B — die Summary widerlegt die ZITIERTE Aussage. Zuerst prüfen,
    # weil dieser Fall den Claim-Komparativ zwangsläufig enthält (er
    # steht im Zitat) und Weg A sonst blockieren würde.
    for fm in re.finditer(
            r"(?:die behauptung|die aussage|der vorwurf|die these|"
            r"die annahme)\b[^.]{0,200}?\b(?:widerlegt|falsch|"
            r"nicht haltbar|unzutreffend|nicht korrekt|unbegründet|"
            r"unbegruendet)\b", summary_lower):
        span = fm.group(0)
        if any(d in span for d in _ANTI_MYTHOS_DISMISSALS):
            continue  # widerlegt wird die ZURÜCKWEISUNG, nicht der Mythos
        # Dieselbe Falle in Negations-Form (Live-Gegenprobe 27.07.,
        # Claim #903): das LLM paraphrasiert die Zurückweisung statt sie
        # zu zitieren — "Die Behauptung, Kohle sei NICHT klimaschädlicher
        # als Kernkraft, ist damit widerlegt". Auch hier gilt die
        # Widerlegung dem Meta-Claim, nicht dem Mythos.
        if re.search(r"\b(?:nicht|keineswegs|kaum)\s+"
                     r"(?:so\s+|wirklich\s+|besonders\s+)?"
                     + re.escape(claim_comp), span):
            continue
        # Das Vergleichs-Objekt muss in der SUMMARY vorkommen, nicht
        # zwingend in der Formel-Spanne: Live-Variante 27.07. kollabierte
        # es zum Pronomen ("die Behauptung, SIE sei klimaschädlicher, ist
        # falsch") — der topische Anker steht dann im Satz davor
        # ("Kohle 820 g/kWh"). Die Trennung Mythos-vs-Zurückweisung
        # leisten ohnehin die beiden Guards oben.
        if claim_comp in span and obj in summary_lower:
            return True

    # Weg A — Antonym-Komparativ am selben Objekt.
    if claim_comp in summary_lower:
        return False
    for left, right in _ANTONYM_COMPARATIVES:
        for src, dst in ((left, right), (right, left)):
            if not claim_comp.endswith(src):
                continue
            antonyms = {claim_comp[:-len(src)] + dst, dst}
            for anto in antonyms:
                for am in re.finditer(r"\b" + re.escape(anto) + r"\b",
                                      summary_lower):
                    if obj in summary_lower[am.end():am.end() + 60]:
                        return True
    return False


# Schranken-Wörter: ein Wert, dem eines davon unmittelbar vorausgeht, ist
# eine SCHRANKE ("liegt unter 15 %"), kein Punktwert. Pattern H kennt das
# seit QA50B in _entity_percent_from_summary; Pattern E fehlte es (QA50D
# #316) — dort las E die "25" in "die Jugendarbeitslosigkeit (unter 25)"
# als bestätigenden Wert für die Schwelle "über 20".
_BOUND_PREFIX_RE = re.compile(
    r"(?:unter|über|ueber|weniger\s+als|mehr\s+als|bis\s+zu|maximal|"
    r"mindestens|höchstens|hoechstens|max\.?|min\.?)\s*[(\[]?\s*$")

# Alters-Qualifikator RECHTS der Zahl ("24 Jahre", "25-Jährige").
_AGE_SUFFIX_RE = re.compile(r"\s*-?\s*jährig|\s*-?\s*jaehrig|\s*jahre[ns]?\b")


def _is_bound_or_age(summary_lower, start, end):
    """True, wenn die Zahl an [start:end] keine Messgröße ist, sondern eine
    Schranke ("unter 25") oder eine Altersangabe ("15-24 Jahre").

    Beide Prüfungen existieren in Pattern H bereits; QA50D #316 zeigte, dass
    Pattern E — das VOR H läuft und denselben Claim-Typ beansprucht — ohne
    sie ein korrektes ``false`` mit 0.95 Konfidenz auf ``true`` invertiert.
    Live belegt in zwei Varianten: "die Jugendarbeitslosigkeit (unter 25)"
    (Schranke) und "nach ILO-Methodik 2025 bei 11,5 % (15-24 Jahre)" (Alter).
    """
    before = summary_lower[max(0, start - 24):start]
    if _BOUND_PREFIX_RE.search(before):
        return True
    return bool(_AGE_SUFFIX_RE.match(summary_lower[end:]))


# --- Zahlen, die nicht zur Frage gehoeren (27.12.2026) ----------------------
# Zwei Live-Faelle, in denen die Nachbearbeitung zwei Zahlen verglich, die
# nichts miteinander zu tun haben:
#
#   "9,1 % der Haushalte mit Wohnkosten ueberlastet (>40 % des Einkommens),
#   waehrend der EU-Schnitt bei 9,5 % lag": G2 las die 40 als Wert der
#   Wohnkosten und machte aus einem richtigen true ein false. Die 40 sagt nur,
#   ab wann jemand als ueberlastet zaehlt.
#
#   "Langzeitarbeitslose ueber 50 duerfen weiter dazuverdienen": E verglich
#   die 50 (Lebensjahre) mit "365 Tagen AMS-Bezug" und machte true daraus.
#   E allein zu reparieren genuegt nicht, H liest danach dieselbe 365.
#   Ebenso rechnet Muster P mit der 40 weiter, wenn G schweigt.
#
# Im Zweifel gilt eine Zahl als fremd: Dann bleibt das Urteil des Modells.

# Schwelle einer Definition, am Zeichen oder Wort davor erkannt. "->" ist ein
# Pfeil, und in "9,1 % < 9,5 %" stehen zwei Messwerte, keine Definition.
_DEFINITION_DAVOR_RE = re.compile(
    r"(?:(?:^|[^\s\d%=–-])\s*[<>≤≥]=?"
    r"|\b(?:ab|wenigstens|zumindest|(?:ober|unter)halb\s+von|"
    r"(?:schwelle|grenze)\s*(?::|von|bei)|"
    r"(?:höher|hoeher|größer|groesser|niedriger|kleiner|geringer)\s+als))"
    r"\s*(?:(?:rund|etwa|circa|ca\.?)\s*)?$")
# ... oder an dem, was folgt: "40 % oder mehr", "die 40-%-Schwelle", "wenn
# die Wohnkosten 40 % des Einkommens uebersteigen". Das Verb zaehlt nur am
# Satzende: In "24 % ueberschreitet den Grenzwert" ist die 24 der Messwert.
_DEFINITION_DAHINTER_RE = re.compile(
    r"[\s-]*(?:%|prozent)?(?:"
    r"\s*(?:oder|und)\s+(?:mehr|darüber|darueber|weniger|darunter)\b"
    r"|[\s-]*(?:schwelle|hürde|huerde|marke)\b"
    r"|[^.,;()\d]{0,40}?\b(?:ü|ue)ber(?:steig|schreit)\w*\s*(?:[.,;)]|$))")


def _ist_definitionsschwelle(text_lower, start, end):
    """True, wenn die Zahl an [start:end] eine Grenze festlegt (">40 %",
    "ab 50 %"), statt einen Messwert zu nennen."""
    return bool(
        _DEFINITION_DAVOR_RE.search(text_lower[max(0, start - 28):start])
        or _DEFINITION_DAHINTER_RE.match(text_lower[end:end + 70]))


# Eine Mindest- oder Hoechstgrenze ist ebenfalls kein Messwert (28.12.2026).
# "Personen mit mindestens 50 % Behinderung duerfen dazuverdienen": Pattern H
# las die 50 als Wert, sah sie unter der Schwelle und machte aus "Wer mehr als
# 70 Prozent Behinderung hat, darf dazuverdienen" (richtig) ein false.
# E kennt die Woerter seit QA50D (_BOUND_PREFIX_RE), H kannte sie nur, wenn
# der Claim einen Ort nennt.
#
# Auch in der "passenden" Richtung zaehlt die Grenze nicht: "ueber 30 Prozent
# reichen" wird durch "mindestens 50 %" nicht bestaetigt, und "unter 3 Prozent
# fliegt eine Partei aus dem Nationalrat" durch "mindestens 4 %" nicht
# widerlegt. "unter" und "ueber" fehlen mit Absicht, sie stehen meist vor
# einem gerundeten Messwert ("ueber 9 Millionen Einwohner").
_GRENZWERT_DAVOR_RE = re.compile(
    r"\b(?:mindestens|min\.?|höchstens|hoechstens|maximal|max\.?|bis\s+zu)"
    r"\s*[(\[]?\s*(?:(?:rund|etwa|circa|ca\.?)\s*)?$")


def _ist_grenzwert(text_lower, start, end):
    """True, wenn die Zahl an [start:end] eine Grenze ist: die Schwelle einer
    Definition oder eine Mindest- bzw. Hoechstangabe ("mindestens 50 %")."""
    return bool(
        _GRENZWERT_DAVOR_RE.search(text_lower[max(0, start - 28):start])
        or _ist_definitionsschwelle(text_lower, start, end))


# Auch zusammengesetzt ("Krankenstandstage", "35-Stunden-Woche"), als Adjektiv
# ("365-taegig") und am unteren Ende einer Spanne ("40 bis 74 Jahre").
# "taeglich" und "jaehrlich" sind keine Einheit, sondern "pro Tag".
_ZEITEINHEIT_RE = re.compile(
    r"(?:\s*(?:–|-|bis|und)\s*\d[\d.]*(?:,\d+)?)?[\s-]*[a-zäöüß-]*?(?:"
    r"(tag|woche|monat|jahr|stunde|minute|sekunde)(?:e[ns]?|[ns])?"
    r"|(täg|wöch|monat|jähr|stünd|minüt)ig\w*)\b")
_ZEIT_STAMM = {"täg": "tag", "wöch": "woche", "jähr": "jahr",
               "stünd": "stunde", "minüt": "minute"}

# Misst der Claim selbst eine Zeit ("Lebenserwartung ueber 80",
# "Krankenstandstage ... ueber 15"), fehlt der Schwelle nur das Wort dafuer.
_CLAIM_MISST_ZEIT_RE = re.compile(
    r"dauer|lebenserwartung|alter\b|frist(?:en)?\b"
    r"|(?:warte|arbeits|fahr|lauf|liefer|reise|bildschirm)zeit"
    r"|\w{3}(?:tage|wochen|monate|jahre|stunden|minuten)n?\b")


def _zeiteinheit(text_lower, end):
    """Die Zeiteinheit direkt hinter der Zahl, die an ``end`` endet
    ("tag", "jahr" ...), sonst ``None``."""
    m = _ZEITEINHEIT_RE.match(text_lower, end)
    if not m:
        return None
    return m.group(1) or _ZEIT_STAMM.get(m.group(2), m.group(2))


def _andere_zeiteinheit(claim_lower, claim_ende, summary_lower, ende):
    """True, wenn die Summary-Zahl eine Zeitspanne ist ("365 Tage") und die
    Schwelle des Claims, die an ``claim_ende`` endet, etwas anderes misst.

    Umgerechnet wird nicht: "ueber 50 Tage" gegen "12 Wochen" schweigt."""
    einheit = _zeiteinheit(summary_lower, ende)
    if einheit is None:
        return False
    gefragt = _zeiteinheit(claim_lower, claim_ende)
    if gefragt:
        return gefragt != einheit
    return bool(_SCHWELLE_ZAEHLT_RE.match(claim_lower, claim_ende)
                or not _CLAIM_MISST_ZEIT_RE.search(claim_lower))


# "Frauen ueber 50" nennt eine Altersgruppe, keinen Messwert. Keine Zahl der
# Summary kann das bestaetigen, auch nicht "551,10 Euro". Die Liste muss nicht
# vollstaendig sein: Fehlt ein Wort, bleiben die Pruefungen der Einheit.
_PERSONEN_DAVOR_RE = re.compile(
    r"(?:\b(?:alle|jede[rn]?|wer|leuten?|alter(?:\s+von)?|"
    r"mann|männern?|maennern?|vätern?|müttern?|eltern|senior(?:en)?)"
    r"|(?:frau(?:en)?|mensch(?:en)?|person(?:en)?|kind(?:er)?n?|"
    r"mädchen|buben|burschen|jugendliche[nr]?|erwachsene[nr]?|"
    r"arbeitslose[nr]?|beschäftigte[nr]?|angestellte[nr]?|versicherte[nr]?|"
    r"arbeitnehmern?|mitarbeitern?|pensionist(?:en)?|rentnern?|"
    r"patient(?:en)?|bürgern?|österreichern?|ausländern?|migrant(?:en)?|"
    r"wählern?|lenkern?|autofahrern?|schülern?|lehrern?|[:*_\w]innen))\s+$")


def schwelle_ist_alter(claim_lower, start, end):
    """Ist "ueber 50" an [start:end] eine Altersangabe ("Arbeitslose ueber
    50", "ueber 50-Jaehrige") statt einer Schwelle?"""
    dahinter = claim_lower[end:]
    if re.match(r"\s*-?\s*j(?:ä|ae)hrig", dahinter):
        return True
    zahl = re.search(r"(?<![\d.,])\d{1,3}$", claim_lower[start:end])
    if not zahl or int(zahl.group()) > 110:
        return False
    if (re.match(r"\s*(?:%|prozent|€|\$|euro|mio|mrd|million|milliard)",
                 dahinter)
            or _zeiteinheit(claim_lower, end) not in (None, "jahr")):
        return False
    return bool(_PERSONEN_DAVOR_RE.search(
        claim_lower[max(0, start - 60):start]))


def _claim_entities(claim_lower):
    """Die im Claim genannten bekannten Entitäten (Bundesländer/Länder),
    ohne Teil-Treffer ('österreich' ⊂ 'niederösterreich')."""
    ents = [e for e in (_AT_BUNDESLAENDER + _COMPARISON_COUNTRIES)
            if e in claim_lower]
    return {e for e in ents if not any(e != o and e in o for o in ents)}


def _nearest_entity_before(summary_lower, pos):
    """Die zuletzt genannte bekannte Entität vor Position ``pos`` im
    selben Satz — also diejenige, der die dort folgende Zahl
    zugeschrieben ist. None, wenn keine im Fenster steht.

    Satzgrenze per ``(?<!\\d)\\.\\s`` — der Punkt in '9.197.213' darf das
    Fenster NICHT abschneiden (bekannte Tausenderpunkt-Falle)."""
    back = summary_lower[max(0, pos - 110):pos]
    back = re.split(r"(?<!\d)\.\s|;", back)[-1]
    best, best_pos = None, -1
    for e in (_AT_BUNDESLAENDER + _COMPARISON_COUNTRIES):
        p = back.rfind(e)
        if p > best_pos:
            best, best_pos = e, p
    return best


def _value_attributed_elsewhere(summary_lower, pos, claim_ents):
    """True, wenn die Zahl an ``pos`` erkennbar einer ANDEREN Entität als
    dem Claim-Subjekt zugeschrieben ist (QA100, Pattern E).

    Ohne diese Prüfung bestätigte Pattern E einen Claim über Österreich
    mit dem Wert Griechenlands: 'Die Schuldenquote lag 2024 bei 81,8 %,
    in Griechenland dagegen bei 158,2 %' bestätigte 'AT über 100 %'.
    Kennt der Claim keine Entität, bleibt alles wie bisher — es gibt dann
    nichts, wogegen man attribuieren könnte."""
    if not claim_ents:
        return False
    near = _nearest_entity_before(summary_lower, pos)
    if near is None:
        return False
    return not any(near == c or near in c or c in near for c in claim_ents)


def _wert_gehoert_folgendem_land(summary_lower, start, ende, claim_ents):
    """True, wenn im Satzteil der Zahl ein ANDERES Land dahinter steht.

    '55 % entfallen auf Kärnten, 61 % auf Tirol' bestätigte 'Kärnten über
    57 %': Das zuletzt davor genannte Land ist Kärnten (2.1.2027).

    Ebenso True in einer Zahlenreihe ('55 % bzw. 61 % vertrauen Kärnten
    bzw. Tirol'): Wem die Zahl gehört, ist dann offen."""
    if not claim_ents:
        return False
    if _in_zahlenreihe(summary_lower, start, ende):
        return True
    laender = {m.start(): e for e in (_AT_BUNDESLAENDER + _COMPARISON_COUNTRIES)
               for m in re.finditer(re.escape(e), summary_lower)}
    stelle = _traeger_folgt_im_satzteil(summary_lower, start, ende, laender)
    return stelle is not None and not any(
        laender[stelle] in c or c in laender[stelle] for c in claim_ents)


# --- Verneinte Schwelle (26.12.2026) ---------------------------------------
# "Die Inflation liegt NICHT ueber 10 Prozent" behauptet hoechstens 10. Bis
# dahin wusste das nur Pattern H. E, F und Muster N lasen dieselbe Schwelle
# ohne ihre Verneinung und stellten richtige Urteile auf den Kopf: F machte
# aus "3,6 %, deutlich unter 10 %" + true ein false, E aus "12,4 %" + false
# ein true, und N lag bei jedem Label daneben. Gefunden in der Messung der
# Feldreihenfolge.
#
# Die Verneinung muss an die Schwelle GEBUNDEN sein: direkt davor, hoechstens
# durch ein bis zwei Woerter dieser Liste getrennt ("nicht bei ueber 10",
# "nicht mehr auf ueber 10"). Ein freies Fenster waere falsch: "Die Inflation,
# die nicht ueberraschend kam, liegt ueber 10 %" verneint die Schwelle nicht.
# "nur", "selten" und "ganz" fehlen mit Absicht: "nicht nur ueber 10" und
# "nicht selten ueber 10" bejahen die Schwelle, "nicht ganz" ist Umgangston
# fuer "knapp darunter".
_SCHWELLE_VERNEINT_RE = re.compile(
    r"\b(?:nicht|nie|niemals|keineswegs|keinesfalls)\s+"
    r"(?:(?:bei|auf|zu|mit|in|mehr|wirklich|tatsächlich|einmal|mal|"
    r"aktuell|derzeit)\s+){0,2}$")


def schwelle_verneint(claim_lower, start):
    """Ist die Schwelle, die an Position ``start`` beginnt ("über 10"),
    durch eine gebundene Verneinung davor umgekehrt?"""
    return bool(_SCHWELLE_VERNEINT_RE.search(
        claim_lower[max(0, start - 50):start]))


# --- Muster S: "ist damit korrekt" gegen die eigenen Zahlen (26.12.2026) ---
# "Die Inflation in Italien liegt nicht unter 10 Prozent" -> true@0.85, und
# die Summary schreibt: "bei 1,7 % und 1,53 %, also deutlich unter 10 %. Die
# Behauptung, sie liege nicht unter 10 %, ist damit korrekt." Das Modell
# stolpert ueber die Verneinung; live bekamen 2 von 5 solcher Claims true.
#
# Pattern H rechnet hier absichtlich nicht: Ein einzelner ungebundener Wert
# darf eine ausdrueckliche Schlussformel nicht ueberstimmen. S lockert diese
# Sperre nicht, sondern verlangt mehr: Der Text muss die Gegenseite SELBST in
# Worten nennen ("unter 10 %"), und alle seine Prozentwerte muessen dort
# liegen. Dann widerspricht die Schlussformel dem eigenen Text.
#
# Nur in Richtung false. Umgekehrt ("... ist damit falsch", Zahlen passen)
# kann ein zweiter Teil des Claims die Behauptung zu Fall gebracht haben.
# Nur Prozent, weil dort die Einheit die Werte erkennbar macht; Anzahlen
# rechnet Muster N.
_S_PROZENT = r"(\d{1,3}(?:,\d+)?)[\s-]*(?:%|prozent(?!punkt))"
_S_CLAIM_SCHWELLE_RE = re.compile(
    r"\b(unter|weniger\s+als|höchstens|hoechstens|"
    r"über|ueber|mehr\s+als|mindestens)\s+" + _S_PROZENT)
_S_TEXT_SEITE_RE = re.compile(
    r"\b(unter|unterhalb|weniger\s+als|über|ueber|oberhalb|mehr\s+als)\s+"
    r"(?:(?:von|der|den|die)\s+)?(?:(?:marke|schwelle|grenze)\s+(?:von\s+)?)?"
    + _S_PROZENT)
_S_WERT_RE = re.compile(
    r"(?<![\d.,])(?:(\d{1,3}(?:,\d+)?)\s*(?:–|-|bis)\s*)?" + _S_PROZENT)
_S_OBEN = ("über", "ueber", "mehr", "mindestens", "oberhalb")
_S_VERNEINUNG_RE = re.compile(
    r"\b(?:nicht|nichts|kein\w*|nie|niemals|weder|kaum)\b")
# Weist der Claim die Aussage selbst zurueck ("..., ist Unsinn"), dreht sich
# ihr Sinn noch einmal um. Dann schweigt S.
_S_ZURUECKWEISUNG_RE = re.compile(
    r"\b(?:stimmt|falsch|gelogen|lüge|luege|irrtum|gerücht|geruecht|"
    r"widerlegt)\b|" + "|".join(map(re.escape, _ANTI_MYTHOS_DISMISSALS)))
_S_VERGLEICHSRAEUME = (
    "eu-schnitt", "eu-durchschnitt", "eu-mittel", "eu-weit", "eurozone",
    "euroraum", "oecd-schnitt", "oecd-durchschnitt")


def korrekt_satz_gegen_schwelle(claim_lower, summary_lower):
    """Widerlegen Worte UND Zahlen der Summary eine verneinte
    Prozent-Schwelle des Claims? Aufzurufen, wenn die Schlussformel der
    Summary den Claim bestaetigt.

    Rueckgabe ``(seite, schwelle, werte)`` mit ``seite`` "unter"/"über" oder
    ``None``. Im Zweifel ``None``: Kein Fix ist besser als ein falscher.
    """
    if "?" in claim_lower or _S_ZURUECKWEISUNG_RE.search(claim_lower):
        return None
    if len(_S_VERNEINUNG_RE.findall(claim_lower)) != 1:
        return None                                    # doppelte Verneinung
    schwellen = list(_S_CLAIM_SCHWELLE_RE.finditer(claim_lower))
    if len(schwellen) != 1 or not schwelle_verneint(claim_lower,
                                                    schwellen[0].start()):
        return None
    schwelle = _parse_de_number(schwellen[0].group(2))
    if not schwelle:
        return None
    # "nicht unter 10" ist widerlegt, wenn der Text "unter 10" belegt.
    gegen_oben = schwellen[0].group(1).startswith(_S_OBEN)

    raeume = _AT_BUNDESLAENDER + _COMPARISON_COUNTRIES + _S_VERGLEICHSRAEUME
    if any(r in summary_lower and r not in claim_lower for r in raeume):
        return None                                    # fremde Werte im Text

    seiten = {m.group(1).startswith(_S_OBEN)
              for m in _S_TEXT_SEITE_RE.finditer(summary_lower)
              if _parse_de_number(m.group(2)) == schwelle
              and not schwelle_verneint(summary_lower, m.start())}
    if seiten != {gegen_oben}:
        return None

    werte = []
    for m in _S_WERT_RE.finditer(summary_lower):
        schranke = _is_bound_or_age(summary_lower, m.start(), m.end())
        for roh in filter(None, m.groups()):
            wert = _parse_de_number(roh)
            if wert == schwelle:
                continue                               # Echo der Schwelle
            if (wert > schwelle) != gegen_oben:
                return None                            # Wert stuetzt den Claim
            if not schranke:
                werte.append(wert)
    if not werte:
        return None
    return ("über" if gegen_oben else "unter"), schwelle, werte


# --- Muster N: Schwellen-Claim gegen die zugeschriebene Zahl (QA50F) -------
# "In Deutschland sterben jedes Jahr ueber 300 Frauen durch ihren Partner"
# -> true@0.9, waehrend die Summary selbst 133 fuer den Partnerschaftskontext
# nennt. Muster M (Umdeutung) fing zwei von drei Formulierungen; die dritte
# stellte die Umdeutung rein sachlich fest ("wobei 133 davon im
# Partnerschaftskontext lagen") und trug kein Widerlegungs-Signal. Eine
# Wortliste holt diese Vielfalt nicht ein — also rechnen statt lesen, wie in
# den Mustern G bis J.

# Funktionswoerter, die als Claim-Anker nichts taugen.
_N_STOPP = frozenset({
    "jedes", "jeder", "jede", "durch", "ihren", "ihrer", "ihrem", "eines",
    "einer", "einem", "nicht", "mehr", "sind", "haben", "werden", "wurde",
    "wurden", "sowie", "gegen", "unter", "ueber", "zwischen", "insgesamt",
    "etwa", "rund", "circa", "knapp", "davon", "dabei", "wobei", "damit",
    "diese", "dieser", "dieses", "welche", "welcher", "seit", "nach", "beim",
})

_N_SCHWELLE_RE = re.compile(
    r"\b(über|ueber|mehr\s+als|mindestens|unter|weniger\s+als|höchstens|"
    r"hoechstens)\s+([\d][\d.]*(?:,\d+)?)"
)
_N_ZAHL_RE = re.compile(r"\b(\d[\d.]*(?:,\d+)?)\b")

# Zeitangaben sind keine Messwerte (26.12.2026). "laut Eurostat (2026-10) bei
# 4,1 %" lieferte N die 10, und aus einem richtigen false zu "Arbeitslosen-
# quote ueber 5 Prozent" wurde live ein true. Nackte Jahreszahlen waren schon
# ausgenommen, ihre Nachbarn nicht: Im Archiv las N ebenso "2025/26" als 26,
# "1. Januar 2025" als 1 und "1.1.2026" als 112026. Die Pattern E und H lasen
# dieselben Stellen, dazu die 1 aus "Q1 2026"; alle drei benutzen jetzt diese
# Regel.
# "2025/2323" (Nummer einer EU-Verordnung) ist mit Absicht kein Treffer.
#
# In N und H wird eine Zeitangabe nicht uebersprungen: Sie ist nie der
# gesuchte Wert, kann das Muster aber weiter zum Schweigen bringen. Damit
# feuern beide nur seltener als vorher, nie oefter. Beim Ueberspringen wurde N
# im Replay neu aktiv und las bei "Mammographie wird Frauen unter 50 nicht
# empfohlen" die 40 aus "Frauen von 40 bis 74 Jahren": 5 von 7 richtigen
# Urteilen wurden falsch. H tat an denselben Texten dasselbe, sobald die
# Schwelle bei 35 lag. E kennt nur eine Richtung (false -> true); dort heisst
# Ueberspringen ohnehin seltener feuern.
_ZEITANGABE_RE = re.compile(
    r"(?<![\d.,])(?:"
    r"(?:19|20)\d\d[-–/]\d\d(?:-\d\d)?"               # 2026-10(-05), 2025/26
    r"|\d{1,2}/(?:19|20)\d\d"                         # 10/2026
    r"|\d{1,2}\.\s?\d{1,2}\.\s?(?:19|20)\d\d"         # 1.1.2026, 1. 1. 2026
    r"|\d{1,2}\.\d{1,2}\.(?:\d\d)?"                   # 31.12., 31.12.26
    r"|(?:\d{1,2}\.\s?(?:bis|und|–|-)\s?)?\d{1,2}\.\s?"
    r"(?:jänner|jaenner|januar|feber|februar|märz|maerz|april|mai|juni|juli|"
    r"august|september|oktober|november|dezember|quartal|halbjahr)\b"
    r")(?![.,]?\d)"
    r"|\b(?:kw|kalenderwochen?)\s?\d{1,2}\b(?:[/ ](?:19|20)\d\d\b)?"
    r"|\b(?:(?:19|20)\d\d[-–/ ]?)?q[1-4]\b"            # 2026Q1, 2026-Q1, Q1 ...
    r"(?:[-–/ ](?:19|20)\d\d\b)?"                      # ... 2026
    r"|\b\d{1,2}\.(?:\s?(?:bis|und|–|-|/)\s?\d{1,2}\.)?\s?"
    r"(?:jahrhunderts?|jh)\b")


def _zeitangaben(summary_lower):
    """Die Bereiche ``(start, ende)`` aller Zeitangaben im Text."""
    return [z.span() for z in _ZEITANGABE_RE.finditer(summary_lower)]


def _in_zeitangabe(zeitangaben, start, end):
    """True, wenn die Zahl an [start:end] Teil einer Zeitangabe ist."""
    return any(von < end and start < bis for von, bis in zeitangaben)


# --- Bedingung statt Messwert (28.12.2026) ----------------------------------
# "Schon bei mehr als 60 Dezibel ist Gehoerschutz Pflicht" -> das Modell sagt
# richtig false ("erst ab 80 dB(A)"), Pattern E rechnet 80 > 60 und macht true
# daraus. Live 3 von 3, im Nachspiel bei 6 von 10 Regeln.
#
# Der Vergleich beantwortet dort die falsche Frage. In "Die Inflation liegt
# ueber 10 %" ist die 10 mit dem Messwert zu vergleichen. In einer Regel steht
# sie in der BEDINGUNG, und die Zahl im Text ist die Grenze der Regel: Die
# Aussage stimmt, wenn die Grenze UNTER der 60 liegt, also genau umgekehrt.
# E, H und N schweigen dann, und es bleibt das Urteil des Modells.
#
# Erkannt wird die Bedingung an ihrem Platz im Satz, nicht am Thema:
#   "Wer weniger als 800 Euro verdient, ..."            Nebensatz
#   "Kinder, die mehr als 100.000 Euro erben, ..."      Nebensatz
#   "Bei mehr als 60 Dezibel ist ..."                   vor dem Verb
#   "Parteien mit mehr als 2 Prozent ziehen ..."        vor dem Verb
#   "Man muss Drohnen mit mehr als 100 Gramm ..."       Vorschrift + "mit"
#   "Erwachsene duerfen weniger als 15 Gramm ..."       Erlaubnis nach unten
#   "Mehr als 50 Gramm sind verboten"                   Masseinheit + Verbot
# Keine Bedingung und weiter gerechnet:
#   "Mehr als 10 Prozent gelten als armutsgefaehrdet"   die Menge selbst
#   "Bei mehr als 30 Prozent der Unfaelle ist ..."      ein Anteil
#   "Patienten muessen ueber 30 Tage warten"            hinter dem Verb
#   "Mit ueber 4 Prozent liegt Oesterreich ..."         ein Land hat den Wert
_NEBENSATZ_DAVOR_RE = re.compile(
    r"(?:^|[,;:–]\s*|\b(?:schon|auch|nur|erst|dass|bereits|selbst)\s+)"
    r"(?:wer|wen|wem|wenn|falls|sobald)\b[^,;!?]*$")
# Relativsatz: Mehrzahl ("Kinder, die ... erben,") oder "ein Kind, das ...,".
_RELATIV_DAVOR_RE = re.compile(r",\s*(?:die|der|das|welche[rs]?)\s[^,;!?]*$")
_RELATIV_MEHRZAHL_RE = re.compile(r"[^,;!?]*\b(?:\w{2,}n|sind)\s*,")
_UNBESTIMMT_RE = re.compile(r"^\W*(?:schon\s+|auch\s+)?(?:ein|eine|jede[rs]?)\b")

_VERB_RE = re.compile(
    r"\b(?:ist|sind|wird|werden|hat|haben|muss|müssen|darf|dürfen|kann|können|"
    r"soll|sollen|sollte|sollten|braucht|brauchen|benötigt|benötigen|gilt|"
    r"gelten|zählt|zählen|bekommt|bekommen|kriegt|kriegen|erhält|erhalten|"
    r"zahlt|zahlen|kostet|kosten|liegt|liegen|beträgt|betragen|gibt|lebt|"
    r"leben|stirbt|sterben|verdient|verdienen|arbeitet|arbeiten|zieht|ziehen|"
    r"kommt|kommen|schafft|schaffen|verliert|verlieren|fällt|fallen|fliegt|"
    r"fliegen|scheitert|scheitern|reicht|reichen|genügt|genügen|verstößt|"
    r"verstoßen|steigt|steigen|sinkt|sinken|steht|stehen|macht|machen|"
    r"wirkt|wirken|droht|drohen|führt|führen|geht|gehen|spricht|sprechen|"
    r"wartet|warten|fehlt|fehlen|besucht|besuchen|nutzt|nutzen|verletzt|"
    r"verletzen|überschreitet|überschreiten|erfüllt|erfüllen|gehört|gehören|"
    r"bedeutet|bedeuten|schadet|schaden|erkrankt|erkranken)\b")
# Vergangenes ist keine Regel: "Mit ueber 53 Prozent wurde X gewaehlt".
_VERGANGEN_RE = re.compile(
    r"\b(?:war|waren|wurden?|hatten?|gab|lag|lagen|starb|starben|stieg|stiegen|"
    r"sank|sanken|fiel|fielen|kam|kamen|gewann|gewannen|musste|mussten|durften?|"
    r"konnten?|worden|gewesen)\b")
# "Mit ueber 10 Prozent liegt die Inflation ...": Der Wert gehoert dem Subjekt.
_WERT_DES_SUBJEKTS_RE = re.compile(
    r"\b(?:liegt|liegen|steht|stehen|erreicht|erreichen)\b"
    r"|\b(?:ist|sind|hat|haben)\s+(?:die|der|das)\s"
    r"|\brechne(?:n|t)?\b")
_VORSCHRIFT_RE = re.compile(
    r"\b(?:man|muss|müssen|darf|dürfen|gilt|gelten|\w*pflicht|verpflicht\w*|"
    r"vorgeschrieben|vorschrift|verboten|untersagt|erlaubt|(?:un)?zulässig|"
    r"(?:il)?legal|strafbar|strafe|steuerfrei|steuerpflichtig|anspruch|"
    r"berechtigt|befreit)\b")
_VERBOT_RE = re.compile(
    r"\b(?:ist|sind|wären?|bleib(?:t|en))\b[^,;]*\b(?:verboten|untersagt|erlaubt|"
    r"(?:un)?zulässig|(?:il)?legal|strafbar|steuerfrei|steuerpflichtig|pflicht)\b")
_MASSEINHEIT_RE = re.compile(
    r"[\s-]*(?:€|euro|cent|%|prozent|promille|gramm|g|mg|kg|kilo\w*|tonnen?|liter|"
    r"ml|milliliter|km/h|kmh|stundenkilometer|dezibel|db|grad|meter|m|cm|"
    r"zentimeter|mm|millimeter|km|kilometer|watt|kw|kwh|stunden?|minuten?)\b")
_ANTEIL_RE = re.compile(
    r"\s*(?:%|prozent)\s+(?:der|des|aller|von|unserer|dieser|seiner|ihrer)\b")


def _nennt_land_als_subjekt(claim_lower):
    """Steht ein Land oder Bundesland im Claim, das keine Ortsangabe ist
    ("Österreich verstößt mit ...", nicht "in Österreich ist ...")?"""
    for e in _claim_entities(claim_lower):
        for m in re.finditer(rf"\b{re.escape(e)}\b", claim_lower):
            if not re.search(r"\b(?:in|im|für|aus|nach|von|laut|ganz)\s+"
                             r"(?:der\s+|den\s+|dem\s+|ganz\s+)?$",
                             claim_lower[:m.start()]):
                return True
    return False


def schwelle_ist_bedingung(claim_lower, start, end):
    """Steht die Schwelle an [start:end] ("mehr als 60") in der Bedingung
    einer Regel, statt mit einem Messwert verglichen zu werden?"""
    davor, dahinter = claim_lower[:start], claim_lower[end:]
    if _NEBENSATZ_DAVOR_RE.search(davor):
        return True
    if _RELATIV_DAVOR_RE.search(davor) and (
            _RELATIV_MEHRZAHL_RE.match(dahinter)
            or (_UNBESTIMMT_RE.match(davor) and "," in dahinter)):
        return True

    nach_unten = claim_lower.startswith(("unter", "weniger"), start)
    if nach_unten and re.search(r"\b(?:darf|dürfen)\b[^,;]*$", davor):
        return True
    if (re.fullmatch(r"\W*(?:schon\s+|auch\s+|bereits\s+)?", davor)
            and _MASSEINHEIT_RE.match(dahinter)
            and not _ANTEIL_RE.match(dahinter)
            and _VERBOT_RE.search(dahinter)):
        return True

    if (_VERGANGEN_RE.search(claim_lower)
            or _nennt_land_als_subjekt(claim_lower)):
        return False
    satz_davor = re.split(r"[;!?]|,\s", davor)[-1]
    vor = re.search(r"\b(mit|bei|ab|nach|von)\s+$", satz_davor)
    # "Bei mehr als 30 Prozent der Unfaelle", "Von mehr als 50 Prozent der
    # Befragten", aber nicht "ein Defizit von mehr als 5 Prozent des BIP".
    anteil = _ANTEIL_RE.match(dahinter)
    if anteil and vor and (vor.group(1) == "bei"
                           or not satz_davor[:vor.start()].strip()
                           and vor.group(1) == "von"):
        return False
    if _VERB_RE.search(satz_davor):
        return bool(vor and vor.group(1) != "von"
                    and _VORSCHRIFT_RE.search(claim_lower)
                    and not _WERT_DES_SUBJEKTS_RE.search(claim_lower))
    # "Kinder unter 120 cm brauchen ...": "unter" haengt am Wort davor. Im
    # Nebensatz steht das Verb immer hinten ("dass Strom ueber 30 Cent
    # kostet"); dort sagt die Stellung nichts.
    haengt_an = bool(
        re.match(r"(?:unter|über|ueber)\b", claim_lower[start:])
        and not anteil and not vor
        and not re.search(r"\b(?:dass|ob|weil|obwohl|da)\b", satz_davor)
        and re.search(r"\b(?!(?:auf|in|im|an|am|für|um|zu|zum|zur|aus|seit|vor|"
                      r"gegen|laut|und|oder|aber|als|wie|nicht|noch|schon|auch|"
                      r"nur|fast|heute|derzeit|aktuell|inzwischen|bereits|künftig)\s)"
                      r"[a-zäöüß]{2,}\s+$", satz_davor))
    return bool((vor or haengt_an)
                and _VERB_RE.search(dahinter)
                and not _WERT_DES_SUBJEKTS_RE.search(dahinter))


# Fundstellen und Kennungen sind keine Werte (28.12.2026). Aus "nach § 11 AZG
# erst ab mehr als 6 Stunden" las E die 11, aus "WHO/ITU H.870" die 870.
_FUNDSTELLE_RE = re.compile(
    r"§+\s*\d+[a-z]?\b(?:\s*(?:,|und|bis|–|-)\s*\d+[a-z]?\b)?"
    r"|\b(?:art(?:ikel|\.)?|abs(?:atz|\.)|paragra(?:ph|f)\w*|ziffer|lit\.)\s*\d+"
    r"|\b(?:19|20)\d\d/\d+(?:/e[ug]|/ewg)?\b"         # 2003/10/EG
    r"|\b\d{1,4}/(?:19|20)\d\d\b"                     # 261/2004
    r"|\b[a-z]\.\d+"                                   # H.870
    r"|(?<=[a-zäöüß])-?\d+(?:,\d+)?")                  # CO2, PM2,5, ICD-10


def _keine_werte(summary_lower):
    """Die Bereiche ``(start, ende)`` aller Zahlen im Text, die nie ein
    Messwert sind: Zeitangaben, Fundstellen und Kennungen."""
    return _zeitangaben(summary_lower) + [
        f.span() for f in _FUNDSTELLE_RE.finditer(summary_lower)]


# Traegt die Schwelle selbst ein Prozentzeichen, hat N nichts zu rechnen: Die
# Prozentwerte der Summary ueberspringt es als "andere Einheit", uebrig bleibt
# nur, was nicht der gesuchte Wert sein kann. Die Prozent-Schwellen rechnen
# die Pattern E, F und H; E liest dort nur Zahlen mit Prozentzeichen.
_PROZENT_RE = re.compile(r"[\s-]*(?:%|prozent)")

# Und umgekehrt (26.12.2026): Zaehlt die Schwelle etwas ("ueber 20 Hallen-
# baeder", "9 Millionen", "1000 Euro"), ist ein Prozentwert nie der gesuchte.
# "Zwoelf Hallenbaeder; 38 % der Besuche entfallen auf Kinder" bestaetigte in
# E "ueber 20" und widerlegte in H "unter 20".
#
# Ein fehlendes Prozentzeichen allein genuegt nicht: "Die Inflation liegt
# ueber 10" und "der HbA1c sollte unter 6,5 liegen" meinen Prozent. Gezaehlt
# wird nur, wenn direkt hinter der Zahl eine Groessenordnung, eine Waehrung
# oder ein Wort steht, das kein Funktionswort ist. Fehlt ein Wort in der
# Liste, bleibt eine Korrektur aus; falsch gedreht wird dadurch nichts.
_SCHWELLE_ZAEHLT_RE = re.compile(
    r"\s*(?:€|\$|(?!(?:prozent\w*|"
    r"der|die|das|des|dem|den|ein|eine|einem|einen|einer|"
    r"und|oder|aber|sondern|bis|als|wie|weil|wenn|dass|"
    r"auf|aus|bei|beim|für|fuer|gegen|laut|mit|nach|pro|seit|vom|von|vor|"
    r"während|zum|zur|zwischen|über|ueber|unter|"
    r"nicht|nie|auch|noch|nur|schon|heute|derzeit|aktuell|"
    r"ist|sind|war|waren|sein|wird|werden|wurde|wurden|hat|haben|"
    r"liegt|liegen|lag|lagen|gelegen|bleibt|bleiben|blieb|beträgt|betragen|"
    r"betrug|steigt|steigen|stieg|gestiegen|sinkt|sinken|sank|gesunken|"
    r"fällt|fallen|fiel|gefallen|gesenkt|geklettert|gewachsen|"
    r"erreicht|erreichen|ausmacht|ausmachen|kommt|kommen|soll|sollte"
    r")\b)[a-zäöüß]{3,})")

# Das untere Ende einer Prozent-Spanne traegt sein Zeichen nicht selbst:
# "35–40 %", "zwischen 58 und 80 %", "von 12 auf 38 %".
_PROZENTWERT_RE = re.compile(
    r"(?:\s*(?:–|-|bis|und|auf)\s*\d[\d.]*(?:,\d+)?)?[\s-]*(?:%|prozent)")


def _n_inhaltswoerter(claim_lower):
    """Inhaltswoerter des Claims, normalisiert — der Anker fuer die
    Zuschreibung einer Summary-Zahl."""
    aus = set()
    for w in re.findall(r"[a-zäöüßa-z]{5,}", claim_lower):
        if w in _N_STOPP:
            continue
        aus.add(normalisiere(w))
    return aus


def zahl_zum_claim_gegenstand(claim_lower, summary_lower, schwelle_roh):
    """Die Zahl, die die Summary dem GEGENSTAND des Claims zuschreibt.

    Rueckgabe ``(wert, getroffene_woerter)`` oder ``None``. Bewusst streng:
    mindestens zwei Claim-Woerter im Umfeld der Zahl, und die beste
    Zuschreibung muss eindeutig sein — sonst lieber nichts tun, als ein
    korrektes Label zu invertieren.
    """
    woerter = _n_inhaltswoerter(claim_lower)
    if len(woerter) < 2:
        return None
    zeitangaben = _keine_werte(summary_lower)
    schwelle = _N_SCHWELLE_RE.search(claim_lower)
    schwelle_ende = schwelle.end() if schwelle else len(claim_lower)
    kandidaten = []
    for m in _N_ZAHL_RE.finditer(summary_lower):
        roh = m.group(1)
        if roh == schwelle_roh:
            continue                                   # die Claim-Zahl selbst
        if re.fullmatch(r"(19|20)\d\d", roh.replace(".", "")):
            continue                                   # Jahreszahl
        if _is_bound_or_age(summary_lower, m.start(), m.end()):
            continue
        tail = summary_lower[m.end():m.end() + 14]
        if re.match(r"\s*(?:%|prozent|euro|€|mio|mrd|millionen|milliarden)", tail):
            continue                                   # andere Einheit
        wert = _parse_de_number(roh, tail)
        if wert is None:
            continue
        # Die 35 aus "35–40 %" traegt ihr Prozentzeichen nicht selbst und kam
        # deshalb an der Einheiten-Pruefung oben vorbei: In 15 von 101 alten
        # Texten las N genau so eine Zahl. Wie die Zeitangaben bleibt sie ohne
        # Wert stehen, damit N nur seltener feuert. Ebenso die Schwelle einer
        # Definition und eine Zeitspanne, nach der der Claim nicht fragt.
        if (_in_zeitangabe(zeitangaben, m.start(), m.end())
                or _PROZENTWERT_RE.match(summary_lower, m.end())
                or _ist_definitionsschwelle(summary_lower, m.start(), m.end())
                or _andere_zeiteinheit(claim_lower, schwelle_ende,
                                       summary_lower, m.end())):
            wert = None                                # kein Wert, aber s. u.
        fenster = normalisiere(summary_lower[max(0, m.start() - 70):m.end() + 70])
        treffer = {w for w in woerter if w in fenster}
        kandidaten.append((len(treffer), wert, treffer))
    if not kandidaten:
        return None
    kandidaten.sort(key=lambda k: -k[0])
    if kandidaten[0][0] < 2 or kandidaten[0][1] is None:
        return None
    for anzahl, wert, _ in kandidaten[1:]:
        if anzahl == kandidaten[0][0] and wert != kandidaten[0][1]:
            return None                                # keine eindeutige Zuschreibung
    return kandidaten[0][1], kandidaten[0][2]


# --- Muster Q: die Jahrgangszahl (QA50I, 2026-10-20) ---------------------
# Befund #77: "Der Gender Pay Gap in Deutschland liegt bei 18 Prozent" bekam
# mostly_true@0.85 — mit einer Begruendung, die alles richtig sagte:
#
#   "lag 2024 bei 15,6 % (Eurostat) bzw. 16 % (DESTATIS), die Behauptung von
#    18 % bezieht sich vermutlich auf den Vorjahreswert 2023 (DESTATIS: 18 %)"
#
# Die Zahl des Claims gehoert einem ueberholten Jahrgang. Ein Claim im
# Praesens, der den Vorjahreswert nennt, ist nicht "im Wesentlichen richtig" —
# PR #256 hatte die widerspruechlichen Zahlen in den DATEN bereinigt, die
# Verdict-Bildung behandelte eine veraltete Zahl aber weiter als Treffer,
# sobald sie irgendeinem Jahrgang entsprach.
#
# Gerechnet statt gelesen, wie Muster N und P: Aus der Begruendung werden
# (Jahr, Prozentwert)-Paare gezogen und verglichen. Keine Phrasenliste —
# "bezieht sich vermutlich auf", "Rueckgang von ... im Jahr", "trifft fuer
# ... zu" sind drei Formulierungen derselben Lage, und die vierte waere nicht
# in der Liste (Lehre: die dritte Formulierung widerlegt die Wortliste).
_Q_JAHR_RE = re.compile(r"\b(19[5-9]\d|20[0-4]\d)\b")
# IGNORECASE ist nicht kosmetisch: Begruendungen schreiben "15,6 Prozent"
# mit grossem P. Ohne das Flag traf dieses Muster nur "%" und kleines
# "prozent" — im QA-Korpus stand ueberall "%", deshalb fiel es dort nicht
# auf. Gefunden hat es die Giftprobe "Jahreszahl zaehlt als Prozentwert":
# Sie HIELT, weil "2020 Prozent" gar nicht erkannt wurde, und genau das
# war der Hinweis auf die Luecke.
_Q_PROZENT_RE = re.compile(
    r"\b(\d{1,3}(?:\.\d{3})*(?:,\d+)?|\d+(?:,\d+)?)\s*(?:%|prozent)",
    re.IGNORECASE)
#: Wie weit eine Jahresangabe von einer Zahl entfernt stehen darf, um ihr
#: zugeordnet zu werden. 60 Zeichen deckt "2024 bei 15,6 %" und
#: "18 % im Jahr 2023" ab.
_Q_FENSTER = 60

#: Zeichen, die die Zuordnung NICHT ueberschreiten darf. Der Abstand allein
#: genuegt nicht, und das war messbar: In
#:
#:   "... auf den Wert von 2023 (DESTATIS: 18 %), der 2024 um 2
#:    Prozentpunkte sank."
#:
#: steht das "2024" 11 Zeichen NACH dem "18 %", das "2023" 16 Zeichen davor.
#: Nach reinem Abstand gewinnt 2024 — und damit galt die Zahl des Claims als
#: aktueller Wert, das Muster schwieg an seinem eigenen Anlass. Das "2024"
#: gehoert aber zu "sank", nicht zu "18 %", und dazwischen steht ein Komma.
#: Die Gegenprobe "von 18 % im Jahr 2023" hat keines und bleibt zugeordnet.
_Q_TRENNER = frozenset(",;.!?")
#: Unterhalb dieser relativen Differenz sind zwei Werte dieselbe Aussage.
#:
#: DAS IST DER SCHWAECHSTE TEIL DIESES MUSTERS, und die Messung sagt
#: warum. Der Sweep ueber 164 echte (Claim, Summary)-Paare aus QA50H und
#: QA50I lieferte genau zwei Kandidaten, und sie klammern die Schwelle
#: eng ein:
#:
#:   Gender Pay Gap   Claim 18 %, aktuell 16 %   -> 11,1 %  SOLL feuern
#:   Eurobarometer    Claim 51 %, aktuell 49 %   ->  3,9 %  soll SCHWEIGEN
#:
#: 10 % liegt dazwischen, aber nur 1,1 Punkte unter dem Fall, der feuern
#: soll. Sinkt der Gender Pay Gap naechstes Jahr von 18 auf 17, waere die
#: Differenz 5,6 % und das Muster stumm. Deshalb loggt Muster Q beide
#: Werte: Ein Fehlurteil an dieser Schwelle ist dann sichtbar und nicht
#: still. Eine Schwelle, die nur dieses Jahr passt, waere eine
#: Kalibrierung auf die Stichprobe — darum steht die zweite, inhaltliche
#: Bedingung daneben (`claim_zitiert_quelle`), die den Eurobarometer-Fall
#: UNABHAENGIG von der Schwelle ausnimmt.
_Q_MIN_ABWEICHUNG = 0.10
#: Genau 10 % gelten als dieselbe Aussage. Ohne diesen Spielraum entschied
#: dort der Rundungsfehler der Gleitkommazahl: 1 -> 1,1 ergab
#: 0.10000000000000009 und feuerte, 1 -> 0,9 ergab 0.09999999999999998 und
#: schwieg. Q wertet richtige Urteile ab, deshalb gewinnt im Zweifel das
#: Schweigen.
_Q_RECHENSPIEL = 1e-9

#: "Rund 1 Prozent" ist eine gerundete Zahl. Live am 27.12.2026: Das Modell
#: gab zu "rund 1 Prozent des BIP fuer Verteidigung" richtig 'true' ("2025
#: laut SIPRI 1,10 %, 2024 rund 1 %"), Q machte 'mostly_false' daraus. Bei
#: kleinen Zahlen ist die relative Schwelle strenger als das Wort: 0,5
#: Punkte sind bei 18 % knapp 3 %, bei 1 % die Haelfte.
#: Die Gruppe ist die Zahl; ihre Nachkommastellen sagen, worauf gerundet ist.
#: "knapp", "fast" und "gut" fehlen mit Absicht: Sie nennen eine Richtung.
_Q_UNGEFAEHR_RE = re.compile(
    r"(?<![a-zäöüß])(?:rund|etwa|circa|zirka|ca\.?|rd\.?|ungefähr|ungefaehr|"
    r"schätzungsweise|schaetzungsweise|um\s+die|about|around|roughly|"
    r"approximately)\s*(\d+(?:,\d+)?)\s*(?:%|prozent)")

#: Formeln, mit denen ein Claim seine Zahl einer Quelle ZUSCHREIBT.
_Q_ZITAT_FORMELN = (
    "laut ", "nach angaben", "nach daten", "nach berechnungen", "zufolge",
    "gemäß ", "gemaess ", "berichtet", "schreibt", "meldet",
    "according to", "says ", "reports ",
)


def claim_zitiert_quelle(claim_lc: str) -> bool:
    """Schreibt der Claim seine Zahl einer benannten Quelle zu?

    "Laut Eurobarometer vertrauen heute 51 Prozent ..." ist eine Aussage
    DARUEBER, was Eurobarometer publiziert hat — und Eurobarometer hat
    51 % publiziert (Welle 102). Dass eine neuere Welle 49 % zeigt, macht
    das Zitat nicht falsch, sondern ergaenzungsbeduerftig.

    Das ist dieselbe Lehre wie die QA50I-Befunde #31 und #88, nur
    andersherum: Dort beantwortete das System einen Claim ueber Freedom
    House mit V-Dem-Zahlen. Wer eine Quelle nennt, fragt nach dieser
    Quelle. Muster Q schweigt deshalb bei zugeschriebenen Zahlen — der
    passende Hinweis ist eine Nuance ("neuere Welle zeigt 49 %"), kein
    'mostly_false'.
    """
    return any(f in claim_lc for f in _Q_ZITAT_FORMELN)


def jahr_wert_paare(text: str) -> list[tuple[float, int]]:
    """``(prozentwert, jahr)`` fuer jeden Prozentwert mit Jahresangabe daneben.

    Zugeordnet wird das NAECHSTE Jahr im Fenster; bei gleichem Abstand das
    davorstehende, weil "2024 bei 15,6 %" die haeufigere Form ist.
    """
    jahre = [(m.start(), int(m.group(1))) for m in _Q_JAHR_RE.finditer(text)]
    if not jahre:
        return []
    aus: list[tuple[float, int]] = []
    for m in _Q_PROZENT_RE.finditer(text):
        stelle = m.start()
        # Eine Jahreszahl ist kein Prozentwert ("2024 %" gibt es nicht, aber
        # "2020 Prozent" waere ein Lesefehler).
        if any(abs(stelle - jp) < 6 for jp, _j in jahre):
            continue
        wert = _parse_de_number(m.group(1))
        if wert is None:
            continue
        nah = []
        for jp, j in jahre:
            if abs(stelle - jp) > _Q_FENSTER:
                continue
            a, b = (jp, stelle) if jp < stelle else (stelle, jp)
            if any(z in _Q_TRENNER for z in text[a:b]):
                continue
            nah.append((abs(stelle - jp), jp > stelle, j))
        if not nah:
            continue
        nah.sort()
        aus.append((wert, nah[0][2]))
    return aus


def claim_prozentzahl(claim_lc: str):
    """Der einzige Prozentwert des Claims, oder None.

    Nennt der Claim mehrere, ist nicht entscheidbar, welcher gemeint ist —
    dann schweigt Muster Q.
    """
    werte = {_parse_de_number(m.group(1))
             for m in _Q_PROZENT_RE.finditer(claim_lc)}
    werte.discard(None)
    return werte.pop() if len(werte) == 1 else None


#: Formeln, mit denen ein Claim einen BEREICH statt eines Wertes nennt.
_Q_BEREICH_RE = re.compile(
    r"zwischen\s+\d|\d\s*(?:bis|-|–|—|und)\s*\d{1,3}(?:[.,]\d+)?\s*(?:%|prozent)")


def claim_nennt_bereich(claim_lc: str) -> bool:
    """Nennt der Claim einen Bereich?

    "Der Gap liegt zwischen 15 und 18 Prozent" ist bei einem aktuellen
    Wert von 15,6 % WAHR — die Spanne enthaelt ihn. Ohne diese Bedingung
    sah ``claim_prozentzahl`` nur die 18 (nur sie traegt die Einheit) und
    Muster Q haette den Claim abgewertet. Gefunden beim Schreiben der
    Gegenprobe, nicht im Betrieb.
    """
    return bool(_Q_BEREICH_RE.search(claim_lc))


def claim_nennt_jahr(claim_lc: str) -> bool:
    """Nennt der Claim selbst ein Jahr?

    Dann ist die Zahl datiert und richtig — "Der Gender Pay Gap lag 2023 bei
    18 Prozent" ist wahr. Muster Q greift nur bei Claims im Praesens ohne
    Jahresangabe. Diese Bedingung ist die wichtigste Gegenprobe des Musters.
    """
    return bool(_Q_JAHR_RE.search(claim_lc))


def gerundet_dieselbe_zahl(claim_lc: str, aktuell: float) -> bool:
    """Nennt der Claim "rund X" und ergibt ``aktuell`` gerundet X?

    Gerundet wird auf die Stelle, die der Claim angibt: "rund 1 Prozent"
    deckt 1,1 und 1,4, "rund 1,0 Prozent" nicht. "Rund 18 Prozent" deckt
    15,6 nicht — der Anlass von Muster Q bliebe auch mit "rund" erkannt.
    """
    m = _Q_UNGEFAEHR_RE.search(claim_lc)
    if not m:
        return False
    stellen = len(m.group(1).partition(",")[2])
    halbe_stelle = 0.5 * 10 ** -stellen
    return (abs(aktuell - _parse_de_number(m.group(1)))
            < halbe_stelle - _Q_RECHENSPIEL)


def veraltete_jahrgangszahl(claim_lc: str, summary: str):
    """``(claim_wert, claim_jahr, neuestes_jahr, neuester_wert)`` oder None.

    Trifft zu, wenn die Zahl des Claims in der Begruendung AUSSCHLIESSLICH
    einem aelteren Jahr zugeordnet ist und fuer das neueste Jahr ein
    anderer Wert steht.
    """
    wert = claim_prozentzahl(claim_lc)
    if wert is None or claim_nennt_jahr(claim_lc):
        return None
    if claim_zitiert_quelle(claim_lc):
        return None
    # Ein SCHWELLEN-Claim gehoert Muster N, nicht Q. "Die Staatsverschuldung
    # liegt bei ueber 80 Prozent" wird durch einen neueren, HOEHEREN Wert
    # nicht falsch, sondern wahrer — Q wuerde ihn abwerten. Im Sweep
    # schwieg dieser Fall nur, weil 80 gegen 81,5 unter der
    # Groessenschwelle lag (1,9 %); bei 95 % haette Q ihn getroffen. Die
    # Richtung einer Schwelle rechnet Muster N aus, Q kennt sie nicht.
    if _N_SCHWELLE_RE.search(claim_lc):
        return None
    if claim_nennt_bereich(claim_lc):
        return None
    paare = jahr_wert_paare(summary)
    if len(paare) < 2:
        return None
    jahre_der_claim_zahl = {j for w, j in paare if abs(w - wert) < 0.05}
    if not jahre_der_claim_zahl:
        return None
    neuestes = max(j for _w, j in paare)
    if neuestes in jahre_der_claim_zahl:
        return None                      # die Zahl ist der aktuelle Wert
    neue_werte = [w for w, j in paare if j == neuestes]
    if not neue_werte:
        return None
    # Der naechstliegende aktuelle Wert entscheidet: Nennt die Begruendung
    # fuer das neueste Jahr zwei Quellen (15,6 und 16), ist die kleinere
    # Differenz die vorsichtigere Lesart.
    naechster = min(neue_werte, key=lambda w: abs(w - wert))
    if (abs(naechster - wert) / max(abs(wert), 1e-9)
            <= _Q_MIN_ABWEICHUNG + _Q_RECHENSPIEL):
        return None
    if gerundet_dieselbe_zahl(claim_lc, naechster):
        return None
    return (wert, max(jahre_der_claim_zahl), neuestes, naechster)


# --- Muster R: Superlativ ueber ABGESCHLOSSENE Perioden am LAUFENDEN Subjekt
# Live am 27.10.2026, nach #284 und in der AUSSAGE-Form reproduzierbar:
#
#   Claim:   "Die Grippewelle in Deutschland ist dieses Jahr besonders stark"
#   Summary: "Die AKTUELLE Grippewelle 2026/27 … ist die schwaechste der
#             letzten vier ABGESCHLOSSENEN Saisons"
#
# Der Satz widerspricht SICH SELBST: Was laeuft, kann nicht das Extrem einer
# Menge abgeschlossener Perioden sein. In den Daten steht der Superlativ
# ueber die abgeschlossene Saison 2025/26; das Modell hat ihn auf die
# laufende uebertragen (Meloni-Drift-Klasse, #122).
#
# #284 hat dem Satz in den Daten seinen Geltungsbereich gegeben ("der vier
# ABGESCHLOSSENEN Saisonen"). Das half nur bei der FRAGE-Form — in der
# Aussage-Form uebernahm das Modell das Wort und hing den Superlativ
# trotzdem ans falsche Subjekt. Ein Wort in den Daten kann eine Zuordnung
# nicht erzwingen; das muss der Waechter tun.
#
# Muster M prueft Label gegen Begruendung, O und P den Vergleich. Hier
# widerspricht die Begruendung sich selbst — deshalb ein eigener Schritt.
_R_LAUFEND = (
    "aktuelle", "aktuellen", "aktuell", "laufende", "laufenden",
    "heurige", "diesjaehrige", "dieses jahr", "derzeitige",
)
#: JEDER Superlativ, nicht eine Wortliste. Eine Aufzaehlung waere hier
#: wieder die Falle aus #140/#141: Die erste Fassung kannte
#: "schwaechste/staerkste/…" und verfehlte "die kuerzeste" und "das
#: waermste" — letzteres schon am Artikel, weil sie nur "die" kannte.
_R_SUPERLATIV = re.compile(r"\b(die|das|der)\s+([a-zaeoeue]+ste[nrms]?)\b")
#: Der Superlativ muss die Menge im GENITIV nennen ("die schwaechste DER
#: letzten vier Saisons"). Ohne diese Bedingung schlug eine Gegenprobe an:
#: "Die aktuelle Lage ist die beste Grundlage FUER die vergangenen Jahre
#: der Reform" — Superlativ und abgeschlossene Menge im selben Teilsatz,
#: aber in keinem Rang-Verhaeltnis. 10 von 10 Proben erst mit dem Partitiv.
_R_PARTITIV = re.compile(
    r"^\s+(der|des)\s+(\w+\s+){0,3}"
    r"(saison|saisons|saisonen|jahre|jahren|perioden|legislaturperioden|"
    r"wahlperioden)\b"
)
_R_ABGESCHLOSSEN = re.compile(
    r"\b(abgeschlossene[nr]?|vergangene[nr]?|bisherige[nr]?|frueheren?|"
    r"letzten)\b"
)
#: Teilsatz-Grenze. Der Satz-Splitter des Projekts trennt NICHT hinter
#: "…seit 2022/23." (Ziffer vor dem Punkt, siehe _satzgrenzen), und genau
#: daran hat die erste Fassung dieses Musters einen Fehltreffer gebaut: Sie
#: nahm "laufende" aus dem FOLGESATZ als Subjekt des Superlativs. Deshalb
#: wird hier selbst bis zur naechsten Teilsatz-Grenze zurueckgeschnitten.
_R_GRENZE = re.compile(r"[.;]\s|\s[—–]\s")


def superlativ_am_laufenden_subjekt(summary: str) -> str:
    """Der Satzteil mit dem Widerspruch — oder "".

    Drei Bedingungen, alle noetig:
      1. ein Superlativ (Artikel + Wort auf -ste),
      2. der die Menge im GENITIV nennt und diese Menge ausdruecklich
         ABGESCHLOSSEN ist ("der letzten vier abgeschlossenen Saisons"),
      3. und dessen Subjekt im SELBEN Teilsatz als laufend bezeichnet ist.

    Gemessen: 10 von 10 Proben richtig, 0 Treffer auf 98 QA50I-Summaries.
    """
    if not summary:
        return ""
    n = normalisiere(summary.lower())
    for treffer in _R_SUPERLATIV.finditer(n):
        partitiv = _R_PARTITIV.match(n[treffer.end():treffer.end() + 110])
        if not partitiv or not _R_ABGESCHLOSSEN.search(partitiv.group(0)):
            continue
        links = n[:treffer.start()]
        grenzen = list(_R_GRENZE.finditer(links))
        if grenzen:
            links = links[grenzen[-1].end():]
        if any(w in links for w in _R_LAUFEND):
            return summary[max(0, treffer.start() - 60):treffer.end() + 70]
    return ""


# --- Muster O: Vergleichs-Claim gegen die eigene Begruendung (HART40) ----
# "Die ÖBB sind pünktlicher als die Deutsche Bahn" -> mostly_false@0.85,
# waehrend die Summary sagt: "ÖBB 78,2-88,7 % ... DB nur 62,5 % ... Selbst
# bei strengerer Definition sind die ÖBB deutlich puenktlicher als die DB."
# Das Label verneint, was die Begruendung im selben Text bejaht.
#
# Muster M greift nicht (keine Umdeutungs-Formel), Muster N auch nicht: Der
# Claim nennt KEINE Schwellenzahl, es ist ein reiner Vergleich. Deshalb hier
# nicht rechnen, sondern die Aussage selbst vergleichen — literal:
#
#   1. Der Claim hat die Form "A ist/sind <komparativ> als B".
#   2. Ein Satz der Summary enthaelt denselben Komparativ mit "als",
#      nennt A davor, ist nicht verneint und nicht im Konjunktiv.
#   3. Der zweite Vergleichspartner B kommt irgendwo in der Summary vor.
#
# Dann bejaht die Begruendung den Claim, und ein verneinendes Label
# widerspricht ihr. Bewusst nur diese Richtung: Aus einer Bestaetigung ein
# "true" zu machen ist belegt; der umgekehrte Fall (Summary dreht den
# Vergleich um) braucht eine Operanden-Zuordnung ueber Abkuerzungen hinweg
# ("Deutsche Bahn" -> "DB") und ist ein eigener Schritt.
# "puenktlicher als" — und "mehr X als Y", die haeufigste deutsche
# Vergleichsform, die das alte Muster nicht sah: "mehr" endet nicht auf
# "-er". HART30-C, 27.9.2026: "In Österreich wurden 2024 mehr Männer als
# Frauen ermordet" bekam true@0.85, waehrend die Summary "also mehr Frauen
# als Männer" sagte — beide Vergleichsmuster waren blind dafuer.
_O_KOMPARATIV_RE = re.compile(
    r"\b([a-zäöüß]{4,})er\s+als\b|\b(mehr|weniger)\b"
)


def _o_komparativ(text_n: str):
    """``(wort, treffer)`` des Komparativs oder ``(None, None)``.

    Bei "mehr/weniger" steht der Vergleichsgegenstand ZWISCHEN Komparativ
    und "als" ("mehr Maenner als Frauen"), bei "-er als" davor ("die ÖBB
    sind puenktlicher als ..."). Der Aufrufer braucht daher beides.
    """
    m = _O_KOMPARATIV_RE.search(text_n)
    if not m:
        return None, None
    if m.group(1):
        return normalisiere(m.group(1) + "er"), m
    return normalisiere(m.group(2)), m
_O_HEDGE = (
    "könnte", "koennte", "möglicherweise", "moeglicherweise", "vermutlich",
    "wäre", "waere", "würde", "wuerde", "dürfte", "duerfte", "angeblich",
    "hypothetisch", "sofern", "falls",
)
_O_NEGATION = ("nicht", "kein", "keine", "keinen", "weniger", "kaum")
# Saetze, die den Claim nur WIEDERHOLEN, bevor sie ihn pruefen. Sie tragen
# den Komparativ des Claims woertlich und sahen deshalb wie eine
# Bestaetigung aus — live am 27.9.2026 einmal falsch korrigiert:
#   Claim:   "Die Deutsche Bahn ist puenktlicher als die ÖBB"  (falsch)
#   Summary: "Die Behauptung sagt, die Deutsche Bahn sei puenktlicher als
#             die ÖBB. ... Damit ist die DB deutlich weniger puenktlich."
# Der erste Satz ist Referat, nicht Aussage. Solche Saetze zaehlen nicht.
_O_WIEDERHOLUNG = ("behauptung", "behauptet", "claim", "aussage lautet",
                   "es wird gesagt", "angenommen wird")


def _o_seiten(text_n: str, komparativ: str, stelle: int):
    """``(vorn, hinten)`` um den Komparativ — oder None.

    Bei "-er als" steht der Gegenstand DAVOR ("die ÖBB sind puenktlicher
    als die DB"). Bei "mehr/weniger" gibt es ZWEI Stellungen, und sie
    entscheiden sich daran, ob zwischen Komparativ und "als" etwas steht:

        ATTRIBUTIV   "mehr MAENNER als Frauen"
                     -> der Gegenstand steht zwischen beiden
        ADVERBIAL    "weibliche Beschaeftigte verdienen weniger als …"
                     -> dort steht nichts, der Gegenstand steht davor

    Die erste Fassung (PR #227) kannte nur die attributive Form. Die
    adverbiale lieferte eine leere Seite, ``vergleich_aus_claim`` gab None
    zurueck und Muster O schwieg — live am 29.9.2026 an einem Label, das
    seiner eigenen Begruendung widersprach ("mostly_false", waehrend die
    Summary sagte: "Dies BESTAETIGT, dass weibliche Beschaeftigte im
    Schnitt weniger verdienen"). Im 3.730-Claim-Korpus stehen 43
    attributive gegen 25 adverbiale Formen.

    Schwellen-Claims ("Wer weniger als 8 Glaeser trinkt", "Mehr als 2 Eier
    pro Woche schadet") laufen ebenfalls durch den adverbialen Zweig. Dort
    bleibt die vordere Seite leer oder tragen nur Stoppwoerter, die
    Zerlegung gibt None zurueck — und Muster N, das VOR O laeuft, rechnet
    sie ohnehin.
    """
    if komparativ in ("mehr", "weniger"):
        rest = text_n[stelle + len(komparativ):]
        trenner = re.search(r"\bals\b", rest)
        if not trenner:
            return None
        zwischen, hinten = rest[:trenner.start()], rest[trenner.end():]
        if zwischen.strip():
            return zwischen, hinten           # attributiv
        return text_n[:stelle], hinten        # adverbial
    hinten = text_n[stelle + len(komparativ):]
    return text_n[:stelle], re.sub(r"^\s*als\b", "", hinten)


def vergleich_aus_claim(claim_lc: str):
    """``(subjekt_woerter, komparativ_wort, partner_woerter)`` oder None.

    Zurueckgegeben wird das vollstaendige Komparativ-Wort ("puenktlicher"),
    normalisiert — danach wird in der Summary gesucht.
    """
    claim_n = normalisiere(claim_lc)
    komparativ, m = _o_komparativ(claim_n)
    if not m:
        return None
    seiten = _o_seiten(claim_n, komparativ, m.start())
    if not seiten:
        return None                # "mehr X" ohne "als": kein Vergleich
    vorn, hinten = seiten
    # "weniger als 8 Glaeser", "mehr als 2 Eier": eine SCHWELLE, kein
    # Vergleich zweier Gegenstaende. Die gehoert Muster N, das vor O
    # laeuft und sie rechnet. Ohne diese Zeile zerlegte "Wer weniger als 8
    # Glaeser trinkt dehydriert" zu Subjekt {wer} — und O haette auf ein
    # Fuerwort hin entschieden.
    if re.match(r"\s*\d", hinten):
        return None
    # Ein Vergleich braucht zwei BENANNTE Seiten. Fuerwoerter sind keine.
    vorn_woerter = {normalisiere(w) for w in re.findall(r"[a-zäöüßa-z]{3,}", vorn)}
    if vorn_woerter and vorn_woerter <= _O_PRONOMEN:
        return None
    subjekt = {normalisiere(w) for w in re.findall(r"[a-zäöüßa-z]{3,}", vorn)
               if normalisiere(w) not in _N_STOPP and w not in ("ist", "sind", "die", "der", "das")}
    partner = {normalisiere(w) for w in re.findall(r"[a-zäöüßa-z]{3,}", hinten)
               if normalisiere(w) not in _N_STOPP and w not in ("die", "der", "das")}
    if not subjekt or not partner:
        return None
    return subjekt, komparativ, partner


_O_PRONOMEN = frozenset({
    "wer", "was", "wen", "wem", "man", "jemand", "niemand", "alle",
    "jeder", "jede", "jedes", "sie", "ihr", "wir", "ich", "sich",
})
_O_CLAIM_NEGATION = ("nicht", "kein", "keine", "keinen", "keinem", "keiner",
                     "nie", "niemals", "kaum")


def vergleich_negiert(claim_lc: str) -> bool:
    """Steht im Claim eine Verneinung VOR dem Komparativ?

    HART40-B, 27.9.2026: "Die ÖBB sind NICHT puenktlicher als die Deutsche
    Bahn" bekam true@0.85 — Muster P rechnete 78,2 > 62,5 und bejahte damit
    einen verneinten Claim. Die Zerlegung sah nur "puenktlicher als" und
    ignorierte das "nicht" davor. Beide Vergleichsmuster (O und P) fragen
    deshalb hier nach und drehen ihr Ergebnis um.
    """
    claim_n = normalisiere(claim_lc)
    _kw, m = _o_komparativ(claim_n)
    if not m:
        return False
    vorn = re.findall(r"[a-zäöüßa-z]+", claim_n[:m.start()])
    return any(w in _O_CLAIM_NEGATION for w in vorn)


def summary_bestaetigt_vergleich(claim_lc: str, summary: str) -> bool:
    """Bejaht ein Satz der Summary denselben Vergleich wie der Claim?

    Gesucht wird das KOMPARATIV-WORT DES CLAIMS selbst ("puenktlicher"),
    nicht ein allgemeines Muster auf ``-er als``. Der Grund steht im
    Messprotokoll: Die echte Summary des Ausloesers endet mit "sind die ÖBB
    deutlich puenktlicher." — ohne "als die DB", weil der Vergleichspartner
    im Satz davor steht. Eine Fassung, die "als" verlangt, feuerte auf
    keinem einzigen von 140 Live-Laeufen, auch nicht auf dem eigenen
    Ausloeser.

    Dass nach dem Claim-Wort gesucht wird, haelt die Regel trotzdem eng:
    "puenktlicher" kommt nur vor, wenn der Text wirklich davon spricht.

    ACHTUNG Schreibung: ``summary`` kommt in ORIGINAL-Gross-/Kleinschreibung
    herein, nicht kleingeschrieben. ``teile_in_einheiten`` trennt hinter
    einem Punkt nur, wenn danach ein Grossbuchstabe folgt — sonst waere jede
    Gliederungszahl ("seit 1. Jaenner") eine Satzgrenze. Wer vorher
    ``.lower()`` aufruft, bekommt die GANZE Summary als einen Satz zurueck,
    und damit greifen alle Satz-Wachen (Hedge, Referat, Verneinung) nur noch
    global. Genau so entstand am 27.9.2026 ein Fehltreffer: "Deutsche Bahn"
    aus Satz 1 galt als Subjekt des Komparativs in Satz 2.
    """
    zerlegt = vergleich_aus_claim(claim_lc)
    if not zerlegt:
        return False
    subjekt, komparativ, partner = zerlegt
    summary_n = normalisiere(summary)
    if not any(w in summary_n for w in partner):
        return False                      # der Vergleichspartner fehlt ganz
    for satz in teile_in_einheiten(summary):
        satz_n = normalisiere(satz)
        stelle = satz_n.find(komparativ)
        if stelle < 0:
            continue
        if any(h in satz_n for h in _O_HEDGE):
            continue
        if any(w in satz_n for w in _O_WIEDERHOLUNG):
            continue                      # Referat des Claims, keine Aussage
        # Die Verneinung steht immer VOR dem Komparativ, auch bei
        # "nicht mehr X als Y" — dafuer nicht die Seiten nehmen.
        if any(n in re.findall(r"[a-zäöüßa-z]+", satz_n[:stelle])
               for n in _O_NEGATION):
            continue
        seiten = _o_seiten(satz_n, komparativ, stelle)
        if not seiten:
            continue
        if not any(w in seiten[0] for w in subjekt):
            continue
        # BEI "mehr/weniger X als Y" muss der Partner auf der Gegenseite
        # stehen, nicht bloss irgendwo in der Summary.
        #
        # Gemessen am 18.10.2026 gegen prod:
        #   Claim:   "Die USA haben mehr Atomwaffen als Russland" -> true@0.85
        #   Summary: "... Russland 5.420 Atomwaffen, die USA 5.042.
        #             Russland hat also mehr Atomwaffen als die USA."
        #
        # Das Label widersprach seiner eigenen Begruendung, und dieses
        # Muster hat es nicht nur uebersehen, sondern BEJAHT. Der Grund:
        # ``_o_seiten`` liefert im attributiven Zweig den Zwischen-Slot als
        # Seite 0 — und das ist hier die MESSGROESSE ("Atomwaffen"), nicht
        # die verglichene Seite. Claim und Gegenbehauptung haben damit
        # DIESELBE Seite 0, und der Vergleich war strukturell richtungsblind.
        # Dass "russland" irgendwo in der Summary vorkam, genuegte.
        #
        # Im Korpus ist das kein Randfall: Von 41 Formulierungen mit
        # "mehr/weniger … als" verlieren rund ein Drittel ihre echte Seite
        # an die Messgroesse — "Dresden hatte mehr TOTE als Auschwitz",
        # "Bitcoin verbraucht mehr STROM als Industrielaender", "Der
        # Mittelstand zahlt mehr STEUERN als die Reichen".
        #
        # NUR fuer mehr/weniger: Im "-er als"-Zweig ist Seite 0 verlaesslich
        # der Gegenstand ("sind die ÖBB deutlich puenktlicher"), und der
        # Partner steht dort oft im Satz DAVOR — eine Fassung, die ihn im
        # Satz verlangt, feuerte auf 140 Live-Laeufen nie (siehe oben).
        if komparativ in ("mehr", "weniger") and not any(
                w in seiten[1] for w in partner):
            continue
        return True
    return False


def komparativ_ist_nomen(claim_original: str) -> bool:
    """Ist der scheinbare Komparativ vor "als" in Wahrheit ein NOMEN?

    ``_O_KOMPARATIV_RE`` sucht ``<wort>er als`` und kann einen Komparativ
    nicht von einem Nomen auf -er unterscheiden. Live am 26.10.2026:

        Claim:   "Österreich wird vom Climate Action Tracker als kritisch
                  unzureichend bewertet."          (falsch, Overall ist
                                                    'Insufficient')
        gelesen: Komparativ "tracker"
        Modell:  false @ 0.95, Summary "…, NICHT mit 'kritisch unzureichend'"
        geliefert: true @ 0.85

    Muster O hielt "Climate Action **Tracker** als" fuer "puenktlicher als",
    fand die Partnerwoerter in der Summary und drehte ein richtiges ``false``
    auf ``true``. Der Code sagt an dieser Stelle selbst, ein false->true-
    Override sei die schaedlichste Fehlerklasse.

    Das Unterscheidungsmerkmal ist die ORTHOGRAFIE, nicht das Wort: Deutsch
    schreibt Nomen gross, ein Komparativ in "A ist Xer als B" steht klein.
    Gemessen an 11.032 echten Faktencheck-Claims aus ``claimreview_index``:
    61 Treffer auf ``-er als``, davon 10 grossgeschrieben — neun davon sind
    keine Vergleiche ("AfD-Wähler als Ratten", "Bilder als Beweise", "ein
    anderes Silvester als sonst", "Bücher", "Europäer", "Besucher",
    "IV-Empfänger"). Die 51 kleingeschriebenen sind alle echte Vergleiche.

    Der eine Verlust ist ein Komparativ am SATZANFANG ("Schneller als
    erwartet werden …"); der ist hier ausgenommen. Traegt der Claim gar
    keine Kleinbuchstaben (Grossschreibung durchgehend), sagt die
    Orthografie nichts — dann greift die Regel nicht.
    """
    if not claim_original:
        return False
    if not any(c.islower() for c in claim_original):
        return False          # durchgehend gross: kein Signal
    treffer = _O_KOMPARATIV_RE.search(normalisiere(claim_original.lower()))
    if not treffer or treffer.group(2):
        return False          # "mehr"/"weniger" sind nie Nomen
    wort = normalisiere(treffer.group(1) + "er")
    for m in re.finditer(r"[A-Za-zÄÖÜäöüß][A-Za-zÄÖÜäöüß\-]*", claim_original):
        if not normalisiere(m.group(0).lower()).endswith(wort):
            continue
        if not m.group(0)[0].isupper():
            return False      # klein geschrieben: ein Komparativ
        davor = claim_original[:m.start()].rstrip()
        if not davor or davor[-1] in ".!?:;":
            return False      # Satzanfang: auch ein Komparativ steht gross
        return True
    return False


def summary_dreht_vergleich(claim_lc: str, summary: str) -> bool:
    """Sagt ein Satz der Summary denselben Vergleich mit VERTAUSCHTEN Seiten?

    Die Gegenrichtung zu :func:`summary_bestaetigt_vergleich`. Anlass
    (HART30-C, 27.9.2026):

        Claim:   "In Österreich wurden 2024 mehr Männer als Frauen ermordet"
        Label:   true @ 0.85
        Summary: "... bei vollendeten Morden 40 weibliche und 36 männliche
                  Opfer — also mehr FRAUEN als MÄNNER."

    Die Begruendung sagt woertlich das Gegenteil des Labels. Muster P darf
    hier nicht rechnen (derselbe Text nennt mit Mord+Mordversuch eine zweite
    Messgroesse mit gegenteiliger Antwort, 98 zu 187), aber der Satz selbst
    ist eindeutig: dieselbe Vergleichsform, die Seiten getauscht.

    Bewusst literal und ohne Zahlen. Passen die Namen nicht wortgleich
    ("Deutsche Bahn" in der Summary nur als "DB"), schweigt die Regel —
    lieber keine Entscheidung als eine aus geratenen Operanden.
    """
    zerlegt = vergleich_aus_claim(claim_lc)
    if not zerlegt:
        return False
    subjekt, komparativ, partner = zerlegt
    for satz in teile_in_einheiten(summary):
        satz_n = normalisiere(satz)
        stelle = satz_n.find(komparativ)
        if stelle < 0:
            continue
        if any(h in satz_n for h in _O_HEDGE):
            continue
        if any(w in satz_n for w in _O_WIEDERHOLUNG):
            continue                      # Referat des Claims, keine Aussage
        if any(n in re.findall(r"[a-zäöüßa-z]+", satz_n[:stelle])
               for n in _O_NEGATION):
            continue
        seiten = _o_seiten(satz_n, komparativ, stelle)
        if not seiten:
            continue
        vorn, hinten = seiten
        # Getauscht heisst: der Vergleichspartner des Claims steht auf der
        # Gewinnerseite, das Claim-Subjekt auf der anderen. BEIDE muessen
        # zutreffen, sonst ist es kein Widerspruch, nur ein anderer Satz.
        if any(w in vorn for w in partner) and any(w in hinten for w in subjekt):
            return True
        # Zweiter Weg, fuer die Faelle, in denen die Zerlegung die
        # MESSGROESSE als Seite 0 liefert statt des Gegenstands (siehe die
        # Begruendung in ``summary_bestaetigt_vergleich``). Dann steht in
        # beiden Saetzen dasselbe Wort zwischen Komparativ und "als", und
        # entschieden wird an den Gegenstaenden drumherum:
        #
        #   Claim:   "Die USA haben mehr ATOMWAFFEN als Russland"
        #   Summary: "Russland hat also mehr ATOMWAFFEN als die USA."
        #
        # Dieselbe Messgroesse im Zwischen-Slot, der Claim-Partner steht
        # NICHT hinter "als" (dort steht das Claim-Subjekt), sondern VOR dem
        # Komparativ. Das ist die Umkehr, und sie ist literal lesbar.
        if (komparativ in ("mehr", "weniger")
                and any(w in vorn for w in subjekt)
                and not any(w in hinten for w in partner)
                and any(w in satz_n[:stelle] for w in partner)):
            return True
    return False


# --- Muster P: Vergleichs-Claim gegen die Zahlen beider Seiten (HART40) --
# Muster O prueft, ob die Summary den Vergleich in WORTEN bejaht. Das half
# beim Ausloeser nicht immer: Er kam live in einer fuenften Formulierung.
# Muster P rechnet stattdessen — wie N, aber mit zwei Gegenstaenden:
#
#   "Die ÖBB sind puenktlicher als die Deutsche Bahn"
#   -> ÖBB 78,2-88,7 %, Deutsche Bahn 62,5 %  -> 78,2 > 62,5 -> wahr
#
# Drei Stellen, an denen es schiefgehen kann, und was dagegen steht:
#
#  1. ZUORDNUNG ueber Abkuerzungen. "Deutsche Bahn" steht in der Summary
#     auch als "DB". Mehrwort-Operanden bekommen daher ihr Akronym als
#     Alias (Anfangsbuchstaben, ab 2 Woertern).
#  2. RICHTUNG des Komparativs. "puenktlicher" heisst mehr Prozent,
#     "guenstiger" weniger Euro. Nur Komparative aus einer kuratierten
#     Liste zaehlen; alles andere laesst das Muster schweigen.
#  3. EINHEIT. Verglichen wird nur, wenn beide Seiten dieselbe Einheit
#     tragen (beide Prozent, beide blank). Sonst schweigt es.
#
# Spannen werden konservativ gelesen: Erst wenn die ungaenstigste Zahl der
# einen Seite die guenstigste der anderen schlaegt, gilt der Vergleich als
# entschieden. Ueberlappen die Spannen, entscheidet das Muster nicht.
_P_GROESSER = frozenset({
    "hoeher", "mehr", "groesser", "teurer", "schneller", "laenger", "aelter",
    "haeufiger", "oefter", "staerker", "puenktlicher", "reicher", "weiter",
})
_P_KLEINER = frozenset({
    "niedriger", "weniger", "kleiner", "billiger", "guenstiger", "langsamer",
    "kuerzer", "juenger", "seltener", "schwaecher", "aermer", "geringer",
})
_P_ZAHL_RE = re.compile(r"(\d[\d.]*(?:,\d+)?)\s*(%|prozent)?")


def _p_aliase(woerter) -> set:
    """Operanden-Woerter plus das Akronym des Mehrwort-Namens.

    ``["deutsche", "bahn"]`` -> zusaetzlich ``"db"``. Ohne diesen Alias
    findet die Zuordnung die Zahl nicht, wenn die Summary die Kurzform
    benutzt — der Grund, warum Muster P ueberhaupt eine eigene Funktion
    dafuer hat. Die REIHENFOLGE zaehlt: aus sortierten Woertern wuerde
    "bd" statt "db".
    """
    geordnet = [normalisiere(w) for w in woerter]
    aus = set(geordnet)
    lang = [w for w in geordnet if len(w) >= 4]
    if len(lang) >= 2:
        aus.add("".join(w[0] for w in lang))
    return aus


def _p_naechste_stelle(text: str, aliase) -> list:
    """Alle Fundstellen der Aliase im Text."""
    stellen = []
    for a in aliase:
        stellen.extend(m.start() for m in re.finditer(re.escape(a), text))
    return stellen


_P_NACHGESTELLT = 3  # "98 frauen" -> ein Leerzeichen; "98 % frauen" -> drei


def _traeger_direkt_dahinter(summary_n: str, ende: int, woerter) -> int:
    """Abstand zum Operandenwort UNMITTELBAR hinter der Zahl, sonst -1."""
    danach = summary_n[ende:ende + 40]
    treffer = [i for i in (danach.find(x) for x in _p_aliase(woerter))
               if 0 <= i <= _P_NACHGESTELLT]
    return min(treffer) if treffer else -1


def zahlen_beider_seiten(a_woerter, b_woerter, summary_lc: str):
    """Ordnet jede Zahl der Summary der NAEHEREN der beiden Seiten zu.

    Rueckgabe ``(a_spanne, b_spanne, einheit)`` oder None.

    Die Zuordnung ueber ein festes Fenster reicht hier nicht: In
    "ÖBB ... 78,2-88,7 % ... waehrend die Deutsche Bahn ... 62,5 %" liegen
    beide Namen im +-70-Zeichen-Fenster der oberen Zahl, und 88,7 landete
    auf beiden Seiten. Entschieden wird deshalb nach Abstand — und nur,
    wenn eine Seite eindeutig naeher ist.
    """
    summary_n = normalisiere(summary_lc)
    a_stellen = _p_naechste_stelle(summary_n, _p_aliase(a_woerter))
    b_stellen = _p_naechste_stelle(summary_n, _p_aliase(b_woerter))
    if not a_stellen or not b_stellen:
        return None

    roh = []
    for m in _P_ZAHL_RE.finditer(summary_n):
        z = m.group(1)
        if re.fullmatch(r"(19|20)\d\d", z.replace(".", "")):
            continue
        if (_is_bound_or_age(summary_n, m.start(), m.end())
                or _ist_definitionsschwelle(summary_n, m.start(), m.end(1))):
            continue
        wert = _parse_de_number(z, summary_n[m.end():m.end() + 14])
        if wert is None:
            continue
        roh.append((m.start(), wert, "%" if m.group(2) else "", m.end()))
    if not roh:
        return None

    # Traegt eine Zahl eine Einheit, zaehlen nur Zahlen mit dieser Einheit
    # — plus der Spannen-Anfang direkt davor ("78,2-88,7 %" nennt das
    # Prozent nur einmal). Sonst mischt sich "(5 Minuten)" darunter.
    mit = [t for t in roh if t[2]]
    if mit:
        einheit = mit[0][2]
        gewaehlt = list(mit)
        belegt = {t[0] for t in mit}
        for stelle, wert, _, ende in roh:
            if stelle in belegt:
                continue
            if any(0 < m_stelle - stelle <= 10 for m_stelle, _w, _u, _e in mit):
                gewaehlt.append((stelle, wert, einheit, ende))
    else:
        einheit = ""
        gewaehlt = roh

    # Zugeordnet wird nach der zuletzt DAVOR genannten Seite, nicht nach
    # blossem Abstand. Der Abstand scheitert an der Satzstellung: In
    # "Die ÖBB wiesen ... 78,2-88,7 % auf, waehrend die Deutsche Bahn ...
    # 62,5 % erreichte" steht "ÖBB" ganz vorn und "Deutsche Bahn" in der
    # Mitte — nach Abstand landeten ALLE Zahlen bei der zweiten Seite.
    # Deutsche Saetze nennen den Traeger vor seiner Zahl; genau das wird
    # hier ausgenutzt.
    a_werte, b_werte = [], []
    a_davor, b_davor = [], []
    zahl_zuerst = False
    for stelle, wert, _, ende in gewaehlt:
        # Deutsch stellt den Traeger mal VOR die Zahl ("die ÖBB ... 78,2 %"),
        # mal UNMITTELBAR DAHINTER ("98 Frauen und 187 Männer"). Der
        # nachgestellte Fall hat Vorrang, weil er eindeutig ist. Ohne diese
        # Regel ordnete die "zuletzt davor genannt"-Heuristik am 27.9.2026
        # "98 Frauen und 187 Männer" GENAU VERKEHRT zu (98 -> Maenner,
        # 187 -> Frauen), weil der Satz davor mit "... als Maenner." endete.
        #
        # Das Fenster ist absichtlich winzig (_P_NACHGESTELLT Zeichen hinter
        # dem ENDE der Zahl): Ein erster Versuch mit 30 Zeichen ab dem
        # ANFANG reichte in "78,2-88,7 %, während die Deutsche Bahn" ueber
        # die Satzgrenze und gab der ÖBB-Zahl die Deutsche Bahn als Traeger.
        nach_a = _traeger_direkt_dahinter(summary_n, ende, a_woerter)
        nach_b = _traeger_direkt_dahinter(summary_n, ende, b_woerter)
        if nach_a >= 0 and (nach_b < 0 or nach_a < nach_b):
            a_werte.append(wert); continue
        if nach_b >= 0 and (nach_a < 0 or nach_b < nach_a):
            b_werte.append(wert); continue
        # "55 % entfallen auf Kärnten, 61 % auf Tirol": Der Träger folgt im
        # selben Satzteil, aber nicht unmittelbar. "Zuletzt davor genannt"
        # gäbe die 61 Kärnten. Dann zählt die Zahl nicht, und in so einem
        # Text auch keine andere, die nur nach "zuletzt davor" zugeordnet
        # wäre (2.1.2027, dieselbe Ursache wie in
        # _entity_percent_from_summary).
        if _traeger_folgt_im_satzteil(summary_n, stelle, ende,
                                      a_stellen + b_stellen) is not None:
            zahl_zuerst = True
            continue
        davor_a = [x for x in a_stellen if x < stelle]
        davor_b = [x for x in b_stellen if x < stelle]
        letzte_a = max(davor_a) if davor_a else None
        letzte_b = max(davor_b) if davor_b else None
        if letzte_a is None and letzte_b is None:
            continue
        if letzte_b is None or (letzte_a is not None and letzte_a > letzte_b):
            if stelle - letzte_a <= 160:
                a_davor.append(wert)
        else:
            if stelle - letzte_b <= 160:
                b_davor.append(wert)
    if not zahl_zuerst:
        a_werte += a_davor
        b_werte += b_davor
    if not a_werte or not b_werte:
        return None
    return (min(a_werte), max(a_werte)), (min(b_werte), max(b_werte)), einheit


def vergleich_rechnerisch(claim_lc: str, summary_lc: str):
    """``True``/``False``, wenn die Zahlen beider Seiten den Claim
    entscheiden — sonst ``None``."""
    zerlegt = vergleich_aus_claim(claim_lc)
    if not zerlegt:
        return None
    subjekt, komparativ, partner = zerlegt
    # Reihenfolge aus dem Claim zurueckholen — fuer das Akronym noetig.
    _reihe = [normalisiere(w) for w in re.findall(r"[a-zäöüßa-z]{3,}", claim_lc)]
    subjekt = [w for w in _reihe if w in subjekt]
    partner = [w for w in _reihe if w in partner]
    if komparativ in ("mehr", "weniger"):
        # BEWUSST keine Rechnung fuer "mehr X als Y" (27.9.2026). Der
        # gemessene Fall zeigt, warum: "In Österreich wurden 2024 mehr
        # Maenner als Frauen ermordet" hat in der Summary ZWEI Messgroessen
        # mit gegenteiliger Antwort — 40 zu 36 bei vollendeten Morden, 98 zu
        # 187 bei Mord und Mordversuch. Die Zuordnung erwischt nur die
        # zweite, weil "40 weibliche / 36 maennliche" die Operandenwoerter
        # nicht traegt. Eine Rechnung waere hier zufaellig richtig oder
        # zufaellig falsch. Die Zerlegung bleibt trotzdem, damit die
        # Verneinungs-Erkennung und Muster O die Form ueberhaupt sehen.
        return None
    if komparativ in _P_GROESSER:
        groesser_ist_wahr = True
    elif komparativ in _P_KLEINER:
        groesser_ist_wahr = False
    else:
        return None                       # Richtung unbekannt
    gemessen = zahlen_beider_seiten(subjekt, partner, summary_lc)
    if not gemessen:
        return None
    (a_min, a_max), (b_min, b_max), _einheit = gemessen
    if groesser_ist_wahr:
        if a_min > b_max:
            return True
        if a_max < b_min:
            return False
    else:
        if a_max < b_min:
            return True
        if a_min > b_max:
            return False
    return None                           # Spannen ueberlappen


# --- Zaehlweisen-Guard: Welche Behauptungen haengen von ihr ab? ----------
# Nur Vergleiche und Superlative. "Wie hoch ist der Everest" hat EINE
# Antwort (8.848,86 m ueber Meeresspiegel) — den Guard darauf anzuwenden
# wuerde eine eindeutige Auskunft zu "mixed" abwerten. Erst "hoeher als"
# oder "der hoechste" macht die Zaehlweise entscheidend, weil dann zwei
# Zaehlweisen zu GEGENSAETZLICHEN Antworten fuehren.
_ZW_SUPERLATIV_RE = re.compile(_SUPERLATIVE_PHRASE)

#: Obergrenze fuer ein zaehlweisenabhaengiges "mixed". Dieselbe Stufe wie
#: Muster M, das aus demselben Grund abwertet (die Begruendung traegt die
#: Antwort nicht, die das Label behauptet). Die Prompt-Regel nennt
#: 0,50-0,60, damit Modell und Guard dieselbe Zahl anstreben.
#: Der Zusatz, den ``wikidata._format_row`` an jede Fluss-Zeile haengt.
#: Hier bewusst als Konstante und nicht als Import: Der Test prueft ihn
#: gegen die AUSGABE des echten Renderers, nicht gegen einen Fixture-
#: String — damit kann er nicht stillschweigend auseinanderlaufen.
GESAMTLAENGE_MARKER = "GESAMTlaenge des Flusses, NICHT die Strecke"

_ZW_KONFIDENZ_DECKEL = 0.6


def _url_kern(url: str) -> str:
    """Vergleichsform einer URL — Schema, www und Schluss-Schraegstrich weg."""
    u = (url or "").strip().lower()
    for p in ("https://", "http://"):
        if u.startswith(p):
            u = u[len(p):]
    if u.startswith("www."):
        u = u[4:]
    return u.rstrip("/")


def _quelle_traegt_das_verdict(row: dict, quellen_label: str,
                               evidence) -> bool | None:
    """Ruht das Verdict auf DIESER Quelle? ``None`` = nicht entscheidbar.

    Der Zaehlweisen-Guard wertete ab, sobald IRGENDEINE abgerufene Quelle
    mehrere Zaehlweisen deklariert — auch wenn das Verdict gar nicht auf
    ihr ruht. Live am 28.10.2026 gegen prod gemessen:

        "Welcher ist der höchste Berg Österreichs?"  mixed @ 0,6
        "Wie heißt der höchste Berg in Deutschland?" mixed @ 0,6

    Beide Antworten waren RICHTIG (Großglockner 3.798 m, Zugspitze
    2.962 m, beide aus Wikidata) und benannten die Zaehlweise selbst
    ("Andere Definitionen sind für Österreich nicht relevant"). Der Guard
    haengte trotzdem "Die Behauptung nennt keine davon" an und deckelte.
    Deklariert hatte der Geographie-Mythen-Fakt (Everest/Mauna Kea), der
    zum Thema passt, zur Frage aber nichts beitraegt: Unter den Belegen
    stand er nicht.

    ⚠️ Die naheliegende Regel "die Summary nennt eine Zaehlweise, also ist
    sie eindeutig" wurde gemessen und VERWORFEN: Alle vier Original-
    Ausloeser nennen in ihrer Summary ebenfalls eine ("Die Behauptung
    bezieht sich auf vollendete Morde") — und genau das ist der Fall, den
    der Guard fangen soll. Die Summary trennt die Faelle nicht.

    Was sie trennt, ist die BELEGLAGE (6 von 6 richtig):

        Berg Österreich / Deutschland   Beleg: nur Wikidata      -> nein
        Mauna Kea / Everest, beide      Beleg: Britannica-URL    -> ja
        Mordopfer, beide Richtungen     Beleg: Konsens-URL       -> ja

    Entschieden wird nur, wenn es etwas zu vergleichen gibt: Die Zeile
    braucht eine URL und es muss Belege geben. Sonst ``None`` — dann
    feuert der Guard wie bisher, denn ein nicht entscheidbarer Fall darf
    keinen Waechter stilllegen.
    """
    belege = [e for e in (evidence or []) if isinstance(e, dict)]
    url = (row or {}).get("url") or ""
    if not belege or not url:
        return None
    kern = _url_kern(url)
    if any(_url_kern(e.get("url") or "") == kern for e in belege):
        return True
    # Das Modell schreibt die Quellenbezeichnung selbst und kuerzt sie
    # dabei; ein Treffer auf dem markanten Anfang zaehlt auch. Allein
    # traegt dieses Kriterium nicht (2 der 4 Ausloeser verfehlt es),
    # als Ergaenzung senkt es das Risiko eines stillgelegten Guards.
    marke = (quellen_label or "").split("(")[0].split("+")[0].strip()[:18]
    if marke:
        gesamt = " | ".join((e.get("source") or "") for e in belege).lower()
        if marke.lower() in gesamt:
            return True
    return False


def _claim_ist_vergleichsfrage(claim_lc: str, claim_original: str = "") -> bool:
    """Vergleicht die Behauptung zwei Groessen oder behauptet einen Rang?

    ``claim_original`` ist der Claim in SEINER Schreibung. Ohne ihn
    bleibt nur die Sechs-Wort-Liste ``_SUPERLATIVE_PHRASE`` — die
    Gross-/Kleinschreibung ist das Merkmal, das einen Superlativ von
    einem Substantiv auf -ste trennt (siehe ``nennt_superlativ``).
    """
    if not claim_lc:
        return False
    if vergleich_aus_claim(claim_lc):
        return True
    if _ZW_SUPERLATIV_RE.search(claim_lc):
        return True
    return bool(nennt_superlativ(claim_original))


def _summary_refutes_superlative(claim_lower, summary_lower,
                                 summary_original="", claim=""):
    """True, wenn die Summary den Superlativ einem ANDEREN Land als dem
    Claim-Subjekt zuschreibt oder ihn fürs Claim-Subjekt explizit verneint
    ("… nicht Österreich", "hat nicht die niedrigste …"). Verhindert, dass
    Pattern A/E ein korrektes false/mostly_false fälschlich auf true
    flippen, nur weil die Superlativ-Phrase ("die niedrigste") irgendwo in
    der Summary vorkommt (Bug #52/#81, aufgedeckt im 100-Gap-Claim-Lauf
    2026-06-27; Wortstellungs-/Tausenderpunkt-Lücken gefixt 2026-07-06
    nach dem Mordraten-Drift)."""
    # Tausender-Punkte neutralisieren ("100.000" -> "100000"), damit die
    # [^.]{0,70}-Fenster unten nicht an Zahlen-Punkten abbrechen.
    summary_norm = re.sub(r"(?<=\d)\.(?=\d)", "", summary_lower)
    # Generische Fremd-Attribution ZUERST (QA50D #342) — sie ist nicht auf
    # Geografie angewiesen und muss deshalb VOR der Länder-Vorbedingung
    # laufen. Bis 2026-08-14 stand hier ein `if not claim_countries: return
    # False`, das die Funktion bei jedem Claim ohne Land sofort beendete —
    # also bei genau den Claims, für die die Whitelist ohnehin nichts
    # taugt (Medien, Straßenarten, Produkte, Kategorien).
    if _superlative_attributed_elsewhere(claim_lower, summary_norm,
                                         summary_original):
        return True
    if summary_original and _superlativ_gehoert_anderem(
            claim_lower, summary_original, claim):
        return True
    claim_countries = {c for c in _COMPARISON_COUNTRIES if c in claim_lower}
    if not claim_countries:
        return False
    # Verneinter Claim-Superlativ in deutscher Wortstellung: die Negation
    # steht am Superlativ, nicht am Land ("Deutschland hat NICHT die
    # niedrigste Mordrate"). Eng gefasst auf dasselbe Adjektiv wie im Claim.
    for adj in _SUPERLATIVE_ADJECTIVES:
        if adj in claim_lower and re.search(
                r"\b(?:nicht|keineswegs)\s+(?:die|der|das|den)\s+" + adj,
                summary_norm):
            return True
    # Explizite Verneinung fürs Claim-Subjekt: "… nicht Österreich"
    for c in claim_countries:
        if re.search(r"nicht\s+(?:das\s+|die\s+)?" + re.escape(c), summary_norm):
            return True
    # Counter-Leader: Superlativ-Phrase nahe einem ANDEREN Land
    for c in _COMPARISON_COUNTRIES:
        if c in claim_countries or c not in summary_norm:
            continue
        if (re.search(_SUPERLATIVE_PHRASE + r"[^.]{0,70}" + re.escape(c),
                      summary_norm)
                or re.search(re.escape(c) + r"[^.]{0,70}" + _SUPERLATIVE_PHRASE,
                             summary_norm)):
            return True
        # Dieselbe Naehe-Pruefung ueber die Orthografie. Das Land wird
        # schreibungsunabhaengig gesucht — ``(?i:…)`` nur um den
        # Laendernamen, denn ein globales re.I wuerde die
        # Klein-Bedingung am Adjektiv aufheben und damit genau die
        # Substantive wieder hereinlassen.
        if summary_original:
            land = f"(?i:{re.escape(c)})"
            sup = _SUPERLATIV_ORTHO.pattern
            for muster in (sup + r"[^.]{0,70}" + land,
                           land + r"[^.]{0,70}" + sup):
                treffer = re.search(muster, summary_original)
                if treffer and not any(
                        treffer.group(1).startswith(r)
                        for r in _SUPERLATIV_OHNE_RANG):
                    return True
    return False


# Funktionswörter, die nach einer Attributions-Präposition stehen können,
# aber keine Entität sind ("auf DIESEM Niveau", "in DIESEN Jahren").
_ATTR_STOPWORDS = frozenset((
    "diese", "diesem", "diesen", "dieser", "dieses", "jene", "jenem", "jenen",
    "einem", "einen", "einer", "eines", "ihrer", "ihren", "ihrem", "seine",
    "seinen", "seinem", "seiner", "welche", "welchem", "welchen", "denen",
    "ersten", "zweiten", "dritten", "letzten", "beiden", "allen", "aller",
    "vielen", "manchen", "anderen", "andere", "solchen", "gesamt", "summe",
    "höhe", "hoehe", "folge", "bezug", "sicht", "bereich", "bereichen",
    "ebene", "basis", "grund", "grundlage", "seite", "stelle", "weise",
    "durchschnitt", "schnitt", "vergleich", "zeitraum", "gegensatz",
))


def _attr_stem_match(a, b):
    """Grober Stamm-Vergleich: 'autobahn' ↔ 'autobahnen' gilt als gleich.

    Gleichheit zählt IMMER — sonst fielen kurze Entitätsnamen durch
    ('wien' == 'wien' hat nur 4 Zeichen) und ein berechtigter Confirm
    würde blockiert. Darüber hinaus ist ein Präfix von mindestens 5
    Zeichen nötig: 'auto' vs. 'autor' darf NICHT als gleich gelten.
    Im Zweifel kein Match — das führt zur Refutation und damit dazu,
    dass das rohe LLM-Label stehen bleibt (sichere Richtung).
    """
    if a == b:
        return True
    n = min(len(a), len(b), 6)
    return n >= 5 and (a[:n] == b[:n])


# --- Wem gehoert der Superlativ? (27.12.2026) -----------------------------
# Live an evidora.eu: "Im Burgenland war die Zustimmung zur Wehrpflicht 2013
# am hoechsten". Das Modell gab richtig ``false``, die Begruendung sagte
# "... waehrend Vorarlberg mit 66,2 % die hoechste Zustimmung ... hatte", und
# Pattern A machte ``true`` daraus. Zwei Luecken:
#
#   1. ``_superlative_attributed_elsewhere`` sucht den Traeger nur HINTER dem
#      Superlativ ("die hoechste Quote hat X"). Die haeufigste Stellung ist
#      die andere: "X hat die hoechste Quote". Davor sah nur der
#      Laender-Zweig nach, und der kennt keine Bundeslaender.
#   2. Der GEGENTEILIGE Superlativ galt als Bestaetigung: "Graz hat die
#      niedrigste Belastung" bestaetigte "Graz hat die hoechste Belastung".
#
# Im Zweifel gilt der Superlativ als fremd: Dann bleibt das Label des Modells
# stehen. Ein falsches ``true`` ist der teurere Fehler (siehe Pattern B2).
_SUPERLATIV_UNTEN = ("niedrigste", "geringste", "schlusslicht")
_SUPERLATIV_OBEN = ("höchste", "größte", "meiste", "stärkste", "spitzenreiter",
                    "an erster stelle", "an der spitze", "rang #1")

# Ein Teilsatz endet an Satzzeichen (nicht in "66,2") und vor einem
# Gegensatz. "und" trennt nicht: "X lag bei 66 % und hatte die hoechste ...".
_TEILSATZ_GRENZE = re.compile(
    r"[;:,](?!\d)|\s[–—]\s|\b(?:während|wohingegen|wogegen|aber|jedoch|"
    r"hingegen|sondern)\b", re.I)
# Abkuerzungen beenden keinen Satz. Ohne die Wortgrenze davor galt
# auch "Bilanz." als "z.".
_SATZ_GRENZE = re.compile(
    r"(?<!\d)(?<!\bMio)(?<!\bMrd)(?<!\bTsd)(?<!\bca)(?<!\bz)(?<!\bB)"
    r"(?<!\bNr)(?<!\bSt)[.!?]\s+|(?<=\d)[.!?]\s+(?=[A-ZÄÖÜ])")

# "mit 22,4 Mio. Euro", "57 Sitzen": Messwerte, keine Traeger. Die Ziffer in
# "Ö3" oder "Covid-19" gehoert zum Namen.
_MESSWERT = re.compile(
    r"(?:\bmit\s+(?:[\w-]+\s+){0,3}?)?[~<>]?(?<![\w-])\d[\d.,/]*\s*"
    r"(?:(?:Mio|Mrd|Tsd)\.?|Millionen|Milliarden)?\s*"
    r"(?:[%€°]|[A-ZÄÖÜ][\w³²-]*)?")
_QUELLENANGABE = re.compile(
    r"\b(?:laut|gemäß|lt\.)\s+(?:de[rmsn]\s+)?[\w-]+", re.I)
_VERHAELTNISWORT_DAVOR = re.compile(
    r"\b(?:in|im|an|am|auf|bei|beim|von|vom|für|unter|zu|zur|zum|aus|nach|"
    r"seit|mit|neben|vor|innerhalb)\s+(?:(?:de[rmsn]|die|das|allen)\s+)?"
    r"(?:[a-zäöüß]+e[nrms]?\s+)?$", re.I)
# "die Inserate DER OEFFENTLICHEN HAND": Beifuegung, nicht Satzgegenstand.
_BEIFUEGUNG_DAVOR = re.compile(
    r"(?:[A-ZÄÖÜ][\w-]+|%)\s+(?:der|des|aller)\s+(?:[a-zäöüß]+e[nrs]\s+)?$")
# Das Hauptwort direkt hinter dem Superlativ: "die hoechste (oeffentliche)
# ZUSTIMMUNG" — die gemessene Groesse. "die hoechste aller Laender" hat keins.
_GROESSE_DANACH = re.compile(
    r"(?:\s+(?!aller\b|der\b|unter\b|über\b)[a-zäöüß]+e[nrs]?)*"
    r"\s+([A-ZÄÖÜ][\w-]+)")

# Der Teilsatz beginnt mit dem Superlativ, der Traeger folgt dem Verb:
# "An erster Stelle liegt die INDUSTRIE", "Die meisten Antraege stellten 2024
# SYRER". Bewusst ohne Verbliste; das Hauptwort muss direkt anschliessen.
_TRAEGER_NACH_VERB = re.compile(
    r"\s+[a-zäöüß]+\s+(?:(?:im\s+Jahr\s+)?\d{4}\s+)?"
    r"(?:(?:die|der|das|den)\s+)?(?:[a-zäöüß]+e[nrs]?\s+)?"
    r"([A-ZÄÖÜ][\w-]+)")

# "nicht die hoechste", "nicht der Spitzenreiter", "nicht mehr an der Spitze"
_VERNEINT_DAVOR = re.compile(
    r"\b(?:(?:nicht|keineswegs)(?:\s+(?:mehr|länger))?"
    r"(?:\s+(?:die|der|das|den))?|kein(?:e[nrs]?)?)\s*$", re.I)

_JAHR = re.compile(r"(?<![\d.,])(?:19|20)\d\d(?![\d.,]\d|\d)")

# Grossgeschrieben, aber nie Traeger: Satzanfaenge, Rangwoerter, Monate.
_KEIN_TRAEGER = frozenset((
    "der", "die", "das", "den", "dem", "des", "ein", "eine", "einen", "einem",
    "in", "im", "an", "am", "auf", "bei", "beim", "von", "vom", "für", "unter",
    "zu", "zur", "zum", "aus", "nach", "seit", "mit", "laut", "gemäß", "auch",
    "es", "er", "sie", "dies", "damit", "dabei", "davon", "dort", "hier",
    "nicht", "nur", "somit", "daher", "tatsächlich", "insgesamt", "allerdings",
    "bundesweit", "österreichweit", "europaweit", "weltweit", "aktuell",
    "zwar", "doch", "denn", "da", "weil", "wobei", "obwohl", "innerhalb",
    "rang", "platz", "abstand", "spitze",
    "januar", "jänner", "februar", "märz", "april", "mai", "juni", "juli",
    "august", "september", "oktober", "november", "dezember",
)) | _ATTR_STOPWORDS | _G2_NON_ENTITIES


def _traeger_im_teilsatz(teil, groesse, praedikativ):
    """Die Namen, denen der Superlativ hinter ``teil`` gehoeren kann.

    Jeder Name ist eine Liste benachbarter Hauptwoerter: "Die Zeitung Krone"
    ist EIN Name aus zwei Woertern.

    "X hat die hoechste Quote" -> der Satzgegenstand X.
    "Die Quote ist bei X die hoechste" (praedikativ) -> das X hinter dem
    Verhaeltniswort; der Satzgegenstand ist dort die gemessene Groesse.
    Fehlt die bevorzugte Form, gilt die andere. "in Oesterreich" ist ein
    Rahmen, kein Traeger; Laender-Claims prueft der Aufrufer vorher.
    """
    teil = re.sub(r"\([^)]*\)", " ", teil)
    teil = _QUELLENANGABE.sub(" ", _MESSWERT.sub(" ", teil))
    gegenstand, umstand, ende = [], [], None
    for m in re.finditer(r"(?<![\w-])[A-ZÄÖÜ][\w-]+", teil):
        wort, davor = m.group().lower(), teil[:m.start()]
        if wort in _KEIN_TRAEGER or (
                groesse and _attr_stem_match(wort, groesse)):
            continue
        if _BEIFUEGUNG_DAVOR.search(davor):
            continue
        if _VERHAELTNISWORT_DAVOR.search(davor):
            if wort not in _AT_BUNDESLAENDER + _COMPARISON_COUNTRIES:
                umstand = [[wort]]        # der naechste am Superlativ
        elif ende is not None and not teil[ende:m.start()].strip():
            gegenstand[-1].append(wort)
            ende = m.end()
        else:
            gegenstand.append([wort])
            ende = m.end()
    if praedikativ:
        return umstand or gegenstand
    return gegenstand or umstand


def _superlativ_gehoert_anderem(claim_lower, summary_original, claim=""):
    """Bestaetigt die Begruendung den Superlativ des Claims NICHT?

    True, wenn kein Superlativ derselben Richtung vorkommt oder wenn einer
    davon verneint ist, fuer ein anderes Jahr gilt oder einen Traeger hat, den
    der Claim nicht nennt. Der Traeger steht meist davor ("X hat die hoechste
    Quote"), sonst direkt hinter dem Verb ("Die hoechste Quote hat X"). Ist
    keiner erkennbar, entscheiden die uebrigen Pruefungen des Aufrufers.

    ``claim`` ist der Claim in Originalschreibung; an ihr sind seine Namen
    erkennbar ("Zeitung Heute").
    """
    claim_unten = any(w in claim_lower for w in _SUPERLATIV_UNTEN)
    claim_oben = any(w in claim_lower for w in _SUPERLATIV_OBEN)
    claim_woerter = normalisiere(claim_lower).split()
    entitaeten = _claim_entities(claim_lower)
    klein = summary_original.lower()
    claim_jahre = set(_JAHR.findall(claim_lower))

    def im_claim(wort):
        # "Herz-Kreislauf-Erkrankungen": jeder Teil muss im Claim stehen.
        # "SUV"/"SUVs", "Wien"/"Wiens": das s ist Beugung.
        return all(any(_attr_stem_match(teil, w)
                       or teil.rstrip("s") == w.rstrip("s")
                       for w in claim_woerter)
                   for teil in normalisiere(wort).split())

    claim_namen = _traeger_im_teilsatz(claim, "", False) if claim else []

    def name_im_claim(name):
        # Live am 27.12.2026: Claim "Die Zeitung HEUTE", Begruendung "Die
        # Zeitung KRONE". Das geteilte Gattungswort macht sie nicht gleich.
        treffer = [w for w in name if im_claim(w)]
        if not treffer or len(treffer) == len(name):
            return bool(treffer)
        verwandt = [n for n in claim_namen
                    if any(_attr_stem_match(a, b) for a in n for b in treffer)]
        if not verwandt:                  # Claim kleingeschrieben
            return im_claim(name[-1])
        # "Krone" / "Zeitung Krone" ist derselbe Name; haben beide Seiten
        # ein eigenes Wort uebrig, sind es zwei.
        return any(all(any(_attr_stem_match(a, b) for b in name) for a in n)
                   for n in verwandt)

    stellen = []
    for m in re.finditer(_SUPERLATIVE_PHRASE + r"|\brang #1\b",
                         summary_original, re.I):
        phrase = m.group().lower()
        unten = any(w in phrase for w in _SUPERLATIV_UNTEN)
        if claim_unten if unten else claim_oben:
            danach = _GROESSE_DANACH.match(summary_original, m.end())
            stellen.append((m, phrase, danach))
    if not stellen:
        return True
    # "X hat den groessten Anstieg, Y die meisten Emissionen": Nennt eine
    # Stelle die Groesse des Claims, zaehlen Superlative anderer Groessen
    # nicht mit.
    if any(d and im_claim(d.group(1).lower()) for _, _, d in stellen):
        stellen = [x for x in stellen
                   if not x[2] or im_claim(x[2].group(1).lower())]

    bestaetigt = False
    for m, phrase, danach in stellen:
        saetze = _SATZ_GRENZE.split(summary_original[:m.start()])[-2:]
        teile = _TEILSATZ_GRENZE.split(saetze[-1])
        groesse = danach.group(1).lower() if danach else ""
        if _VERNEINT_DAVOR.search(teile[-1]):
            namen = _traeger_im_teilsatz(teile[-1], groesse, False)
            if namen and not name_im_claim(namen[0]):
                continue                  # verneint fuer jemand anderen
            return True
        bestaetigt = True
        rest = re.sub(r"\s*\([^)]*\)", "", summary_original[
            danach.end() if danach else m.end():])
        jahre = set(_JAHR.findall(
            teile[-1] + _TEILSATZ_GRENZE.split(_SATZ_GRENZE.split(rest)[0])[0]))
        if claim_jahre and jahre and not claim_jahre & jahre:
            return True                   # "2022 am hoechsten", nicht 2023
        if re.fullmatch(r"\s*(?:(?:die|der|das|den)\s+)?", teile[-1], re.I):
            # Teilsatz beginnt mit dem Superlativ, der Traeger folgt.
            folgt = _TRAEGER_NACH_VERB.match(rest)
            if folgt and folgt.group(1).lower() in _G2_NON_ENTITIES:
                # "... hatten Personen mit PFLICHTSCHULABSCHLUSS"
                folgt = re.match(
                    r"\s+(?:mit|ohne|aus|in|im|über|unter)\s+"
                    r"(?:[a-zäöüß]+\s+)?([A-ZÄÖÜ][\w-]+)",
                    rest[folgt.end():])
            if folgt:
                wort = folgt.group(1).lower()
                if wort not in _KEIN_TRAEGER and not im_claim(wort):
                    return True
            continue

        naechste = entitaeten and _nearest_entity_before(klein, m.start())
        if naechste and _value_attributed_elsewhere(
                klein, m.start(), entitaeten):
            return True
        if naechste and naechste != "österreich":
            continue                      # Land des Claims, nichts zu klaeren

        praedikativ = not danach and phrase.startswith(
            ("die ", "der ", "das ", "den "))
        # "Klagenfurt kam auf 24. Das ist die hoechste ..." meint den Satz
        # davor; weiter zurueck wird nicht gesucht.
        for teil in reversed(_TEILSATZ_GRENZE.split(saetze[0]) + teile
                             if len(saetze) > 1 else teile):
            traeger = _traeger_im_teilsatz(teil, groesse, praedikativ)
            if traeger:
                # "Norwegen fuehrt den Pressefreiheits-Index an und ist ...":
                # Das Thema teilt der Satz mit dem Claim, das Land nicht.
                fremdes_land = entitaeten and any(
                    k in _AT_BUNDESLAENDER + _COMPARISON_COUNTRIES
                    and k not in entitaeten for name in traeger for k in name)
                # Der erste Name ist der Satzgegenstand; spaetere sind meist
                # das Thema, das der Satz ohnehin mit dem Claim teilt.
                if fremdes_land or not name_im_claim(traeger[0]):
                    return True
                break
    return not bestaetigt


def _superlative_attributed_elsewhere(claim_lower, summary_norm,
                                      summary_original=""):
    """True, wenn die Summary den Superlativ per Attributions-Präposition
    einer Entität zuschreibt, die im Claim GAR NICHT vorkommt.

    QA50D #342 (2026-08-14): Claim „Die meisten tödlichen Verkehrsunfälle in
    Österreich passieren auf der Autobahn", Summary „… Die meisten Getöteten
    entfielen auf Landesstraßen B … mit 142 Fällen (40,5 %)" — die Summary
    WIDERLEGT den Claim, aber die drei bisherigen Zweige sahen es nicht: sie
    prüfen Fremd-Attribution ausschließlich gegen eine Whitelist aus Ländern
    und Bundesländern. Straßenarten, Altersgruppen, Berufsgruppen, Produkte
    oder Kategorien waren unsichtbar. Im Container isoliert belegt: dieselbe
    Summary mit „Deutschland" statt „Landesstraßen B" lieferte True.

    Das ist strukturell dieselbe Überanpassung wie bei Pattern G vor G2 —
    das Muster wurde in der Geografie-Domäne gebaut und kannte nur sie.

    Bewusst attributions-GEBUNDEN statt fenster-basiert: gesucht wird der
    Kandidat direkt hinter einer Präposition ('entfielen AUF Landesstraßen',
    'gehen AN Heute'). Ein blosses 70-Zeichen-Fenster würde bei „Die Krone
    erhält die meisten Inserate, gefolgt von Heute" fälschlich refuten.

    Fehlerkosten sind asymmetrisch und erlauben diese Großzügigkeit: ein
    True verhindert lediglich den Confirm-Override, das rohe LLM-Label
    bleibt stehen. Ein False-Negative würde dagegen ein korrektes 'false'
    auf 'true' kippen — genau der Fehler, den #342 zeigte.
    """
    claim_tokens = [w for w in re.findall(r"[a-zäöüß-]{4,}", claim_lower)]
    # Die Fenster kommen aus ZWEI Quellen: der Sechs-Wort-Liste auf dem
    # normalisierten Text und der Orthografie-Pruefung auf dem Original.
    # Beide liefern nur noch das Fenster, das danach kleingeschrieben
    # wird — so muessen die Offsets der zwei Fassungen nicht aufeinander
    # passen (``summary_norm`` entfernt Tausenderpunkte und ist deshalb
    # kuerzer als das Original).
    fenster = [summary_norm[m.end():m.end() + 90]
               for m in re.finditer(_SUPERLATIVE_PHRASE, summary_norm)]
    if summary_original:
        fenster += [summary_original[m.end():m.end() + 90].lower()
                    for m in _SUPERLATIV_ORTHO.finditer(summary_original)
                    if not any(m.group(1).startswith(r)
                               for r in _SUPERLATIV_OHNE_RANG)]
    for window in fenster:
        window = re.split(r"[.;]", window)[0]
        for am in re.finditer(
                # (a) Präpositional: "… entfielen AUF Landesstraßen"
                r"\b(?:auf|bei|an|in|für|fuer)\s+"
                r"(?:die|der|den|das|dem|des)?\s*([a-zäöüß-]{4,})"
                # (b) Verb-Zweitstellung mit vorangestelltem Objekt:
                #     "Die meisten Filialen BETREIBT Spar" — im Deutschen
                #     genauso häufig wie die präpositionale Form. Bewusst
                #     eine enge Verb-Whitelist statt „irgendein Wort nach
                #     dem Superlativ", damit der Guard nicht bei jedem
                #     Nebensatz anschlägt.
                r"|\b(?:hat|hatte|haben|hatten|hält|haelt|erhält|erhaelt|"
                r"erhielt|erhielten|bekommt|bekommen|bekam|bekamen|betreibt|"
                r"verzeichnet|verzeichnete|verzeichnen|erreichte|erzielte|"
                r"stellt|stellte|stellen|liefert|meldet|meldete|führt|"
                r"fuehrt|entfallen|entfielen|gehen|ging|gingen)\s+"
                r"(?:die|der|den|das|dem|des)?\s*([a-zäöüß-]{4,})", window):
            cand = am.group(1) or am.group(2)
            if not cand or cand in _ATTR_STOPWORDS or cand in _G2_NON_ENTITIES:
                continue
            if any(_attr_stem_match(cand, t) for t in claim_tokens):
                break  # dem Claim-Subjekt zugeschrieben — kein Widerspruch
            return True
    return False


# --- Konfidenz-Deckel bei duenner Beleglage ------------------------------
# Stand 27.9.2026, nachgerechnet auf 180 Live-Laeufe aus ZWEI unabhaengigen
# Batterien (QA50F+QA50G+HART40 = 140, HART40-B = 40). Auf den BESTIMMTEN
# Labels, wo der Dienst eine Behauptung aufstellt:
#
#                     Korpus 1        Korpus 2 (unabhaengig)   beide
#   Konfidenz  AUC      0,604            0,483                 0,624
#   Belegzahl  AUC      0,643            0,489                 0,595
#
# ZWEI Befunde, beide wichtig:
#
# 1. Die Konfidenz traegt kein Signal. Das repliziert: In beiden Korpora
#    liegen richtige und falsche Verdicts gleichauf (0,902/0,898 bzw.
#    0,830/0,836). Der Deckel bleibt deshalb noetig.
#
# 2. Die ABSTUFUNG nach Belegzahl repliziert NICHT. Sie sah auf 4 Negativen
#    nach AUC 0,753 aus, auf 11 nach 0,643 — und auf dem unabhaengigen
#    Korpus nach 0,489, also Muenzwurf. Die Trefferquoten ueber alle 180:
#
#        1 Beleg   79,1 %  (n=43)
#        2 Belege  75,0 %  (n=24)   <- NIEDRIGER als bei einem Beleg
#        3 Belege  81,2 %  (n=16)
#       4+ Belege 100,0 %  (n=17)
#
#    Die Monotonie, auf der die Stufen 0,80/0,85/0,90 beruhten, gibt es
#    nicht. Was bleibt, ist EIN Unterschied: unter vier Belegen rund 75-81 %,
#    ab vier Belegen kein Fehlschlag. Genau das bildet der Deckel jetzt ab —
#    eine Stufe statt drei, weil die Daten keine drei hergeben.
_KONFIDENZ_DECKEL_DUENN = 0.85     # 1-3 Belege: gemessen 75-81 % richtig
_KONFIDENZ_DECKEL_LEER = 0.50      # 0 Belege bei bestimmtem Label; n=1,
                                   # faengt ohnehin der Beleg-Guard (#166)
_BESTIMMTE_LABELS = ("true", "false", "mostly_true", "mostly_false")


def deckel_fuer(anzahl_belege: int) -> float | None:
    """Obergrenze der Konfidenz fuer diese Beleglage, oder None ab 4 Belegen.

    Eine Stufe, keine Abstufung: Die feinere Staffelung war nicht
    replizierbar (siehe Messung oben).
    """
    if anzahl_belege >= 4:
        return None
    if anzahl_belege <= 0:
        return _KONFIDENZ_DECKEL_LEER
    return _KONFIDENZ_DECKEL_DUENN


#: "bestaetigen, dass …" / "belegen, dass …" — ein Bejahungs-Verb mit
#: dass-Satz. Der dass-Satz entscheidet, nicht das Verb (siehe
#: :func:`summary_bejaht_per_dass_satz`).
_SF_BEJAHUNG_RE = re.compile(r"\b(?:bestaetig\w*|beleg\w*|zeig\w*)\s*,?\s*dass\b")
_SF_VERNEINUNG = frozenset({
    "nicht", "kein", "keine", "keinen", "keinem", "keiner", "keines",
    "keineswegs", "nie", "niemals",
})
#: Fuellwoerter, die keine Claim-Inhalte sind.
_SF_STOPP = frozenset({
    "der", "die", "das", "den", "dem", "des", "ein", "eine", "einer",
    "eines", "einem", "und", "oder", "ist", "sind", "war", "waren", "hat",
    "haben", "wird", "werden", "dass", "als", "auch", "nur", "sich",
    "bei", "fuer", "ueber", "nach", "aus", "vom", "von", "zur", "zum",
})


def _sf_inhaltswoerter(text: str) -> set:
    return {w for w in re.findall(r"[a-zäöüß]{4,}", normalisiere(text.lower()))
            } - _SF_STOPP


def summary_bejaht_per_dass_satz(claim: str, summary: str) -> bool:
    """Bejaht die Summary den Claim mit "bestaetigen, dass …"?

    Der STRUKTURELL-FALSCH-Override brauchte bis zum 26.10.2026 eine von
    zwoelf festen Wendungen ("ist korrekt", "wird bestaetigt", …). Live
    gemessen an genau dem Claim, dessen Daten einen Tag vorher korrigiert
    wurden:

        Claim:   "Vaeter nehmen in Oesterreich selten Karenz."   (wahr)
        Modell:  true @ 0.95
        Summary: "… Beide Messgroessen BESTAETIGEN, DASS Vaeter in
                  Oesterreich selten Karenz nehmen."
        geliefert: mostly_false @ 0.85

    Die Wortliste kannte "wird bestaetigt" und "bestaetigt dies", nicht die
    aktive Mehrzahl mit dass-Satz. Der Override sah keine Bestaetigung,
    hielt den STRUKTURELL-Marker eines ANDEREN Satzes fuer einschlaegig
    (Verhaeltnis 2/10 = 20 %, also oberhalb der Tier-1-Schwelle) und
    ueberschrieb ein richtiges Label. Dieselbe Lehre wie #140/#141:
    Formulierungen aufzaehlen scheitert.

    Nicht das Verb entscheidet, sondern der DASS-SATZ. Ein erster Versuch,
    nur den Wortstamm zu nehmen, war messbar schlechter: Von 98
    QA50I-Summaries kamen zwei neu dazu, und beide hatten das Label
    ``false`` — "… bestaetigen, dass Homoeopathie KEINE Wirkung hat" und
    "Mammographien sind NICHT verboten". Dort bejaht der dass-Satz das
    GEGENTEIL des Claims. Deshalb zwei Bedingungen:

    1. Im dass-Satz steht keine Verneinung.
    2. Der dass-Satz wiederholt den Claim — mindestens zwei und mindestens
       die Haelfte seiner Inhaltswoerter.

    So gemessen an denselben 98 Summaries: EIN neuer Treffer, und der traegt
    das Label ``true`` — "Die UNHCR-Daten zeigen, dass die Zahl der
    Binnenvertriebenen …" bejaht den Claim wirklich. Die beiden
    ``false``-Faelle von oben fallen an der Verneinungs-Wache. Der Live-Fall
    wird erkannt.
    """
    if not claim or not summary:
        return False
    claim_woerter = _sf_inhaltswoerter(claim)
    if len(claim_woerter) < 2:
        return False
    summary_n = normalisiere(summary.lower())
    for m in _SF_BEJAHUNG_RE.finditer(summary_n):
        klausel = summary_n[m.end():m.end() + 220]
        if set(re.findall(r"[a-z]+", klausel)) & _SF_VERNEINUNG:
            continue
        gemeinsam = claim_woerter & _sf_inhaltswoerter(klausel)
        if len(gemeinsam) >= 2 and len(gemeinsam) / len(claim_woerter) >= 0.5:
            return True
    return False


def apply_verdict_postprocessing(result, source_results, original_claim):
    # STRUKTURELL FALSCH post-processing override (Defense-in-Depth):
    # If curated packs delivered a STRUKTURELL FALSCH marker but the LLM
    # returned true/mostly_true anyway, enforce mostly_false programmatically.
    # This catches cases where the LLM ignores the prompt rule despite seeing
    # the marker — known Mistral behavioral issue for nuanced legal/factual claims.
    #
    # RELEVANCE GUARD (2026-05-25): The override must NOT fire when the
    # STRUKTURELL source addresses a DIFFERENT sub-claim than the user asked.
    # Example: User asks "Werther-Effekt führt zu Suiziden" (TRUE) but
    # mental_health_pack's "Über Suizid darf man nicht reden ist FALSE"
    # marker fires because it matches via cosine — false positive.
    # Guard: If LLM summary CONFIRMS the claim (using broader detection),
    # the STRUKTURELL source is likely a topic-mismatch → skip override.
    if result.get("verdict") in ("true", "mostly_true"):
        has_struct_marker = False
        struct_sources_count = 0
        total_results_count = 0
        struct_themen: list = []
        for source_data in source_results:
            if not isinstance(source_data, dict):
                continue
            for r in source_data.get("results", []):
                total_results_count += 1
                dv = r.get("display_value", "")
                if isinstance(dv, str) and "STRUKTURELL FALSCH:" in dv:
                    has_struct_marker = True
                    struct_sources_count += 1
                    struct_themen.append(str(
                        r.get("topic") or r.get("indicator")
                        or source_data.get("source") or "?"))
        if has_struct_marker:
            # Relevance guard: check if LLM summary confirms the claim.
            # If yes, the STRUKTURELL source likely addresses a different
            # sub-claim (topic mismatch via cosine similarity).
            summary_lc = result.get("summary", "").lower()
            summary_confirms_claim = any(p in summary_lc for p in (
                "ist korrekt", "trifft zu", "ist zutreffend",
                "ist richtig", "tatsächlich", "wird bestätigt",
                "bestätigt dies", "stimmt", "ist belegt",
                "ist faktisch korrekt", "faktisch richtig",
                "ist wissenschaftlich belegt",
            ))
            # Also detect "Behauptung, dass ..., ist korrekt" patterns
            # where comma-separated clauses interrupt the match
            import re
            if not summary_confirms_claim:
                summary_confirms_claim = bool(re.search(
                    r"behauptung.{0,120}ist (korrekt|richtig|zutreffend|wahr|belegt)",
                    summary_lc
                ))
            # "… bestaetigen, DASS <der Claim>" — die Wortliste oben kannte
            # nur "wird bestaetigt" und "bestaetigt dies". Siehe
            # summary_bejaht_per_dass_satz(): live am 26.10.2026 wurde ein
            # richtiges 'true' zu 'mostly_false', weil diese Form fehlte.
            if not summary_confirms_claim:
                summary_confirms_claim = summary_bejaht_per_dass_satz(
                    original_claim or "", result.get("summary", ""))
            # Dominance check (2026-05-25 v2): Two-tier guard:
            # Tier 1: If STRUKTURELL ratio < 15%, this is ALWAYS a
            #   topic mismatch (e.g., 1/58 = 1.7% — one unrelated
            #   pack matched via cosine). Skip override unconditionally.
            # Tier 2: If ratio 15-50% AND summary confirms claim,
            #   likely topic mismatch. Skip override.
            # Override fires when: ratio ≥ 50% (dominant) OR
            #   ratio 15-50% but summary doesn't confirm.
            struct_ratio = struct_sources_count / max(total_results_count, 1)
            if struct_ratio < 0.15:
                # Tier 1: extremely low ratio — certainly a mismatch
                logger.warning(
                    f"STRUKTURELL FALSCH override SKIPPED (Tier 1): "
                    f"ratio {struct_sources_count}/{total_results_count} "
                    f"= {struct_ratio:.1%} < 15%. Almost certainly a "
                    f"topic mismatch via cosine. Keeping LLM verdict "
                    f"'{result.get('verdict')}' @ {result.get('confidence')}."
                )
                _schatten_eintrag("Tier 1", result, struct_sources_count,
                                  total_results_count, struct_themen)
            elif summary_confirms_claim and struct_ratio < 0.5:
                # Tier 2: low ratio + summary confirms → mismatch
                logger.warning(
                    f"STRUKTURELL FALSCH override SKIPPED (Tier 2): "
                    f"LLM summary confirms claim + ratio "
                    f"{struct_sources_count}/{total_results_count} "
                    f"= {struct_ratio:.0%} < 50%. Likely topic mismatch. "
                    f"Keeping LLM verdict "
                    f"'{result.get('verdict')}' @ {result.get('confidence')}."
                )
                _schatten_eintrag("Tier 2", result, struct_sources_count,
                                  total_results_count, struct_themen)
            elif (struct_ratio < 0.5
                    and _claim_negates_negative_predicate(
                        (original_claim or "").lower())):
                # Tier 2b (QA50B #48, 2026-07-12): Der Claim VERNEINT ein
                # negatives Prädikat ("so schlecht ist die ÖBB-Pünktlich-
                # keit gar nicht") — er zeigt in DIESELBE Richtung wie der
                # Mythos-widerlegende Marker. LLM-true ist dann korrekt;
                # der Override würde invertieren. Tier 2 griff nicht, weil
                # die Summary datenbasiert bestätigt ("94,2 %, sehr gut")
                # statt mit expliziter "ist korrekt"-Phrase.
                logger.warning(
                    f"STRUKTURELL FALSCH override SKIPPED (Tier 2b): "
                    f"claim negates a negative predicate (anti-myth "
                    f"direction) + ratio {struct_sources_count}/"
                    f"{total_results_count} = {struct_ratio:.0%} < 50%. "
                    f"Keeping LLM verdict "
                    f"'{result.get('verdict')}' @ {result.get('confidence')}."
                )
                _schatten_eintrag("Tier 2b", result, struct_sources_count,
                                  total_results_count, struct_themen)
            elif STRUKTURELL_OVERRIDE_MODUS != "aktiv":
                # Schattenbetrieb (siehe STRUKTURELL_OVERRIDE_MODUS oben):
                # entschieden ist, aber das Verdict bleibt das des Modells.
                logger.warning(
                    f"STRUKTURELL FALSCH override (SCHATTEN): wuerde "
                    f"'{result.get('verdict')}' @ {result.get('confidence')} "
                    f"auf 'mostly_false' @ 0.85 setzen (ratio "
                    f"{struct_sources_count}/{total_results_count} = "
                    f"{struct_ratio:.0%}). Verdict bleibt."
                )
                _schatten_eintrag("wuerde feuern", result, struct_sources_count,
                                  total_results_count, struct_themen)
            else:
                _schatten_eintrag("gefeuert", result, struct_sources_count,
                                  total_results_count, struct_themen)
                old_verdict = result["verdict"]
                old_conf = result.get("confidence", 0)
                result["verdict"] = "mostly_false"
                result["confidence"] = 0.85
                result["_struct_override_fired"] = True  # explicit flag
                logger.warning(
                    f"STRUKTURELL FALSCH override: LLM returned "
                    f"'{old_verdict}' @ {old_conf} despite STRUKTURELL "
                    f"FALSCH marker in sources (ratio {struct_sources_count}/"
                    f"{total_results_count} = {struct_ratio:.0%}). "
                    f"Enforcing 'mostly_false' @ 0.85."
                )

    # Cap confidence for unverifiable verdicts
    if result.get("verdict") == "unverifiable" and result.get("confidence", 0) > 0.15:
        logger.warning(
            f"Capping confidence from {result['confidence']} to 0.15 for unverifiable verdict"
        )
        result["confidence"] = 0.15

    # --- Wikipedia-only + normativer Term → mixed statt unverifiable ---
    # (Bugs #39/#40, 2026-06-04)
    # Wenn das LLM "unverifiable" sagt, aber Wikipedia eine klare
    # Klassifikation liefert (sichtbar in der Summary), sollte das
    # Verdict "mixed" sein — Wikipedia liefert ja Kontext zum Zitieren.
    from services.confidence_calibration import (
        _is_wikipedia_only, _claim_has_normative_term,
        NORMATIVE_POLITICAL_TERMS,
    )
    if (result.get("verdict") == "unverifiable"
            and _claim_has_normative_term(original_claim)):
        # Check if summary contains a Wikipedia classification
        _summary_lc = result.get("summary", "").lower()
        _has_wp_classification = any(t in _summary_lc for t in (
            "wikipedia", "laut de-wikipedia", "laut en-wikipedia",
            "wikipedia bezeichnet", "wikipedia klassifiziert",
            "wikipedia sagt", "wikipedia beschreibt",
            "sozialdemokrati", "rechtsextrem", "rechtspopulist",
            "linksextrem", "populistisch", "faschistisch",
            "konservativ", "liberal", "christdemokrat",
        ))
        if _has_wp_classification:
            logger.warning(
                f"Wikipedia-normative-term guard: LLM returned "
                f"'unverifiable' for normative-term claim, but "
                f"summary contains Wikipedia classification. "
                f"Overriding to 'mixed' @ 0.50."
            )
            result["verdict"] = "mixed"
            result["confidence"] = 0.50

    # --- AMS/ILO Dual-Methodik-Guard (Bug #63, 2026-06-04) ---
    # AMS/ILO guard moved to AFTER consistency check (see below line ~1380).
    import re
    _claim_lc = (original_claim or "").lower()

    # Consistency check: detect when summary text contradicts verdict.
    # Extended 2026-05-25: broader pattern detection including comma-
    # separated clauses ("Behauptung, dass X, ist korrekt") and
    # German indirect-speech patterns.
    # Extended 2026-06-04: detect factual-content-confirms-claim even
    # when LLM conclusion says "falsch" (Bug #47 Krone, #51 Wien).
    summary_lower = result.get("summary", "").lower()
    claim_lower = (original_claim or "").lower()
    verdict = result.get("verdict", "")
    verdict_from_summary = None

    # Check for explicit verdict statements in summary
    # (2026-06-04: split into 4 tiers: true, mostly_true, mostly_false, false)
    true_patterns = [
        "behauptung ist daher wahr", "behauptung ist wahr",
        "behauptung ist korrekt", "behauptung ist richtig",
        "claim is true", "claim is correct", "therefore true",
        "ist faktisch korrekt", "ist faktisch richtig",
        "ist sachlich korrekt", "ist sachlich richtig",
    ]
    mostly_true_patterns = [
        "ist größtenteils richtig", "ist überwiegend richtig",
        "ist größtenteils korrekt", "ist überwiegend korrekt",
        "ist größtenteils wahr", "ist überwiegend wahr",
        "ist im wesentlichen korrekt", "ist im kern richtig",
    ]
    mostly_false_patterns = [
        # "größtenteils falsch" = mostly_false, NOT false!
        # Bug #60/#69: these were in false_patterns, causing
        # false@0.85 when the LLM actually said "mostly false".
        "ist größtenteils falsch", "ist überwiegend falsch",
        "größtenteils nicht korrekt", "überwiegend nicht korrekt",
        "ist größtenteils nicht richtig",
    ]
    false_patterns = [
        "behauptung ist daher falsch", "behauptung ist falsch",
        "behauptung ist nicht korrekt", "behauptung ist nicht richtig",
        "claim is false", "claim is incorrect", "therefore false",
        "ist faktisch falsch", "ist sachlich falsch",
        # Conspiracy-specific strong-false signals (Bug #72)
        "verschwörungsnarrativ ohne", "verschwörungstheorie ohne",
        "unbelegtes verschwörungsnarrativ", "unbelegte verschwörungstheorie",
        "ohne empirische belege",
        # Medical wirksamkeit denial (Bug #82)
        "heilt krebs aber nicht", "heilt krebs jedoch nicht",
        "keine eigenständige heilmethode", "kein heilmittel",
        "keine ausreichende wirksamkeit",
        "bisher keine ausreichende", "nicht nachgewiesen am menschen",
    ]

    if any(p in summary_lower for p in true_patterns):
        verdict_from_summary = "true"
    elif any(p in summary_lower for p in mostly_true_patterns):
        verdict_from_summary = "mostly_true"
    elif any(p in summary_lower for p in false_patterns):
        verdict_from_summary = "false"
    elif any(p in summary_lower for p in mostly_false_patterns):
        verdict_from_summary = "mostly_false"

    # Extended regex: "Behauptung, dass ..., ist korrekt/wahr/richtig"
    if not verdict_from_summary:
        import re
        # Adverb-Toleranz (QA50B #19, 2026-07-12): "ist DAHER falsch" /
        # "ist DAMIT falsch" matchte nicht — verdict_from_summary blieb
        # leer und Pattern A konnte ein korrektes false auf true flippen
        # (Phrasing-Lotterie: mal fing die Regex, mal nicht).
        _ADV = r"(?:daher\s+|damit\s+|somit\s+|also\s+|deshalb\s+)?"
        if re.search(
            r"behauptung.{0,150}ist " + _ADV +
            r"(korrekt|richtig|zutreffend|wahr|belegt)",
            summary_lower
        ):
            verdict_from_summary = "true"
        elif re.search(
            r"behauptung.{0,150}ist " + _ADV +
            r"(falsch|inkorrekt|nicht korrekt|nicht richtig|widerlegt)",
            summary_lower
        ):
            verdict_from_summary = "false"
        # Invertierte Wortstellung: "Damit/Daher/Somit ist die Behauptung
        # falsch" — Verb vor dem Subjekt (2026-07-06, Mordraten-Drift:
        # ohne diesen Zweig blieb verdict_from_summary leer und Pattern A
        # konnte ein korrektes false auf true flippen).
        elif re.search(
            r"ist die behauptung\s+(?:daher\s+|damit\s+|somit\s+|also\s+)?"
            r"(korrekt|richtig|zutreffend|wahr|belegt)",
            summary_lower
        ):
            verdict_from_summary = "true"
        elif re.search(
            r"ist die behauptung\s+(?:daher\s+|damit\s+|somit\s+|also\s+)?"
            r"(falsch|inkorrekt|nicht korrekt|nicht richtig|widerlegt)",
            summary_lower
        ):
            verdict_from_summary = "false"

    # Factual-content consistency (2026-06-04, Bugs #47 + #51):
    # Detect when summary factual content CONFIRMS the claim but
    # verdict is false/mostly_false. This catches cases where the
    # LLM cites correct data ("Krone erhält die meisten", "wärmstes
    # Jahr 2024") but arrives at the wrong conclusion — often caused
    # by unrelated STRUKTURELL markers from other packs pulled in
    # via cosine-similarity.
    if verdict in ("false", "mostly_false") and not verdict_from_summary:
        import re
        factual_confirms = False

        # Pattern A: Superlative/ranking claims where summary
        # explicitly confirms the ranking ("erhält die meisten",
        # "hat die höchste", "ist Spitzenreiter")
        superlative_claim = any(t in claim_lower for t in (
            "meisten", "höchste", "größte", "stärkste",
            "niedrigste", "geringste", "spitzenreiter",
        ))
        # Top-N-Zugehörigkeits-Claims ("zu den fünf größten Gruppen")
        # sind KEINE Superlativ-Claims — Pattern A's Confirm-Logik gilt
        # dort nicht ("der größte" matcht als Substring in "der größten
        # Gruppen" und bestätigt nichts). Zuständig ist Pattern J mit
        # Subjekt-gebundenem Rang (Review-Befund 2026-07-12).
        if re.search(r"(?:zu|unter)\s+den\s+(?:\w+|\d{1,2})\s+größten",
                     claim_lower):
            superlative_claim = False
        if superlative_claim:
            superlative_confirmed = any(t in summary_lower for t in (
                "die meisten", "die höchste", "der größte",
                "die stärkste", "spitzenreiter", "rang #1",
                "an erster stelle", "die niedrigste",
            ))
            # Guard (Bug #52/#81): the superlative phrase appearing in the
            # summary is NOT a confirmation if it is attributed to a
            # different country ("die niedrigste … hat Deutschland") or
            # negated for the claim subject ("nicht Österreich"). Only then
            # does the LLM's correct false/mostly_false survive.
            # Guard 2 (QA50B #19, 2026-07-12): claims that NEGATE their own
            # superlative ("kriegt gar nicht die meisten Inserate") — the
            # summary confirming the superlative REFUTES the negated claim;
            # the LLM's false is correct and must not be flipped.
            # Guard 3 (27.12.2026): "Die meisten X tun Y" ist nur bestaetigt,
            # wenn die Begruendung denselben Satz bejaht; "die meisten" steht
            # auch in "Die meisten X tun also nicht Y".
            if (superlative_confirmed
                    and not _claim_negates_superlative(claim_lower)
                    and not meisten_satz_offen(
                        original_claim or "",
                        result.get("summary", "") or "")
                    and not _summary_refutes_superlative(
                        claim_lower, summary_lower,
                        result.get("summary", "") or "",
                        original_claim or "")):
                factual_confirms = True
                logger.info(
                    f"Factual-content consistency: superlative claim "
                    f"confirmed in summary but verdict='{verdict}'"
                )

        # Pattern B: Record-year claims where summary confirms
        # the claimed year IS the record year
        if not factual_confirms:
            record_match = re.search(
                r"wärmst\w* jahr[^.]{0,40}?(\d{4})", summary_lower
            )
            if record_match:
                record_year = record_match.group(1)
                if record_year in claim_lower:
                    factual_confirms = True
                    logger.info(
                        f"Factual-content consistency: record year "
                        f"{record_year} confirmed in summary but "
                        f"verdict='{verdict}'"
                    )

        # Pattern B2 (Bug #96, EBA-Inversion): record-LOW claims confirmed
        # by the summary asserting a historical/record low ("ist auf einem
        # historischen Tiefstand", "Rekordtief", "so niedrig wie nie").
        # Mirror of the record-year pattern. Keyword-based, but with a
        # verb-prefix requirement (the low must be ASSERTED of the subject,
        # not just a past record mentioned) plus a contradiction guard,
        # because a false→true override is the most credibility-damaging
        # error class — stay narrow.
        if not factual_confirms:
            record_low_claim = any(t in claim_lower for t in (
                "niedrigste seit", "niedrigsten seit", "niedrigster seit",
                "rekordtief", "tiefstand", "so niedrig wie nie",
                "so wenig wie nie", "allzeittief", "niedrigste je",
            ))
            record_low_confirmed = re.search(
                r"(?:liegt|liege|ist|sind|lag|lagen|befindet sich|erreicht\w*)"
                r"[^.]{0,40}?(?:historische\w*\s+)?"
                r"(?:tiefstand|tiefststand|rekordtief|allzeittief)"
                r"|so niedrig wie nie|niedrigste seit|niedrigsten seit",
                summary_lower,
            )
            record_low_contradicted = any(t in summary_lower for t in (
                "höchststand", "höchster stand", "rekordhoch", "allzeithoch",
                "gestiegen", "angestiegen", "kein tiefstand",
                "nicht der niedrigste", "nicht die niedrigste",
                "nicht auf einem tiefstand",
            ))
            if (record_low_claim and record_low_confirmed
                    and not record_low_contradicted):
                factual_confirms = True
                logger.info(
                    f"Factual-content consistency: record-low claim "
                    f"confirmed in summary but verdict='{verdict}'"
                )

        # Pattern E (Bug #79 + #82): "über X" / "mehr als X" threshold
        # claims where the summary cites a concrete number that exceeds
        # the claimed threshold.
        # Examples:
        #   Claim: "kostet über 1000 Euro" + Summary: "1.095 €" → 1095>1000 → true
        #   Claim: "über eine Million Wohnungen" + Summary: "1,9 Mio" → 1.9M>1M → true
        if not factual_confirms:
            _WORD_NUMBERS = {
                "eine million": 1_000_000, "einer million": 1_000_000,
                "1 million": 1_000_000,
                "zwei millionen": 2_000_000, "drei millionen": 3_000_000,
                "eine milliarde": 1_000_000_000,
                "einer milliarde": 1_000_000_000,
                "hundert": 100, "tausend": 1_000,
                "zehntausend": 10_000, "hunderttausend": 100_000,
            }
            threshold_val = None
            threshold_end = 0
            threshold_is_pct = False
            threshold_counts = False

            # Step 1: extract threshold from claim
            # Try word-based numbers first ("über eine Million")
            # Eine verneinte Schwelle ("nicht über 10") bestätigt ein höherer
            # Wert nicht, er widerlegt sie. Das rechnet Pattern H.
            for word, val in _WORD_NUMBERS.items():
                pattern_w = rf"(?:über|ueber|mehr\s+als|mindestens)\s+{re.escape(word)}"
                word_m = re.search(pattern_w, claim_lower)
                if (word_m
                        and not schwelle_verneint(claim_lower,
                                                  word_m.start())
                        and not schwelle_ist_bedingung(claim_lower,
                                                       *word_m.span())):
                    threshold_val = val
                    threshold_end = word_m.end()
                    threshold_counts = bool(_SCHWELLE_ZAEHLT_RE.match(
                        claim_lower, word_m.end()))
                    break

            # Try digit-based thresholds ("über 1000", "über 1.000")
            #
            # "über 9,3 Millionen" überlässt E dem Pattern H (26.12.2026).
            # E verglich hier mit 9,3, weil die Regex die Größenordnung
            # verschluckte: "94 Bezirke" bestätigte den Claim. Den Faktor zu
            # reparieren wäre schlechter als der Fehler: E genügt EIN
            # größerer Wert, und neben Millionen steht oft eine fremde Zahl
            # ("in der EU 450 Millionen"). An Claims mit bekannter Antwort
            # wurden damit 892 richtige Urteile falsch statt 684. Schweigt E,
            # sind es 460, und H korrigiert so viele falsche wie vorher.
            if threshold_val is None:
                thr_match = re.search(
                    r"(?:über|ueber|mehr\s+als|mindestens)\s+"
                    r"(\d{1,3}(?:[. ]\d{3})+(?:,\d+)?|\d+(?:,\d+)?)",
                    claim_lower,
                )
                if (thr_match
                        and not re.match(r"\s*(?:mio|mrd|million|milliard)",
                                         claim_lower[thr_match.end():])
                        and not schwelle_verneint(claim_lower,
                                                  thr_match.start())
                        and not schwelle_ist_alter(claim_lower,
                                                   *thr_match.span())
                        and not schwelle_ist_bedingung(claim_lower,
                                                       *thr_match.span())):
                    threshold_end = thr_match.end()
                    raw = thr_match.group(1)
                    # German: dots as thousand separator, comma as decimal
                    cleaned = raw.replace(" ", "").replace(".", "")
                    cleaned = cleaned.replace(",", ".")
                    try:
                        threshold_val = float(cleaned)
                    except ValueError:
                        pass
                    threshold_is_pct = bool(
                        _PROZENT_RE.match(claim_lower, thr_match.end()))
                    threshold_counts = bool(
                        _SCHWELLE_ZAEHLT_RE.match(claim_lower,
                                                  thr_match.end()))

            # Refutation guard (Bug #74): if the summary explicitly states
            # the value is BELOW the threshold ("deutlich unter 500"), the
            # "über X" claim is refuted — do NOT treat it as confirmed.
            _threshold_refuted = False
            if threshold_val is not None and threshold_val == int(threshold_val):
                _thr_s = re.escape(str(int(threshold_val)))
                # `\b` beendet eine Zahl NICHT (Dezimalkomma/Tausenderpunkt,
                # Pattern-F-Lehre 2026-07-27): ohne den Lookahead würde
                # "unter 20" mitten in "unter 20,5" matchen und die Schwelle
                # fälschlich als widerlegt gelten.
                _hedge = r"(?:rund\s+|ca\.?\s*|etwa\s+|knapp\s+|deutlich\s+)?"
                if re.search(
                    r"(?:unter|weniger\s+als|nicht\s+über|nicht\s+mehr\s+als)\s+"
                    + _hedge + _thr_s + r"(?![.,]?\d)",
                    summary_lower,
                ):
                    _threshold_refuted = True
                # QA50D #316: Die Summary widerlegt die Schwelle auch in der
                # Form "aber keine Quote über 20 % erreicht" bzw. "Keine
                # Quelle bestätigt Werte über 20 %". Die alte Regex kannte
                # nur "unter 20" und liess diese beiden Live-Formulierungen
                # durch — ausgerechnet die, die den Claim explizit ablehnen.
                elif re.search(
                    r"\bkein\w*\b(?:\W+\w+){0,4}\W+(?:über|ueber|mehr\s+als)\s+"
                    + _hedge + _thr_s + r"(?![.,]?\d)",
                    summary_lower,
                ):
                    _threshold_refuted = True

            _e_claim_ents = _claim_entities(claim_lower)
            if (threshold_val is not None and threshold_val > 0
                    and not _threshold_refuted):
                # Step 2: extract candidate numbers from summary
                # Match patterns like "1.095 €", "1,9 Mio.", "286.000"
                # Only capture the number — do NOT consume
                # mio/€ suffixes, so after_s can detect them.
                num_candidates = re.finditer(
                    r"(\d{1,3}(?:[.\xa0]\d{3})+(?:,\d+)?|\d+(?:,\d+)?)",
                    summary_lower,
                )
                _e_zeitangaben = _keine_werte(summary_lower)
                for nm in num_candidates:
                    # Datumsteile sind keine Messwerte (26.12.2026): E las
                    # die 10 aus "Eurostat (2026-10)" als Wert über "5
                    # Prozent", die 26 aus "2025/26" und 1.202 aus
                    # "1.1.2026" — jedes Mal wurde ein richtiges false true.
                    if _in_zeitangabe(_e_zeitangaben, nm.start(), nm.end()):
                        continue
                    # Eine Prozent-Schwelle bestätigt nur ein Prozentwert,
                    # nicht die 102 aus "Eurobarometer 102". Von "35–40 %"
                    # bleibt das obere Ende, und das entscheidet hier.
                    if threshold_is_pct and not _PROZENT_RE.match(
                            summary_lower, nm.end()):
                        continue
                    # Und eine Anzahl bestätigt kein Prozentwert.
                    if threshold_counts and _PROZENTWERT_RE.match(
                            summary_lower, nm.end()):
                        continue

                    raw_s = nm.group(1)
                    cleaned_s = raw_s.replace(" ", "").replace(".", "")
                    cleaned_s = cleaned_s.replace(",", ".")
                    try:
                        summary_num = float(cleaned_s)
                    except ValueError:
                        continue
                    after_s = summary_lower[nm.end():]
                    if re.match(r"\s*(?:mio\.?|millionen?)", after_s):
                        summary_num *= 1_000_000
                    elif re.match(r"\s*(?:mrd\.?|milliarden?)", after_s):
                        summary_num *= 1_000_000_000

                    # Skip bare year-like numbers (Bug #74): "ADAC-Tests
                    # 2024" must not count as a confirming value for an
                    # "über 500"-style threshold.
                    if (1900 <= summary_num <= 2100 and not re.match(
                            r"\s*(?:mio|mrd|millionen|milliarden|€|euro|eur)",
                            after_s)):
                        continue

                    # Schranken-/Alters-Prüfung (QA50D 2026-08-08, #316):
                    # "(unter 25)" ist eine Schranke, "(15-24 Jahre)" eine
                    # Altersangabe — beides sind KEINE Messwerte. Pattern H
                    # kennt beide Guards seit QA50B; ohne sie bestätigte E
                    # den Claim "Jugendarbeitslosigkeit über 20 %" mit dem
                    # Alters-Qualifikator und invertierte ein korrektes
                    # 'false' auf 'true' @0.95 (live 2× reproduziert).
                    if _is_bound_or_age(summary_lower, nm.start(), nm.end()):
                        continue

                    # Ebenso wenig die ">40 %" einer Definition oder "365
                    # Tage", wenn der Claim keine Tage meint (27.12.2026).
                    if (_ist_definitionsschwelle(summary_lower,
                                                 nm.start(), nm.end())
                            or _andere_zeiteinheit(claim_lower, threshold_end,
                                                   summary_lower, nm.end())):
                        continue

                    # Attributions-Prüfung (QA100 2026-07-27): Ein Wert,
                    # den die Summary erkennbar einer ANDEREN Entität
                    # zuschreibt, bestätigt den Claim nicht. Ohne das
                    # bestätigte der Griechenland-Wert (158,2 %) einen
                    # Claim über Österreichs Schuldenquote. Dieselbe
                    # Lehre wie bei Pattern A (_summary_refutes_
                    # superlative): ein Confirm-Override muss prüfen,
                    # WEM die Summary den Wert zuschreibt.
                    if (_value_attributed_elsewhere(
                            summary_lower, nm.start(), _e_claim_ents)
                            or _wert_gehoert_folgendem_land(
                                summary_lower, nm.start(), nm.end(),
                                _e_claim_ents)):
                        continue

                    # Step 3: compare — summary number must plausibly
                    # relate to same domain (within 100x of threshold)
                    if (summary_num > threshold_val
                            and summary_num < threshold_val * 100):
                        factual_confirms = True
                        logger.info(
                            f"Factual-content consistency: threshold "
                            f"claim 'über {threshold_val}' confirmed "
                            f"by summary value {summary_num} "
                            f"(verdict was '{verdict}')"
                        )
                        break

        if factual_confirms:
            verdict_from_summary = "true"

    # Pattern C-med (Bug #82): Medical healing claims where summary
    # denies efficacy. Claim says "heilt/heilen/heilung" but summary
    # says "keine ... evidenz/wirksamkeit/belege" → false.
    # Uses regex to handle LLM phrasing variance.
    if (verdict in ("mostly_false",) and not verdict_from_summary
            and any(t in claim_lower for t in (
                "heilt", "heilen", "heilung", "heilmittel", "cures",
            ))):
        if re.search(
            r"keine\w?\s+ausreichende?\w?\s+\w*(?:evidenz|wirksamkeit|belege|nachweise)",
            summary_lower
        ) or re.search(
            r"(?:heilt|heilung).{0,30}(?:nicht|keine|kein)",
            summary_lower
        ):
            verdict_from_summary = "false"
            logger.info(
                f"Medical-healing-denial pattern: claim contains "
                f"healing term + summary denies efficacy → false"
            )

    # Pattern C (Bug #6): Competence rulings — when a court struck
    # down a law on COMPETENCE grounds (not substance), the claim
    # "X war verfassungskonform" is mostly_false (not false), because
    # the policy content itself wasn't ruled unconstitutional.
    if (verdict in ("false",) and not verdict_from_summary
            and any(t in claim_lower for t in (
                "verfassungskonform", "verfassungsmäßig",
                "grundgesetzkonform", "grundgesetzmäßig",
            ))
            and any(t in summary_lower for t in (
                "gesetzgebungskompetenz", "kompetenz",
                "zuständigkeit", "föderale",
            ))):
        verdict_from_summary = "mostly_false"
        logger.info(
            f"Competence-ruling pattern: claim about "
            f"constitutionality + summary mentions competence "
            f"→ mostly_false (nuance: substance not ruled on)"
        )

    # Pattern C-inverse (QA50B #34, 2026-07-12): claim "war verfassungs-
    # widrig" (OHNE inhaltlich/materiell-Qualifier und OHNE -konform) +
    # Summary bestätigt Nichtigkeit/Kompetenzwidrigkeit → formal KORREKT
    # (2 BvF 1/20: "mit dem GG unvereinbar und nichtig"). Der LLM über-
    # nuanciert deterministisch zu false ("nur formal").
    if (verdict in ("false", "mostly_false") and not verdict_from_summary
            and re.search(r"verfassungswidrig|grundgesetzwidrig",
                          claim_lower)
            and not re.search(r"inhaltlich|materiell|verfassungskonform|"
                              r"grundgesetzkonform|verfassungsgemäß",
                              claim_lower)
            and re.search(r"nichtig|gesetzgebungskompetenz|"
                          r"kompetenzwidrig|mit dem grundgesetz "
                          r"unvereinbar", summary_lower)):
        verdict_from_summary = "mostly_true"
        logger.info(
            "Competence-ruling INVERSE pattern: formal "
            "'verfassungswidrig' claim + summary confirms "
            "nullification → mostly_true"
        )

    # Pattern D (Bug #97): Trend claims with "kaum" where data
    # shows modest but non-zero reduction → mostly_true (not true).
    # "kaum gesenkt" + data shows e.g. 16% reduction = mostly_true.
    if (verdict in ("true",) and not verdict_from_summary
            and any(t in claim_lower for t in (
                "kaum", "wenig", "minimal", "geringfügig",
                "kaum gesenkt", "kaum reduziert",
            ))):
        pct_match = re.search(
            r"(\d+(?:[.,]\d+)?)\s*(?:prozent|%|indexpunkt)",
            summary_lower,
        )
        if pct_match:
            try:
                pct_val = float(pct_match.group(1).replace(",", "."))
                if 5.0 < pct_val < 30.0:
                    verdict_from_summary = "mostly_true"
                    logger.info(
                        f"Trend-kaum pattern: claim says 'kaum' + "
                        f"data shows {pct_val}% change → mostly_true "
                        f"(non-trivial reduction, not 'kaum' = 0)"
                    )
            except ValueError:
                pass

    # Pattern F (Bugs #52/#74/#81, 2026-06-27): the INVERSE of Pattern A/E.
    # A superlative / "über X" comparison claim that the summary REFUTES,
    # while the verdict still says true/mostly_true. The LLM researches and
    # states the refutation correctly ("Deutschland ist mit 49,1 % die
    # niedrigste", "deutlich unter 500 km", "die höchste ... hat die
    # Schweiz") but leaves verdict=true. Pattern A/E only handle the
    # confirm-direction, so these self-contradictions slip through.
    # → push to false / mostly_false.
    if verdict in ("true", "mostly_true") and not verdict_from_summary:
        _SUPER_TERMS = ("niedrigste", "geringste", "höchste", "größte",
                        "meisten", "stärkste")
        superlative_claim = any(t in claim_lower for t in _SUPER_TERMS)
        refuted = False
        target_refute = "false"

        # F-1: threshold refuted — claim "über/mehr als X", summary "unter X".
        thr = re.search(
            r"(?:über|ueber|mehr\s+als|mindestens)\s+"
            r"(\d{1,3}(?:[. ]\d{3})*(?:,\d+)?|\d+(?:,\d+)?)", claim_lower)
        # "nicht über 10" + Summary "unter 10" ist Bestätigung, keine
        # Widerlegung (26.12.2026).
        if thr and not schwelle_verneint(claim_lower, thr.start()):
            cleaned_t = (thr.group(1).replace(" ", "")
                         .replace(".", "").replace(",", "."))
            try:
                tv = float(cleaned_t)
            except ValueError:
                tv = None
            if tv is not None:
                num_variants = [re.escape(thr.group(1))]
                if tv == int(tv):
                    num_variants.append(str(int(tv)))
                num_re = "|".join(num_variants)
                # Die Zahl darf NICHT der Kopf einer größeren Zahl sein:
                # `\b` matchte "unter 9" mitten in "knapp unter 9,2
                # Millionen" (Live-Fall QA100 #34) und erklärte damit
                # einen Claim "über 9 Millionen" für widerlegt, obwohl
                # 9,2 > 9 ihn BESTÄTIGT. Gilt genauso für Tausender-
                # Punkte ("unter 9.197.213" ist kein "unter 9").
                if re.search(
                    r"(?:unter|weniger\s+als|nicht\s+über|nicht\s+mehr\s+als)\s+"
                    r"(?:rund\s+|ca\.?\s*|etwa\s+|knapp\s+|deutlich\s+)?"
                    rf"(?:{num_re})(?![.,]?\d)", summary_lower):
                    refuted = True
                    target_refute = "false"

        # F-2: counter-leader — summary attributes the superlative to a
        # DIFFERENT country than the claim's subject, flagged by an
        # adversative ("aber", "während", "jedoch"). Requires the claim to
        # name its own subject country, so we only fire on genuine
        # cross-country comparisons (avoids flipping legit-true claims).
        if not refuted and superlative_claim:
            _COUNTRIES = (
                "deutschland", "schweiz", "niederlande", "frankreich",
                "italien", "rumänien", "kroatien", "slowakei", "tschechien",
                "ungarn", "polen", "spanien", "schweden", "dänemark",
                "norwegen", "belgien", "österreich", "luxemburg", "portugal",
                "griechenland", "finnland", "irland", "bulgarien", "slowenien",
                "estland", "lettland", "litauen", "malta", "zypern")
            claim_countries = {c for c in _COUNTRIES if c in claim_lower}
            adversative = any(a in summary_lower for a in (
                "aber ", "jedoch", "allerdings", "während ", "hingegen",
                " sondern ", "tatsächlich", "in wirklichkeit"))
            if claim_countries and adversative:
                sp = (r"(?:(?:die|der|das)\s+(?:höchste|niedrigste|geringste|"
                      r"größte|meiste\w*|stärkste)\w*|spitzenreiter|"
                      r"an erster stelle|an der spitze|schlusslicht)")
                for c in _COUNTRIES:
                    if c in claim_countries or c not in summary_lower:
                        continue
                    if (re.search(sp + r"[^.]{0,70}" + re.escape(c),
                                  summary_lower)
                            or re.search(re.escape(c) + r"[^.]{0,70}" + sp,
                                         summary_lower)):
                        refuted = True
                        multi = ("zugleich" in claim_lower
                                 or "gleichzeitig" in claim_lower
                                 or sum(claim_lower.count(t)
                                        for t in _SUPER_TERMS) >= 2)
                        target_refute = "mostly_false" if multi else "false"
                        break

        if refuted:
            verdict_from_summary = target_refute
            logger.info(
                f"Factual-content consistency (Pattern F): superlative/"
                f"threshold claim REFUTED by summary but verdict='{verdict}' "
                f"→ {target_refute}")

    # --- Numerische Relations-Muster G/H/I/J (QA50B, 2026-07-12) ---
    # Gemeinsame Wurzel von 5 reproduzierbaren Fehl-Verdicts: die Summary
    # nennt die RICHTIGEN Zahlen, aber das Label kippt — mal roh vom LLM
    # ("Kärnten 13,94 > NÖ 12,57, damit FALSCH"), mal per Phrasing-
    # Lotterie der Schlussformel. Diese Muster werten die Relation aus
    # den summary-eigenen Zahlen aus (lesen + rechnen statt Label
    # trauen) und überstimmen dann auch eine anderslautende
    # Schlussformel. Jedes Muster feuert nur bei eindeutiger Extraktion:
    # Einheiten-Kohärenz, Jahreszahlen-Ausschluss, Schwellen-Echo-
    # Ausschluss, Größenordnungs-Fenster.
    _numeric_fix = None
    _numeric_reason = ""
    # Tausenderpunkte neutralisieren ("9.197.213" → "9197213"), Komma
    # bleibt Dezimaltrenner.
    _sum_norm = re.sub(r"(?<=\d)\.(?=\d)", "", summary_lower)
    _share_claim = any(t in claim_lower for t in (
        "anteil", "quote", "rate", "prozent", "%"))

    # Pattern G — Entitäts-Vergleich (#8): "In Kärnten ist der
    # Ausländeranteil höher als in Niederösterreich" + Summary trägt
    # beide %-Werte → Relation selbst auswerten. Nur %-Claims (Anteil/
    # Quote), nur bei exakt 2 erkannten Entitäten mit je eindeutig
    # zugeschriebenem Wert.
    if _share_claim and verdict in ("true", "mostly_true",
                                    "false", "mostly_false"):
        cmp_m = re.search(
            r"\b(höher|hoeher|größer|groesser|mehr|niedriger|kleiner|"
            r"geringer|weniger)\b[^.]{0,40}?\bals\b", claim_lower)
        if cmp_m:
            _dir_up = cmp_m.group(1) in (
                "höher", "hoeher", "größer", "groesser", "mehr")
            _ents = [e for e in (_AT_BUNDESLAENDER + _COMPARISON_COUNTRIES)
                     if e in claim_lower]
            # Substring-Falle: "österreich" ⊂ "niederösterreich" —
            # Teil-Entitäten verwerfen.
            _ents = [e for e in _ents
                     if not any(e != o and e in o for o in _ents)]
            _ents = sorted(set(_ents), key=lambda e: claim_lower.find(e))
            if len(_ents) == 2:
                _va = _entity_percent_from_summary(_ents[0], _sum_norm)
                _vb = _entity_percent_from_summary(_ents[1], _sum_norm)
                if _va is not None and _vb is not None and _va != _vb:
                    _claim_true = (_va > _vb) if _dir_up else (_va < _vb)
                    _target = "true" if _claim_true else "false"
                    if ((_claim_true and verdict in ("false", "mostly_false"))
                            or (not _claim_true
                                and verdict in ("true", "mostly_true"))):
                        _numeric_fix = _target
                        _numeric_reason = (
                            f"Pattern G Entitäts-Vergleich: {_ents[0]} "
                            f"{_va} % vs. {_ents[1]} {_vb} %")

    # Pattern G2 — Entitäts-Vergleich OHNE Geografie (QA100 #44,
    # 2026-07-26): "Windkraft liefert in Österreich mehr Strom als
    # Photovoltaik" → false@0.9, obwohl die Summary selbst "Windkraft
    # 13,8 %, Photovoltaik 7,5 %" nennt und dann verbal dementiert
    # ("… fast doppelt so viel …, nicht mehr"). Wurzel: Pattern G war
    # auf Bundesländer/Länder überangepasst und hing zusätzlich am
    # _share_claim-Gate, das dieser Claim nicht erfüllt (kein "Anteil"
    # im Claim — die Prozente stehen nur in der Summary).
    #
    # Enge Guards, weil generische Entitäts-Extraktion fehleranfälliger
    # ist als eine Whitelist: (a) nur wenn WENIGER als 2 geografische
    # Entitäten im Claim stehen — sonst ist es Pattern-G-Territorium;
    # (b) Entitäten per deutscher Substantiv-Großschreibung, ohne
    # Maßgrößen; (c) genau EIN A-Kandidat darf einen eindeutigen Wert
    # tragen (mehrere = mehrdeutig = kein Fix); (d) Wortgrenzen beim
    # Summary-Lookup, sonst greift "strom" in "stromproduktion".
    if _numeric_fix is None and verdict in ("true", "mostly_true",
                                            "false", "mostly_false"):
        _g2_geo = [e for e in (_AT_BUNDESLAENDER + _COMPARISON_COUNTRIES)
                   if e in claim_lower]
        _g2_geo = [e for e in _g2_geo
                   if not any(e != o and e in o for o in _g2_geo)]
        if len(set(_g2_geo)) < 2:
            _g2_cmp = re.search(
                r"\b(höher|hoeher|größer|groesser|mehr|niedriger|kleiner|"
                r"geringer|weniger)\w*\b[^.]{0,40}?\bals\b", claim_lower)
            _g2_pair = (_generic_comparison_pair(original_claim)
                        if _g2_cmp else None)
            if _g2_pair:
                _g2_cands, _g2_b = _g2_pair
                _g2_dir_up = _g2_cmp.group(1) in (
                    "höher", "hoeher", "größer", "groesser", "mehr")
                _g2_others = tuple(_g2_cands) + (_g2_b,)
                _g2_vb = _entity_percent_from_summary(
                    _g2_b, _sum_norm, word_boundary=True,
                    others=_g2_others, window_len=90)
                _g2_hits = []
                for _c in _g2_cands:
                    _v = _entity_percent_from_summary(
                        _c, _sum_norm, word_boundary=True,
                        others=_g2_others, window_len=90)
                    if _v is not None:
                        _g2_hits.append((_c, _v))
                if (_g2_vb is not None and len(_g2_hits) == 1
                        and len(_g2_hits[0][0]) > 3  # kein Kürzel
                        and _g2_hits[0][1] != _g2_vb):
                    _g2_a, _g2_va = _g2_hits[0]
                    _g2_true = ((_g2_va > _g2_vb) if _g2_dir_up
                                else (_g2_va < _g2_vb))
                    if ((_g2_true and verdict in ("false", "mostly_false"))
                            or (not _g2_true
                                and verdict in ("true", "mostly_true"))):
                        _numeric_fix = "true" if _g2_true else "false"
                        _numeric_reason = (
                            f"Pattern G2 Entitäts-Vergleich (generisch): "
                            f"{_g2_a} {_g2_va} % vs. {_g2_b} {_g2_vb} %")

    # Pattern K — Anti-Mythos-Meta-Claim (QA100 #24, 2026-07-26):
    # "Dass Kernkraft klimaschädlicher wäre als Kohle, ist ja wohl
    # Unsinn" → false@0.95, obwohl die Summary schreibt "Damit ist
    # Kernkraft deutlich klimafreundlicher als Kohle" — sie BESTÄTIGT
    # den Claim. Der L2-Tier-2b-Guard kennt nur "gar nicht"-Negationen
    # am Prädikat, nicht die umgangssprachliche Zurückweisung. Der
    # Claim behauptet ¬P; die Summary belegt ¬P über das Antonym.
    # K DARF die 4-Tier-Schlussformel überstimmen — Live-Befund 27.07.:
    # "Die Behauptung, Kernkraft sei klimaschädlicher als Kohle, ist
    # damit widerlegt" wird von der Schlussformel-Erkennung als 'false'
    # gelesen, obwohl sie die EINGEBETTETE Aussage widerlegt und den
    # Meta-Claim damit BESTÄTIGT. Nur in dieselbe Richtung wie das rohe
    # Label (leer/false/mostly_false) — ein erkanntes 'true' würde K
    # nicht brauchen und wird nicht angefasst.
    # Zwei Einstiegs-Situationen (Live-Varianten 27.07.):
    #   (a) das LLM liefert selbst false/mostly_false
    #   (b) das LLM liefert KORREKT true, und die 4-Tier-Schlussformel-
    #       Erkennung kippt es auf false, weil sie „die Behauptung …
    #       ist falsch" auf den META-Claim bezieht statt auf die
    #       eingebettete Aussage
    # Ohne (b) rettet K den Fall nicht — es prüfte nur das rohe Label.
    if (_numeric_fix is None
            and verdict_from_summary in ("", None, "false", "mostly_false")
            and (verdict in ("false", "mostly_false")
                 or verdict_from_summary in ("false", "mostly_false"))
            and _antimythos_flip(original_claim, claim_lower,
                                 summary_lower)):
        _numeric_fix = "true"
        _numeric_reason = ("Pattern K Anti-Mythos: Claim weist Aussage "
                           "zurück, Summary belegt das Gegenteil via "
                           "Antonym-Komparativ")

    # Pattern H — Schwellenwert beidseitig (#9/#14): "unter 10 Prozent" /
    # "über 9,3 Millionen" bei verdict true, obwohl ALLE plausiblen
    # Summary-Werte auf der falschen Seite der Schwelle liegen.
    # Review-Härtungen 2026-07-12: (a) nur wenn KEINE Schlussformel
    # erkannt wurde — eine explizite, zum Label konsistente Konklusion
    # wird nicht von ungebundenen Zahlen überstimmt; (b) Schwellen-Wahl
    # bevorzugt Treffer MIT Einheit und überspringt Alters-
    # Qualifikatoren ("Unter 25-Jährige" ist keine Schwelle);
    # (c) %-Kandidaten werden bei bekannter Claim-Entität an deren
    # Satzfenster gebunden (fremde Vergleichswerte wie "Ö-Schnitt
    # 20,4 %" refuten sonst einen korrekten Burgenland-Claim);
    # (d) Jahres-Ausschluss nur für NACKTE Vierstellen-Tokens ("2025",
    # nicht "2.050 Einwohner").
    #
    # SYMMETRIE 2026-07-27 (QA100 #34/#8): H war einseitig — es korrigierte
    # nur true→false bei VERFEHLTER Schwelle, nicht false→true bei
    # ERFÜLLTER. Live sichtbar an "sind des über 9 millionen?": die Summary
    # nannte 9.197.213 und 9.208.163, formulierte aber "knapp unter 9,2
    # Millionen" — das LLM verglich gegen 9,2 statt gegen 9 und landete auf
    # false. Die Bestätigungs-Richtung trägt zusätzlich ein Negations-Gate:
    # bei "NICHT über 9 Millionen" würden dieselben Werte den Claim
    # widerlegen, nicht bestätigen. Die Widerlegungs-Richtung bleibt
    # unverändert (sie ist seit QA50B live erprobt).
    # ⚠️ Die Schlussformel-Sperre (`not verdict_from_summary`) bleibt
    # bewusst bestehen. QA50D #309 wäre nur zu retten, wenn ein EINZELNER
    # ungebundener Summary-Wert eine explizite Konklusion überstimmen
    # dürfte — genau das hat die QA50B-Härtung untersagt, aus gutem Grund.
    # Eine Lockerung auf ">= 2 distinkte Werte" wurde gebaut und wieder
    # verworfen: der Live-Fall nennt nur eine Zahl, der Fix hätte also
    # Risiko ohne Nutzen gebracht. Der saubere Weg wäre ein eigenes
    # Muster, das die INTERNE Widersprüchlichkeit der Summary erkennt
    # ("9.197.213 Personen, also unter 9 Millionen") — neues Muster, kein
    # Gate-Tweak.
    if (_numeric_fix is None and not verdict_from_summary
            and verdict in ("true", "mostly_true",
                            "false", "mostly_false")):
        _h_any_negation = bool(re.search(
            r"\b(?:nicht|kein\w*|nie|niemals|keineswegs)\b", claim_lower))
        _thr_cands = []
        for tm in re.finditer(
                r"\b(unter|über|ueber|mehr als|weniger als|mindestens|"
                r"höchstens|hoechstens)\s+"
                r"(\d{1,3}(?:[. ]\d{3})+(?:,\d+)?|\d+(?:,\d+)?)\s*"
                r"(prozent|%|mio\.?|millionen?|mrd\.?|milliarden?)?",
                claim_lower):
            if (re.match(r"\s*jahre\b", claim_lower[tm.end():])
                    or schwelle_ist_alter(claim_lower, tm.start(),
                                          tm.end(2))
                    or schwelle_ist_bedingung(claim_lower, tm.start(),
                                              tm.end(2))):
                continue  # Alter oder Bedingung, kein Messwert
            _thr_cands.append(tm)
        # Einheiten-tragende Treffer zuerst (der echte Schwellenwert)
        _thr_cands.sort(key=lambda m: 0 if m.group(3) else 1)
        thr_m = _thr_cands[0] if _thr_cands else None
        if thr_m:
            _thr = _parse_de_number(thr_m.group(2), thr_m.group(3) or "")
            _thr_is_pct = (thr_m.group(3) or "") in ("prozent", "%")
            _up = thr_m.group(1) in ("über", "ueber", "mehr als",
                                     "mindestens")

            # NEGIERTE SCHWELLE (QA50D HOCH 3, #311). Bis 2026-08-08 schaltete
            # eine Negation im Claim die BESTÄTIGENDE Richtung komplett ab —
            # ausgerechnet der Fall, in dem H helfen könnte, war der einzige,
            # den es nicht anfassen durfte. Live: "Die Inflation liegt NICHT
            # über 10 Prozent" (wahr), Summary "…2,9 %, deutlich unter 10 %",
            # Label false → H schwieg, das falsche Label blieb stehen.
            #
            # Richtig ist nicht Abschalten, sondern die Richtung UMKEHREN:
            # "nicht über 10" behauptet dasselbe wie "höchstens 10".
            # Bedingung dafür ist eine an die Schwelle GEBUNDENE Negation
            # (seit 26.12.2026 ``schwelle_verneint``, gemeinsam mit E, F und N;
            # davor nur unmittelbar davor) — dieselbe Härtung wie bei
            # _claim_negates_negative_predicate, wo ein freies Fenster den
            # Guard aushebelte. Eine UNGEBUNDENE Negation irgendwo im Satz
            # ("Die Inflation, die nicht überraschend kam, liegt über 10 %")
            # bleibt wie bisher konservativ: keine Umkehr, keine Bestätigung.
            _thr_neg = schwelle_verneint(claim_lower, thr_m.start())
            _neg_elsewhere = _h_any_negation and not _thr_neg
            _up_eff = (not _up) if _thr_neg else _up
            _h_confirm_ok = not _neg_elsewhere
            if _thr and _thr > 0:
                _cands = []
                _h_fremde = []
                if _thr_is_pct:
                    _claim_ents = [
                        e for e in (_AT_BUNDESLAENDER
                                    + _COMPARISON_COUNTRIES)
                        if e in claim_lower]
                    _claim_ents = [
                        e for e in _claim_ents
                        if not any(e != o and e in o
                                   for o in _claim_ents)]
                    if len(_claim_ents) == 1:
                        v = _entity_percent_from_summary(
                            _claim_ents[0], _sum_norm, exclude=_thr)
                        if v is not None:
                            _cands.append(v)
                    elif not _claim_ents:
                        for pm in re.finditer(r"(\d{1,3}(?:,\d+)?)\s*%",
                                              _sum_norm):
                            v = _parse_de_number(pm.group(1))
                            if v is not None:
                                (_h_fremde if _ist_grenzwert(
                                    _sum_norm, pm.start(), pm.end(1))
                                 else _cands).append(v)
                    # >=2 Entitäten: ambig — Pattern-G-Territorium
                else:
                    _h_zeitangaben = _keine_werte(summary_lower)
                    _thr_counts = bool(_SCHWELLE_ZAEHLT_RE.match(
                        claim_lower, thr_m.end(2)))
                    for nm in re.finditer(
                            r"(\d{1,3}(?:[.\xa0 ]\d{3})+(?:,\d+)?"
                            r"|\d+(?:,\d+)?)", summary_lower):
                        _tail = summary_lower[nm.end():]
                        v = _parse_de_number(nm.group(1), _tail)
                        if v is None:
                            continue
                        # NACKTE Jahreszahl ("2025") ausschließen —
                        # "2.050" (Tausenderpunkt) ist ein Wert
                        if (re.fullmatch(r"(?:19|20)\d\d", nm.group(1))
                                and not re.match(
                                    r"\s*(?:mio|mrd|millionen|"
                                    r"milliarden|%|prozent|€|euro|eur)",
                                    _tail)):
                            continue
                        if (_in_zeitangabe(_h_zeitangaben,
                                           nm.start(), nm.end())
                                or (_thr_counts and _PROZENTWERT_RE.match(
                                    summary_lower, nm.end()))
                                or _ist_grenzwert(
                                    summary_lower, nm.start(), nm.end())
                                or _andere_zeiteinheit(
                                    claim_lower, thr_m.end(2),
                                    summary_lower, nm.end())):
                            _h_fremde.append(v)
                            continue
                        _cands.append(v)
                # Schwellen-Echo (die Schwelle selbst zitiert) +
                # Größenordnungs-Fenster
                _cands, _h_fremde = (
                    [v for v in werte
                     if abs(v - _thr) / _thr > 0.005
                     and _thr / 10 <= v <= _thr * 10]
                    for werte in (_cands, _h_fremde))
                # Datumsteile, Schwellen von Definitionen und Mindest- oder
                # Hoechstangaben sind nie der Wert, Prozentwerte sind es nicht
                # bei Anzahlen, Zeitspannen nicht bei anderer Einheit (26. bis
                # 28.12.2026):
                # "unter 5 Atomkraftwerke" + "(Stand 2026-10) keine mehr"
                # machte aus true ein false.
                # Liegen sie auf der anderen Seite der Schwelle als die
                # echten Werte, schweigt H wie bisher — sonst urteilte es
                # neu, wo es nur Altersangaben sieht.
                if len({v > _thr for v in _cands + _h_fremde}) > 1:
                    _cands = []
                if _cands:
                    _above = [v for v in _cands if v > _thr]
                    _below = [v for v in _cands if v < _thr]
                    _refute = verdict in ("true", "mostly_true")
                    _confirm = (verdict in ("false", "mostly_false")
                                and _h_confirm_ok)
                    _op = ">" if _up_eff else "<"
                    _neg_note = " [negierte Schwelle]" if _thr_neg else ""
                    if _refute and _up_eff and not _above and _below:
                        _numeric_fix = "false"
                        _numeric_reason = (
                            f"Pattern H Schwelle{_neg_note}: Claim "
                            f"'{_op}{_thr:g}', "
                            f"Summary-Werte alle darunter ({_below[:3]})")
                    elif _refute and not _up_eff and not _below and _above:
                        _numeric_fix = "false"
                        _numeric_reason = (
                            f"Pattern H Schwelle{_neg_note}: Claim "
                            f"'{_op}{_thr:g}', "
                            f"Summary-Werte alle darüber ({_above[:3]})")
                    elif _confirm and _up_eff and _above and not _below:
                        _numeric_fix = "true"
                        _numeric_reason = (
                            f"Pattern H Schwelle (bestätigend){_neg_note}: "
                            f"Claim '{_op}{_thr:g}', Summary-Werte alle "
                            f"darüber ({_above[:3]})")
                    elif _confirm and not _up_eff and _below and not _above:
                        _numeric_fix = "true"
                        _numeric_reason = (
                            f"Pattern H Schwelle (bestätigend){_neg_note}: "
                            f"Claim '{_op}{_thr:g}', Summary-Werte alle "
                            f"darunter "
                            f"({_below[:3]})")

    # Pattern I — Verhältnis (#10): "mehr als doppelt so hoch" bei
    # verdict true, obwohl der Faktor aus den beiden Summary-%-Werten
    # darunter liegt (36,8/20,4 = 1,80 < 2). Nur strikte Claims
    # ("mehr als"), nur bei exakt zwei distinkten %-Werten.
    if (_numeric_fix is None and not verdict_from_summary
            and verdict in ("true", "mostly_true")):
        ratio_m = re.search(
            r"(?:mehr als|über|ueber)\s+(?:(doppelt|zwei\s?mal|dreimal|"
            r"drei\s?mal|viermal|vier\s?mal)\s+so\s+"
            r"(?:hoch|hohe\w*|groß|gross|viel|stark)"
            # QA50C #45: Verbformen "(mehr als) verdoppelt/verdreifacht"
            # — Faktor 1,92 wurde als "mehr als verdoppelt" bestätigt.
            r"|ver(doppelt|dreifacht|vierfacht))", claim_lower)
        if ratio_m:
            _w = (ratio_m.group(1) or ratio_m.group(2)).replace(" ", "")
            _factor = {"doppelt": 2, "zweimal": 2, "dreimal": 3,
                       "viermal": 4, "dreifacht": 3, "vierfacht": 4}[_w]
            _pcts = sorted({_parse_de_number(pm.group(1))
                            for pm in re.finditer(
                                r"(\d{1,3}(?:,\d+)?)\s*%", _sum_norm)
                            if _parse_de_number(pm.group(1))})
            if len(_pcts) == 2 and _pcts[0] > 0:
                _ratio = _pcts[1] / _pcts[0]
                if _ratio <= _factor * 0.98:
                    _numeric_fix = "false"
                    _numeric_reason = (
                        f"Pattern I Verhältnis: {_pcts[1]}/{_pcts[0]} = "
                        f"{_ratio:.2f} < Faktor {_factor}")

    # Pattern J — Top-N-Zugehörigkeit (#12): "gehören zu den zehn
    # größten Gruppen" + Summary "Rang 11" → Rang > N widerlegt die
    # Zugehörigkeit (und umgekehrt). Review-Härtung 2026-07-12: der
    # Rang muss ans CLAIM-SUBJEKT gebunden sein — der erste "Rang N"
    # der Summary kann eine fremde Entität betreffen ("Deutsche auf
    # Rang 1; Syrer erst auf Rang 6"). Subjekt-Stems = Claim-Wörter
    # ≥5 Zeichen minus Struktur-Vokabular, auf 6 Zeichen gekürzt
    # (matcht "Afghanen" ↔ "afghanische"); Bindung rückwärts im
    # selben Satzfenster vor dem Rang.
    if (_numeric_fix is None and not verdict_from_summary
            and verdict in ("true", "mostly_true",
                            "false", "mostly_false")):
        topn_m = re.search(
            r"(?:zu|unter)\s+den\s+(zehn|zwanzig|fünf|fuenf|drei|\d{1,2})"
            r"\s+größten|top[\s-](\d{1,2})\b", claim_lower)
        if topn_m:
            _w2n = {"drei": 3, "fünf": 5, "fuenf": 5, "zehn": 10,
                    "zwanzig": 20}
            _raw_n = topn_m.group(1) or topn_m.group(2) or ""
            _n = _w2n.get(_raw_n) or (int(_raw_n) if _raw_n.isdigit()
                                      else None)
            _J_STOP = {
                "gehören", "gehoeren", "zählen", "zaehlen", "größten",
                "groessten", "gruppen", "gruppe", "österreich",
                "oesterreich", "ausländergruppen", "auslaendergruppen",
                "ausländer", "auslaender", "migranten",
                "migrantengruppen", "herkunftsgruppen", "staaten",
                "länder", "laender", "weltweit", "bevölkerung",
                "bevoelkerung", "unter", "zwischen",
            }
            _subj = {w[:6] for w in re.findall(r"[a-zäöüß]{5,}",
                                               claim_lower)
                     if w not in _J_STOP}
            _rank = None
            for rm in re.finditer(r"\brang\s+(\d{1,3})\b",
                                  summary_lower):
                _back = summary_lower[max(0, rm.start() - 70):rm.start()]
                # Satzgrenze = ". " oder ";" — NICHT der Tausenderpunkt
                # in "55.116 Personen" (der riss die Bindung ab)
                _back = re.split(r"\.\s|;", _back)[-1]
                if any(s in _back for s in _subj):
                    _rank = int(rm.group(1))
                    break
            if _n and _rank is not None:
                _member = _rank <= _n
                if _member and verdict in ("false", "mostly_false"):
                    _numeric_fix = "true"
                    _numeric_reason = (f"Pattern J Top-N: Rang {_rank} "
                                       f"<= {_n}")
                elif not _member and verdict in ("true", "mostly_true"):
                    _numeric_fix = "false"
                    _numeric_reason = (f"Pattern J Top-N: Rang {_rank} "
                                       f"> {_n}")

    # Muster S — die Schlussformel sagt "korrekt", Worte und Zahlen der
    # Summary widerlegen die verneinte Schwelle des Claims.
    if (_numeric_fix is None
            and verdict_from_summary in ("true", "mostly_true")):
        _s_fund = korrekt_satz_gegen_schwelle(claim_lower, summary_lower)
        if _s_fund:
            _s_seite, _s_schwelle, _s_werte = _s_fund
            _s_zahl = f"{_s_schwelle:g}".replace(".", ",")
            _numeric_fix = "false"
            _numeric_reason = (
                f"Muster S Schlussformel gegen Zahlen: verneinte Schwelle "
                f"{_s_zahl} %, Summary-Werte alle {_s_seite} der "
                f"Schwelle ({_s_werte[:3]})")
            _s_hinweis = (
                f"Hinweis: Der Text nennt die Behauptung korrekt, seine "
                f"eigenen Werte liegen aber {_s_seite} {_s_zahl} %. Das "
                f"Urteil folgt den Werten.")
            _s_bisher = result.get("nuance")
            result["nuance"] = (f"{_s_bisher} {_s_hinweis}".strip()
                                if _s_bisher else _s_hinweis)

    if _numeric_fix:
        if _numeric_fix != verdict:
            logger.warning(
                f"Numeric-relation fix ({_numeric_reason}): verdict "
                f"'{verdict}' → '{_numeric_fix}' — Summary-Inhalt schlägt "
                f"das Label.")
        elif verdict_from_summary and verdict_from_summary != verdict:
            # Das rohe Label war bereits richtig — der Fix VERTEIDIGT es
            # gegen eine anderslautende Schlussformel-Erkennung. Live-Fall
            # 27.07. (#24, Variante D): das LLM lieferte korrekt 'true',
            # die 4-Tier-Erkennung las "die Behauptung … ist falsch" als
            # Aussage über den META-Claim und hätte auf 'false' gekippt.
            logger.warning(
                f"Numeric-relation fix ({_numeric_reason}): verteidigt "
                f"verdict '{verdict}' gegen Schlussformel "
                f"'{verdict_from_summary}'.")
        verdict_from_summary = _numeric_fix

    if verdict_from_summary and verdict_from_summary != verdict:
        # Don't override if the STRUKTURELL override ACTUALLY fired
        # (explicit flag set in the override block above) — UNLESS
        # the factual-content check confirmed the claim via high-
        # confidence patterns (superlative/record). These patterns
        # indicate a STRUKTURELL topic-mismatch, not a legitimate
        # override (Bug #48 Griechenland regression, 2026-06-04).
        struct_fired = result.get("_struct_override_fired", False)
        factual_content_confirmed = (factual_confirms
                                     if "factual_confirms" in dir()
                                     else False)
        if (struct_fired and verdict_from_summary == "true"
                and not factual_content_confirmed):
            logger.info(
                f"Verdict consistency: summary says 'true' but STRUKTURELL "
                f"override active (no factual-content match) — keeping "
                f"'{verdict}'."
            )
        else:
            logger.warning(
                f"Verdict consistency fix: JSON verdict='{verdict}' "
                f"contradicts summary (detected '{verdict_from_summary}'). "
                f"Correcting to '{verdict_from_summary}'."
            )
            result["verdict"] = verdict_from_summary

    # --- AMS/ILO Dual-Methodik-Guard (NACH Consistency-Check, 2026-06-05) ---
    # MUST run AFTER consistency check, otherwise it gets overridden
    # by "größtenteils falsch" detection in the summary.
    if (result.get("verdict") in ("mostly_false", "false")
            and any(t in _claim_lc for t in ("arbeitslos", "arbeitslosenquote",
                                              "arbeitslosigkeit"))
            and any(t in _claim_lc for t in ("österreich", "oesterreich",
                                              "austria", " at "))
            and result.get("summary", "")):
        summary_lc = result["summary"].lower()
        has_ams_mention = any(t in summary_lc for t in (
            "ams-methodik", "ams methodik", "ams-quote", "nach ams",
            "nationale definition", "registerarbeitslosigkeit",
        ))
        has_ilo_mention = any(t in summary_lc for t in (
            "ilo", "eurostat", "internationale", "labour force",
        ))
        has_ilo_in_claim = any(t in _claim_lc for t in (
            "ilo", "nach ilo", "ilo-methode", "ilo-quote",
            "eurostat-methode", "labour force",
        ))
        has_ams_in_claim = any(t in _claim_lc for t in (
            "ams-methode", "ams-quote", "nach ams",
            "nationale berechnung", "registerarbeitslos",
        ))
        claim_pct_match = re.search(r"(\d+(?:[.,]\d+)?)\s*(?:prozent|%)", _claim_lc)
        if claim_pct_match and (has_ams_mention or has_ilo_mention
                                or has_ilo_in_claim or has_ams_in_claim):
            try:
                claimed_val = float(claim_pct_match.group(1).replace(",", "."))
                if 4.0 <= claimed_val <= 6.0:  # ILO-Bereich
                    old_v = result["verdict"]
                    result["verdict"] = "mixed"
                    result["confidence"] = min(result.get("confidence", 0.7), 0.65)
                    logger.warning(
                        f"AMS/ILO dual-method guard: claim value "
                        f"{claimed_val}% is in ILO range. Overriding "
                        f"'{old_v}' → 'mixed' @ {result['confidence']:.2f}. "
                        f"Both AMS (~7%) and ILO (~5%) are valid."
                    )
            except ValueError:
                pass

    # --- Muster N: Schwellen-Claim gegen die zugeschriebene Zahl (QA50F) ---
    # Rechnen statt lesen: Nennt der Claim eine Schwelle ("ueber 300") und
    # schreibt die Summary dem Gegenstand des Claims eine andere Zahl zu
    # (133 im Partnerschaftskontext), entscheidet der Vergleich — nicht das
    # Label und nicht die Schlussformel. Laeuft VOR Muster M: Wo die
    # Rechnung aufgeht, ist 'false' praeziser als das 'mixed', auf das
    # sich M ohne Zahlenvergleich beschraenken muss. Nach dem
    # Consistency-Check, weil der sonst zurueckflippt.
    _n_summary = (result.get("summary") or "").lower()
    _n_m = _N_SCHWELLE_RE.search(_claim_lc)
    if (_n_m and _n_summary
            and not _PROZENT_RE.match(_claim_lc, _n_m.end())
            and not schwelle_ist_alter(_claim_lc, *_n_m.span())
            and not schwelle_ist_bedingung(_claim_lc, *_n_m.span())
            and result.get("verdict") in ("true", "mostly_true",
                                          "false", "mostly_false")):
        _n_roh = _n_m.group(2)
        _n_schwelle = _parse_de_number(_n_roh, _claim_lc[_n_m.end():_n_m.end() + 14])
        _n_treffer = zahl_zum_claim_gegenstand(_claim_lc, _n_summary, _n_roh)
        if _n_schwelle and _n_treffer:
            _n_wert, _n_woerter = _n_treffer
            # Groessenordnungs-Fenster: Faktor > 1000 spricht fuer
            # verschiedene Einheiten, nicht fuer einen Widerspruch.
            _n_quotient = max(_n_wert, _n_schwelle) / max(min(_n_wert, _n_schwelle), 1e-9)
            if _n_quotient <= 1000:
                _n_op = re.sub(r"\s+", " ", _n_m.group(1))
                if _n_op == "mindestens":
                    _n_wahr = _n_wert >= _n_schwelle
                elif _n_op in ("höchstens", "hoechstens"):
                    _n_wahr = _n_wert <= _n_schwelle
                elif _n_op in ("über", "ueber", "mehr als"):
                    _n_wahr = _n_wert > _n_schwelle
                else:                                   # unter / weniger als
                    _n_wahr = _n_wert < _n_schwelle
                _n_neg = schwelle_verneint(_claim_lc, _n_m.start())
                if _n_neg:
                    _n_wahr = not _n_wahr
                _n_ziel = "true" if _n_wahr else "false"
                _n_alt = result["verdict"]
                if ((_n_wahr and _n_alt in ("false", "mostly_false"))
                        or (not _n_wahr and _n_alt in ("true", "mostly_true"))):
                    result["verdict"] = _n_ziel
                    logger.warning(
                        f"Muster N (Schwellen-Zuschreibung): Claim "
                        f"'{'nicht ' if _n_neg else ''}{_n_op} "
                        f"{_n_schwelle:g}', Summary schreibt dem Gegenstand "
                        f"{_n_wert:g} zu (Anker: {sorted(_n_woerter)}) — "
                        f"Label '{_n_alt}' auf '{_n_ziel}' korrigiert."
                    )

    # --- Muster Q: die Zahl des Claims gehoert einem alten Jahrgang ---
    # Laeuft nach N (dessen Rechnung praeziser ist, wo sie aufgeht) und vor
    # P/O, die Vergleiche behandeln. Q braucht keinen Vergleich im Claim.
    if result.get("verdict") in ("true", "mostly_true"):
        _q = veraltete_jahrgangszahl(_claim_lc, result.get("summary") or "")
        if _q:
            _q_wert, _q_jahr, _q_neu, _q_neuwert = _q
            _q_alt = result["verdict"]
            result["verdict"] = "mostly_false"
            if isinstance(result.get("confidence"), (int, float)):
                result["confidence"] = min(float(result["confidence"]), 0.75)
            logger.warning(
                f"Muster Q (Jahrgangszahl): Claim nennt {_q_wert:g} % ohne "
                f"Jahr; die Begruendung ordnet {_q_wert:g} % dem Jahr "
                f"{_q_jahr} zu und fuehrt fuer {_q_neu} {_q_neuwert:g} % — "
                f"Label '{_q_alt}' auf 'mostly_false' korrigiert."
            )

    # Vor P und O: Ist der scheinbare Komparativ ein NOMEN auf -er? Dann
    # gibt es keinen Vergleich, und beide Muster muessen schweigen. Siehe
    # komparativ_ist_nomen() — live am 26.10.2026 drehte O ein richtiges
    # 'false' auf 'true', weil "Climate Action Tracker als" wie
    # "puenktlicher als" aussah.
    _kein_vergleich = komparativ_ist_nomen(original_claim or "")
    if _kein_vergleich:
        logger.info(
            "Muster O/P: scheinbarer Komparativ ist ein Nomen auf -er — "
            "kein Vergleich, beide Muster schweigen."
        )

    # --- Muster P: Vergleichs-Claim gegen die Zahlen beider Seiten ---
    # Vor Muster O, weil Rechnen praeziser ist als das Wort-Muster: P
    # entscheidet in BEIDE Richtungen, O nur die eine. Siehe
    # vergleich_rechnerisch().
    _p_summary = (result.get("summary") or "").lower()
    _p_entschieden = False
    if (not _kein_vergleich
            and result.get("verdict") in ("true", "mostly_true", "false", "mostly_false")
            and _p_summary):
        _p_wahr = vergleich_rechnerisch(_claim_lc, _p_summary)
        if _p_wahr is not None and vergleich_negiert(_claim_lc):
            _p_wahr = not _p_wahr     # "A ist NICHT xer als B"
        if _p_wahr is not None:
            # P hat entschieden — O darf danach nicht mehr daran ruehren.
            # Live am 27.9.2026 gemessen: Bei "Die Deutsche Bahn ist nicht
            # puenktlicher als die ÖBB" korrigierte P richtig auf 'true',
            # und O machte es direkt danach wieder zu 'false'. P rechnet
            # mit den Zahlen beider Seiten, O liest Woerter; die praezisere
            # Instanz gewinnt, wie N vor M.
            _p_entschieden = True
            _p_ziel = "true" if _p_wahr else "false"
            _p_alt = result["verdict"]
            if ((_p_wahr and _p_alt in ("false", "mostly_false"))
                    or (not _p_wahr and _p_alt in ("true", "mostly_true"))):
                result["verdict"] = _p_ziel
                logger.warning(
                    f"Muster P (Vergleich gerechnet): Die Summary schreibt "
                    f"beiden Seiten Zahlen zu, die den Claim "
                    f"{'bestaetigen' if _p_wahr else 'widerlegen'} — Label "
                    f"'{_p_alt}' auf '{_p_ziel}' korrigiert."
                )

    # --- Muster O: Vergleichs-Claim gegen die eigene Begruendung (HART40) ---
    # Der Claim vergleicht zwei Groessen ("A ist puenktlicher als B"), die
    # Summary bejaht genau diesen Vergleich — und das Label verneint ihn.
    # Muster N greift hier nicht, weil der Claim keine Schwellenzahl nennt.
    # Nur diese Richtung: eine bejahende Begruendung unter einem
    # verneinenden Label. Siehe summary_bestaetigt_vergleich().
    # NICHT .lower() — siehe summary_bestaetigt_vergleich(): der
    # Satz-Splitter braucht die Grossschreibung als Satzanfang.
    _o_summary = "" if _kein_vergleich else (result.get("summary") or "")
    _o_ja = bool(_o_summary) and summary_bestaetigt_vergleich(_claim_lc, _o_summary)
    _o_nein = bool(_o_summary) and summary_dreht_vergleich(_claim_lc, _o_summary)
    if _o_ja and _o_nein:
        # Ein Satz bejaht den Vergleich, ein anderer dreht ihn um. Das ist
        # kein Widerspruch zum Label, sondern eine Summary mit zwei
        # Messgroessen — hier schweigt das Muster.
        logger.warning(
            "Muster O: Die Summary bejaht UND dreht denselben Vergleich "
            "(zwei Messgroessen) — kein Eingriff."
        )
        _o_ja = _o_nein = False
    if _o_ja and not _p_entschieden:
        # Ist der Claim selbst verneint ("A ist NICHT xer als B"), dann
        # WIDERLEGT eine bejahende Summary ihn — dieselbe Lehre wie bei
        # Muster P (HART40-B).
        _o_negiert = vergleich_negiert(_claim_lc)
        _o_ziel = "false" if _o_negiert else "true"
        _o_falsch = ("true", "mostly_true") if _o_negiert else ("false", "mostly_false")
        if result.get("verdict") in _o_falsch:
            _o_alt = result["verdict"]
            result["verdict"] = _o_ziel
            logger.warning(
                f"Muster O (Vergleich{', verneint' if _o_negiert else ''}): "
                f"Die Summary bejaht den Vergleich, das Label '{_o_alt}' "
                f"widerspricht — auf '{_o_ziel}' korrigiert."
            )

    # Gegenrichtung: Die Summary dreht den Vergleich um. Bis zum 27.9.2026
    # deckte nur Muster P diese Richtung ab, ueber die Zahlen beider Seiten.
    # Fuer "mehr X als Y" rechnet P bewusst nicht (siehe dort), und damit
    # blieb HART30-C Nr. 29 unkorrigiert: Claim "mehr Männer als Frauen
    # ermordet" true@0.85, Summary "also mehr FRAUEN als MÄNNER".
    elif _o_nein and not _p_entschieden:
        _o_negiert = vergleich_negiert(_claim_lc)
        _o_ziel = "true" if _o_negiert else "false"
        _o_falsch = ("false", "mostly_false") if _o_negiert else ("true", "mostly_true")
        if result.get("verdict") in _o_falsch:
            _o_alt = result["verdict"]
            result["verdict"] = _o_ziel
            logger.warning(
                f"Muster O (Vergleich gedreht"
                f"{', verneint' if _o_negiert else ''}): Die Summary sagt "
                f"denselben Vergleich mit vertauschten Seiten, das Label "
                f"'{_o_alt}' widerspricht — auf '{_o_ziel}' korrigiert."
            )

    # --- Zaehlweisen-Guard: ein Vergleich ohne genannte Zaehlweise ---------
    # Gemessen am 12.10.2026: Der Dienst bejahte BEIDE Richtungen desselben
    # Vergleichs mit 0,85 — "mehr Frauen als Männer ermordet" UND "mehr
    # männliche als weibliche Mordopfer", "Mauna Kea höher als der Everest"
    # UND "der Everest höher als der Mauna Kea". Hoechstens eine Seite kann
    # stimmen. Beide Fakten sagen selbst, dass die Antwort von der Zaehlweise
    # abhaengt ("Drei Zaehlweisen, die oft vermischt werden"; "Pauschal ohne
    # Spezifizierung: alle 3 Antworten richtig") — das Label sagt es nicht.
    #
    # Hier wird NICHT gerechnet. Muster P hat die Rechnung fuer "mehr X als
    # Y" in PR #227 bewusst stillgelegt, mit genau diesem Fall als Grund;
    # eine Nachmessung am 12.10.2026 bestaetigte es (satzweise gerechnet
    # sagt die Arithmetik fuer beide GEGENSAETZLICHEN Behauptungen "falsch",
    # weil sie jeweils die andere Zaehlweise greift). Statt die Richtung zu
    # erraten, wird gesagt, was bekannt ist: ohne Zaehlweise keine Seite.
    #
    # Nennt die Behauptung die Zaehlweise selbst ("bei vollendeten Morden"),
    # ist sie eindeutig — dann schweigt der Guard und das Label bleibt.
    # "mixed" ist hier mit dabei, nicht nur die bestimmten Labels — und das
    # ist eine Korrektur an der ersten Fassung (12.10.2026). Live gemessen:
    # Die Prompt-Regel wirkt, das Modell antwortete auf drei der vier
    # Ausloeser von selbst "mixed" — und behielt dabei 0,9. Der Guard sah
    # das Label nicht an, weil es nicht in _BESTIMMTE_LABELS steht. Damit
    # bekam DIESELBE Erkenntnislage 0,6 oder 0,9, je nachdem, wer sie
    # gezogen hat. Der Deckel gilt jetzt unabhaengig davon; das Label
    # bleibt dann unberuehrt, nur die Konfidenz und die Nuance kommen dazu.
    if result.get("verdict") in _BESTIMMTE_LABELS + ("mixed",):
        # Es zaehlt die Quelle, auf der das Verdict RUHT — nicht die
        # erste, die irgendwo mehrere Zaehlweisen deklariert. Deshalb
        # werden alle Deklarationen gesammelt und eine belegte
        # vorgezogen; siehe _quelle_traegt_das_verdict.
        _zw_namen: tuple[str, ...] = ()
        _zw_kandidaten: list[tuple[tuple[str, ...], dict, str]] = []
        for _sd in source_results:
            if not isinstance(_sd, dict):
                continue
            for _r in _sd.get("results", []):
                if not isinstance(_r, dict):
                    continue
                _gefunden = zaehlweisen_aus_text(_r.get("display_value", ""))
                if _gefunden:
                    _zw_kandidaten.append(
                        (_gefunden, _r, _sd.get("source", "") or ""))
                    break
        _zw_unentscheidbar = False
        for _namen, _row, _label in _zw_kandidaten:
            _traegt = _quelle_traegt_das_verdict(
                _row, _label, result.get("evidence"))
            if _traegt:
                _zw_namen = _namen
                break
            if _traegt is None:
                _zw_unentscheidbar = True
                if not _zw_namen:
                    _zw_namen = _namen
        if _zw_kandidaten and not _zw_namen and not _zw_unentscheidbar:
            logger.warning(
                "Zaehlweisen-Guard: "
                f"{len(_zw_kandidaten)} Deklaration(en) abgerufen, aber "
                "keine davon traegt das Verdict (nicht unter den Belegen) "
                "— Label bleibt."
            )
        if (_zw_namen and not _kein_vergleich
                and _claim_ist_vergleichsfrage(_claim_lc,
                                               original_claim or "")):
            _zw_genannt = claim_nennt_zaehlweise(original_claim or "", _zw_namen)
            if _zw_genannt:
                logger.warning(
                    f"Zaehlweisen-Guard: Die Behauptung nennt die Zaehlweise "
                    f"selbst ('{_zw_genannt}') — Label "
                    f"'{result.get('verdict')}' bleibt."
                )
            else:
                _zw_alt = result["verdict"]
                _zw_war_schon_mixed = _zw_alt == "mixed"
                result["verdict"] = "mixed"
                try:
                    result["confidence"] = min(
                        float(result.get("confidence", 0.6)),
                        _ZW_KONFIDENZ_DECKEL)
                except (TypeError, ValueError):
                    result["confidence"] = _ZW_KONFIDENZ_DECKEL
                _zw_hinweis = (
                    "Die Antwort haengt davon ab, was gezaehlt wird — die "
                    "Quelle unterscheidet: "
                    + ", ".join(_zw_namen)
                    + ". Die Behauptung nennt keine davon."
                )
                _zw_bisher = (result.get("nuance") or "").strip()
                result["nuance"] = (f"{_zw_bisher} {_zw_hinweis}".strip()
                                    if _zw_bisher else _zw_hinweis)
                logger.warning(
                    f"Zaehlweisen-Guard: Vergleich ohne genannte Zaehlweise "
                    f"({len(_zw_namen)} deklariert: {list(_zw_namen)}) — "
                    + ("Label war schon 'mixed', Konfidenz auf "
                       f"{result['confidence']} gedeckelt."
                       if _zw_war_schon_mixed else
                       f"Label '{_zw_alt}' auf 'mixed' abgewertet.")
                )

    # --- Gesamtlaenge ist keine Rangliste im Land -------------------------
    # Die Wikidata-Fluss-Abfrage liefert P2043, die Laenge des GANZEN
    # Flusses. Eine Rangliste "laengster Fluss des Landes" folgt daraus
    # NICHT: Der Rhein fuehrt 865 seiner 1.233 km durch Deutschland, die
    # Donau 647 von 2.850 — nach Gesamtlaenge steht die Donau vorn, im
    # Land der Rhein. Wikidata fuehrt die Strecke je Land nicht; direkt
    # gegen WDQS geprueft (28.10.2026): Die Donau hat GENAU EINE
    # Laengenangabe, ohne Land-Qualifikator. Keine Abfrage kann das also
    # liefern.
    #
    # Die Zeile sagt das selbst — _format_row haengt an jede Fluss-Zeile
    # "GESAMTlaenge des Flusses, NICHT die Strecke im angefragten Land".
    # Live am 28.10.2026 gemessen: Das Modell BEFOLGT den Hinweis — in
    # einer Formulierung von zwei:
    #
    #   "Welcher ist der längste Fluss Österreichs?"
    #       -> unverifiable: "Die Wikidata-Einträge beziehen sich auf die
    #          Gesamtlänge …, nicht auf die Strecke innerhalb Österreichs"
    #   "Wie lang ist der längste Fluss Deutschlands?"
    #       -> true @ 0,85: "Der längste Fluss Deutschlands ist die Donau
    #          mit einer Gesamtlänge von 2.850 km, wobei die Strecke
    #          innerhalb Deutschlands 647 km beträgt"
    #
    # Dieselben drei Zeilen, derselbe Hinweis, zwei Antworten — die zweite
    # nennt die 647 km und stellt die Donau trotzdem an die Spitze. Ein
    # Hinweis in den Daten kann eine Zuordnung nicht erzwingen (#285),
    # also tut es der Waechter.
    #
    # Er greift NUR, wenn das Verdict ausschliesslich auf solchen Zeilen
    # ruht. Gemessen ueber fuenf Formulierungen: Wo Wikipedia mitbelegt,
    # antwortete der Dienst richtig ("nicht der längste Fluss in
    # Deutschland. … der Rhein mit 1.233 km, davon 865 km in
    # Deutschland") — diese Faelle bleiben unberuehrt.
    #
    # Label "unverifiable" wie beim Prognose-Guard: Das ist keine geratene
    # Richtung, sondern die Beleglage. Ein gedeckeltes "true" haette die
    # falsche Rangliste in der Schlagzeile stehen gelassen.
    if result.get("verdict") in _BESTIMMTE_LABELS + ("mixed",):
        _fl_zeilen = []
        for _sd in source_results:
            if not isinstance(_sd, dict):
                continue
            for _r in _sd.get("results", []):
                if (isinstance(_r, dict)
                        and GESAMTLAENGE_MARKER in (_r.get("display_value")
                                                    or "")):
                    _fl_zeilen.append(_r)
        if _fl_zeilen:
            _fl_urls = {_url_kern(_r.get("url") or "") for _r in _fl_zeilen}
            _fl_urls.discard("")
            _fl_belege = [e for e in (result.get("evidence") or [])
                          if isinstance(e, dict)]
            _fl_beleg_urls = {_url_kern(e.get("url") or "")
                              for e in _fl_belege}
            _fl_beleg_urls.discard("")
            _fl_nur_gesamtlaenge = bool(
                _fl_belege and _fl_beleg_urls
                and _fl_beleg_urls <= _fl_urls)
            if _fl_nur_gesamtlaenge:
                _fl_alt = result["verdict"]
                result["verdict"] = "unverifiable"
                result["confidence"] = 0.10
                _fl_hinweis = (
                    "Unsere Quellen fuehren nur die GESAMTlaenge der "
                    "Fluesse, nicht die Strecke im Land. Daraus folgt "
                    "keine Rangfolge innerhalb eines Landes: Der Rhein "
                    "fuehrt 865 seiner 1.233 km durch Deutschland, die "
                    "Donau 647 von 2.850."
                )
                _fl_bisher = (result.get("nuance") or "").strip()
                result["nuance"] = (f"{_fl_bisher} {_fl_hinweis}".strip()
                                    if _fl_bisher else _fl_hinweis)
                logger.warning(
                    f"Fluss-Guard: Rangfolge im Land aus {len(_fl_zeilen)} "
                    f"Gesamtlaengen-Zeile(n) — Label '{_fl_alt}' auf "
                    f"'unverifiable' gesetzt, weil alle "
                    f"{len(_fl_belege)} Belege aus diesen Zeilen stammen."
                )

    # --- Muster M: Umdeutung der Claim-Zahl bei Label "true" (QA50F) ---
    # Auffangnetz hinter Muster N: Wenn die Summary die Claim-Zahl
    # umdeutet, aber keine vergleichbare Zahl zuschreibt (oder die
    # Zuschreibung mehrdeutig bleibt), bleibt nur die Abwertung.
    # MUSS nach dem Consistency-Check laufen — sonst ueberschreibt ihn die
    # Schlussformel-Erkennung. Abgewertet wird auf "mixed", nicht auf
    # "false": Die Umdeutung sagt, dass die Zahl etwas anderes meint, nicht
    # zwingend, dass die Behauptung in jeder Lesart falsch ist. "mixed" mit
    # der erklaerenden Summary ist ehrlich; "true" mit derselben Summary
    # behauptet das Gegenteil der eigenen Begruendung.
    _m_summary = (result.get("summary") or "").lower()
    if (result.get("verdict") in ("true", "mostly_true")
            and _UMDEUTUNG_MUSTER.search(_m_summary)
            and not _BESTAETIGUNG_MUSTER.search(_m_summary)):
        _alt_verdict = result["verdict"]
        result["verdict"] = "mixed"
        try:
            result["confidence"] = min(float(result.get("confidence", 0.6)), 0.6)
        except (TypeError, ValueError):
            result["confidence"] = 0.6
        logger.warning(
            f"Muster M (Umdeutung): Summary deutet die Claim-Zahl um, "
            f"Label war '{_alt_verdict}' — auf 'mixed' abgewertet."
        )

    # --- Gegenwarts-Guard (QA50E-Befund 3, 2026-09-07) ---
    # "Laut Eurobarometer vertrauen HEUTE 51 Prozent der EU" bekam true@0.9.
    # Die Zahl stimmt — aus dem Standard Eurobarometer 102 vom Herbst 2024.
    # Das System WUSSTE das: die Nuance sagte woertlich "Stand Herbst 2024,
    # aktuellere Daten liegen nicht vor". Nur das Verdict sagte es nicht.
    #
    # Ein Gegenwarts-Wort ist eine eigene Tatsachenbehauptung. Ein zwei Jahre
    # alter Messwert kann sie nicht bestaetigen — die Zahl war damals richtig,
    # ueber heute sagt sie nichts.
    #
    # Gemessen an sechs echten Laeufen (2026-09-07), Regel greift bei:
    #   Gegenwarts-Wort + MESSWERT im Claim + verdict "true"
    #   + juengstes Jahr in der SUMMARY >= 2 Jahre zurueck
    #
    # Warum nur die Summary und nicht auch die Nuance: die Nuance zum
    # Eurobarometer-Fall lautete "Aktuellere Daten (2025/2026) liegen nicht
    # vor" — dort steht 2026 als VERNEINUNG. Wer beide Felder zusammenwirft,
    # liest daraus einen frischen Datenstand und der Guard greift nie.
    #
    # Warum ein Messwert verlangt wird: "Heute gilt ein Kopftuchverbot" ist
    # ein fortdauernder Rechtszustand, kein Messpunkt — ein Gesetz von 2019
    # gilt heute weiter. Ohne diese Bedingung wuerde der Guard wahre Claims
    # abwerten. Auch das ist gemessen, nicht vermutet.
    import datetime as _dt
    _GEGENWART = ("heute", "aktuell", "derzeit", "momentan", "zurzeit",
                  "zur zeit", "gegenwärtig", "gegenwaertig", "inzwischen",
                  "mittlerweile", "jetzt", "im moment")
    _MESSWERT_RE = re.compile(
        r"\d+(?:[.,]\d+)?\s*(?:%|prozent|punkte|punkten|von \d+)", re.I)
    _JAHR_RE = re.compile(r"\b(19[5-9]\d|20[0-3]\d)\b")
    _MAX_DATENALTER = 2  # Jahre

    if result.get("verdict") == "true":
        _cl = (original_claim or "").lower()
        _hat_gegenwart = any(t in _cl for t in _GEGENWART)
        _hat_messwert = bool(_MESSWERT_RE.search(_cl))
        if _hat_gegenwart and _hat_messwert:
            _jetzt = _dt.date.today().year
            _jahre = [int(j) for j in _JAHR_RE.findall(result.get("summary") or "")
                      if int(j) <= _jetzt]
            if _jahre and (_jetzt - max(_jahre)) >= _MAX_DATENALTER:
                _stand = max(_jahre)
                _alt_v = result["verdict"]
                _alt_c = result.get("confidence", 0)
                result["verdict"] = "mostly_true"
                result["confidence"] = min(_alt_c, 0.75)
                _zusatz = (
                    f"ZEITBEZUG: Die Zahl stammt aus {_stand}, die Behauptung "
                    f"spricht von heute. Für {_jetzt} liegt in den geprüften "
                    f"Quellen kein neuerer Wert vor — der Wert kann sich "
                    f"seither geändert haben.")
                _bisher = (result.get("nuance") or "").strip()
                result["nuance"] = (f"{_bisher} {_zusatz}".strip()
                                    if _bisher else _zusatz)
                logger.warning(
                    "Gegenwarts-Guard: Claim spricht von heute, juengster "
                    "Datenstand in der Summary ist %s (%s Jahre alt). "
                    "'%s' @ %.2f -> 'mostly_true' @ %.2f.",
                    _stand, _jetzt - _stand, _alt_v, _alt_c,
                    result["confidence"])

    # --- Wahlprognose-Guard (Politik-Tabu #2, Bug #38, 2026-06-04) ---
    # MUST run AFTER the consistency check, otherwise the consistency
    # check detects "überwiegend falsch" in the summary and overrides
    # unverifiable back to false. This guard has final authority.
    import re
    # Gepruft wird gegen den NORMALISIERTEN Claim, die Muster stehen deshalb
    # in gefalteter Schreibweise („duerfte", „naechste"). Vorher trugen sie
    # Umlaute und liefen gegen ein blosses .lower(): „Die SPOE duerfte die
    # naechste Wahl gewinnen" passierte den Guard ungehindert — 4 von 5
    # realistischen Prognose-Claims in ASCII-Umschrift. Fuer einen
    # oesterreichischen Dienst ist das keine Randschreibweise.
    #
    # Bewusst NICHT die Varianten aufzaehlen („dürfte|duerfte"): dieselbe
    # Falle wie bei den Frontex-Flexionsformen (#141) — wer aufzaehlt,
    # vergisst welche.
    _claim_norm = normalisiere(original_claim or "")
    _PROGNOSE_PATTERNS = (
        r"\b(wird|werden|duerfte|koennte|soll)\b.{0,40}\bwahl\w*\b.{0,20}\b(gewinnen|verlieren|siegen)",
        r"\b(wird|werden|duerfte|koennte|soll)\b.{0,30}\b(staerkste|staerkster|schwaechste|erste|erster)\b.{0,20}\b(partei|kraft|fraktion)",
        r"\bwahl\w*\b.{0,20}\b(gewinnen|verlieren|siegen)\b.{0,20}\b(wird|werden|duerfte)",
        r"\bnaechste\w*\b.{0,20}\b(wahl|nationalratswahl|landtagswahl|europawahl|bundestag)",
    )
    # Bewusst kuerzer als _PARTY_TOKENS in _topic_match.py: dieser Guard
    # greift bei PARTEI-Prognosen, nicht bei Personen-Aussagen.
    _PARTY_TOKENS_SHORT = norm_terme(
        "fpö", "spö", "övp", "neos",
        "grüne", "afd", "cdu", "csu", "spd", "linke",
    )
    is_prognose = (
        any(re.search(p, _claim_norm) for p in _PROGNOSE_PATTERNS)
        and any(t in _claim_norm for t in _PARTY_TOKENS_SHORT)
    )
    if is_prognose and result.get("verdict") != "unverifiable":
        old_v = result["verdict"]
        old_c = result.get("confidence", 0)
        result["verdict"] = "unverifiable"
        result["confidence"] = 0.10
        result["nuance"] = (
            "Wahlprognosen sind keine überprüfbaren Fakten. "
            "Evidora bewertet nur abgeschlossene Wahlergebnisse, "
            "keine Vorhersagen über zukünftige Wahlen."
        )
        logger.warning(
            f"Wahlprognose-Guard: overriding '{old_v}' @ {old_c} → "
            f"'unverifiable' @ 0.10 for prediction claim."
        )

    # --- Konfidenz-Deckel bei duenner Beleglage (27.9.2026) ---
    # Ganz am Ende, damit das Label endgueltig ist: Ein Guard, der oben noch
    # korrigiert, soll den Deckel seiner EIGENEN Einstufung bekommen.
    # Fehlender Schluessel heisst UNBEKANNT, nicht null: Ein Result ohne
    # `evidence` kommt aus einem Pfad, der die Belegstufe nie durchlaufen
    # hat (Golden-Fixtures, Teilpfade). Eine leere LISTE dagegen ist eine
    # Messung — und der Fall, den der Beleg-Guard (#166) ohnehin abfaengt.
    if result.get("verdict") in _BESTIMMTE_LABELS and "evidence" in result:
        _belege = result.get("evidence")
        _n = len(_belege) if isinstance(_belege, (list, tuple)) else 0
        _deckel = deckel_fuer(_n)
        if _deckel is not None:
            try:
                _alt = float(result.get("confidence", 0) or 0)
            except (TypeError, ValueError):
                _alt = 0.0
            if _alt > _deckel:
                result["confidence"] = _deckel
                logger.info(
                    f"Konfidenz-Deckel: {_n} Beleg(e) -> {_alt:.2f} auf "
                    f"{_deckel:.2f} gesenkt (Label '{result['verdict']}')."
                )

    # --- Muster R: Die Begruendung widerspricht SICH SELBST ---------------
    # Kein Label-Wechsel: Welche Haelfte des Widerspruchs stimmt, ist von
    # hier aus nicht zu entscheiden. Gesenkt wird die Konfidenz — auf
    # dieselbe Stufe wie bei Muster M und beim Zaehlweisen-Guard, die aus
    # demselben Grund abwerten.
    _r_stelle = superlativ_am_laufenden_subjekt(result.get("summary") or "")
    if _r_stelle and result.get("verdict") in _BESTIMMTE_LABELS:
        try:
            _r_alt = float(result.get("confidence", 0) or 0)
        except (TypeError, ValueError):
            _r_alt = 0.0
        if _r_alt > _ZW_KONFIDENZ_DECKEL:
            result["confidence"] = _ZW_KONFIDENZ_DECKEL
            logger.warning(
                f"Muster R: Superlativ ueber abgeschlossene Perioden am "
                f"LAUFENDEN Subjekt — die Begruendung widerspricht sich "
                f"selbst. Konfidenz {_r_alt:.2f} -> "
                f"{_ZW_KONFIDENZ_DECKEL:.2f}. Stelle: {_r_stelle[:90]!r}"
            )
        _r_hinweis = (
            "Hinweis: Die Begruendung nennt eine laufende Periode als "
            "Extremwert unter ABGESCHLOSSENEN Perioden. Solange die Periode "
            "laeuft, ist dieser Rang nicht bestimmbar."
        )
        _r_bisher = result.get("nuance")
        result["nuance"] = (f"{_r_bisher} {_r_hinweis}".strip()
                            if _r_bisher else _r_hinweis)

    # Clean up internal flags before returning
    result.pop("_struct_override_fired", None)

    return result


# Confidence-Ceiling, wenn die Claim-Analyse auf den _fallback degradiert ist.
# Bewusst moderat (nicht 0.0): viele Static-First-Packs + Faktencheck-RSS
# triggern auf dem Roh-Claim-Text und liefern auch ohne Analyzer-JSON solide
# Belege. Der Cap verhindert nur das selbstsichere Verdict auf reduzierter
# Quellen-Basis — er nullt eine gut belegte Bewertung nicht.
# Ein bestimmtes Verdict ohne einen einzigen zitierbaren Beleg. Der Prompt
# verlangt das Gegenteil ("If no evidence remains after the relevance filter,
# set verdict to unverifiable"), und die Gueltigkeitspruefung im Synthesizer
# prueft nur, ob das FELD existiert — eine leere Liste besteht sie.
#
# Gemessen an QA50F (50 Claims, 2026-09-07):
#     18 Claims ohne Evidenz
#        davon 12 mit Verdict "unverifiable"  <- korrekt, nichts zu zitieren
#        davon  6 mit BESTIMMTEM Verdict      <- diese hier
#
# Die sechs zerfallen in zwei Muster, beide gleich behandelt:
#   * Quellen lieferten reichlich (#3: 14 Treffer), zitiert wurde nichts.
#   * Kaum Quellen (#46/#47/#50: je 2), die Antwort kam aus dem Vorwissen.
#
# Bewusst KEINE Abwertung auf "unverifiable": in fuenf der sechs Faelle war
# die Antwort richtig, und eine richtige Antwort wegzuwerfen macht den Dienst
# schlechter, nicht ehrlicher. Was fehlt, ist nicht das Urteil, sondern der
# Beleg — also wird die SELBSTSICHERHEIT gekappt und der fehlende Beleg
# ausgesprochen. Dieselbe Logik wie beim Degraded-Analysis-Guard darunter.
UNBELEGT_CONFIDENCE_CAP = 0.5


def apply_unbelegt_cap(synthesis, lang="de", cap=UNBELEGT_CONFIDENCE_CAP):
    """Kappt die Konfidenz, wenn ein bestimmtes Verdict keinen Beleg nennt.

    Ein Faktencheck-Dienst, der recht hat und nichts zitieren kann, hat Glueck
    gehabt — der Nutzer sieht keinen Beleg und kann nichts nachpruefen. Das
    darf nicht mit 0,85 Konfidenz ausgeliefert werden.

    Mutiert ``synthesis`` und gibt es zurueck. No-op bei ``unverifiable``
    (dort ist fehlende Evidenz die richtige Antwort) und wenn Evidenz da ist.
    """
    if synthesis.get("verdict") == "unverifiable":
        return synthesis
    if synthesis.get("evidence"):
        return synthesis

    synthesis["_ohne_beleg"] = True
    orig = synthesis.get("confidence") or 0.0
    if orig > cap:
        synthesis["confidence"] = cap

    hinweis = (
        "Hinweis: Zu dieser Bewertung konnte keine einzelne Quelle als Beleg "
        "zitiert werden — sie stuetzt sich auf die Gesamtschau der "
        "abgerufenen Daten, nicht auf einen benannten Nachweis."
        if lang == "de" else
        "Note: No single source could be cited for this verdict — it rests on "
        "the overall picture of the retrieved data, not on a named reference."
    )
    bisher = synthesis.get("nuance")
    synthesis["nuance"] = f"{bisher} {hinweis}".strip() if bisher else hinweis

    logger.warning(
        "Verdict ohne Beleg: '%s' hat keine Evidenz-Eintraege. "
        "Konfidenz %.2f -> %.2f, Hinweis angehaengt.",
        synthesis.get("verdict"), orig, synthesis.get("confidence") or 0.0,
    )
    return synthesis


VAGE_MENGE_CONFIDENCE_CAP = 0.7

# Mengenwoerter ohne Schwelle. Wortgrenzen sind Pflicht: "viel" als Substring
# faengt "vielleicht" und "Vielfalt" (dieselbe Klasse wie das "alle "/"Kristalle"
# der EZB-Regex).
#: "wie " unmittelbar vor der Mengenangabe. Eigene Konstante, damit der
#: Zweck im Code steht und nicht nur im Kommentar.
_INTERROGATIV_DAVOR = re.compile(r"(?<![a-z])wie\s+$")

_VAGE_MENGE = re.compile(
    r"(?<![a-z])("
    r"kaum|viele[nrms]?|viel|wenige[nrms]?|zahlreiche[nrms]?|unzaehlige[nrms]?|"
    r"massenhaft|scharenweise|nennenswert|"
    r"so gut wie keine[nrms]?|so gut wie kein|fast keine[nrms]?|fast kein|"
    r"eine menge|ein grossteil|kaum noch|so gut wie niemand|fast niemand"
    r")(?![a-z])"
)

# INTENSITAETS-Urteile, GEBUNDEN an ein Adjektiv. "besonders stark" hat so
# wenig eine Schwelle wie "viele" — bis zum 26.10.2026 kannte die Regel aber
# nur Mengenwoerter, und "Die Grippewelle ist dieses Jahr besonders stark"
# bekam deshalb mostly_false @ 0.85 statt eines Deckels (QA50I #24).
#
# GEMESSEN ueber 12.155 echte Claims, zwei Fassungen:
#   bloss "besonders|sehr|extrem"      45 Claims neu — darunter Unsinn
#                                      ("wir setzen uns SEHR fuer behinderte
#                                      Menschen ein", "verhielt sich SEHR
#                                      ungebuehrlich"). Verworfen.
#   gebunden an ein Adjektiv           10 Claims neu, 9 davon gewollt
#                                      ("Atomkraft hat eine sehr niedrige
#                                      CO2-Bilanz", "Napoleon war besonders
#                                      klein", "Polizeigewalt ist nur sehr
#                                      selten"). Diese Fassung.
# Der Deckel aendert nur die Konfidenz, nie das Verdict — der eine
# Grenzfall (ein Foto bei "besonders niedrigen Temperaturen") kostet also
# 0,15 Konfidenz und sonst nichts.
_VAGE_INTENSITAET = re.compile(
    r"(?<![a-z])(besonders|sehr|ungewoehnlich|aussergewoehnlich|extrem)\s+"
    r"(stark|schwach|hoch|niedrig|haeufig|selten|gross|klein|"
    r"heiss|kalt|warm|gefaehrlich|gering|intensiv|massiv|"
    r"gut|schlecht|schnell|langsam)[a-z]{0,3}(?![a-z])"
)

# Eine Zahl MIT Schwellen-Wort ist eine pruefbare Grenze, keine vage Menge.
# Eine blosse Jahreszahl ist keine — deshalb steht hier nicht \d allein.
_SCHWELLE = re.compile(
    r"(mehr als|weniger als|unter|ueber|mindestens|hoechstens|maximal|minimal)"
    r"\s+\d|\d+\s*(%|prozent)"
)

# Eine BEZUGSBASIS ist auch eine Schwelle, nur ohne Zahl: „ueberproportional
# viele" heisst „mehr als der Bevoelkerungsanteil" und ist damit pruefbar.
# Live gemessen: „Migranten begehen ueberproportional viele Straftaten" bekam
# den Deckel samt Hinweis „ohne feste Schwelle" — der Hinweis war dort
# schlicht unwahr. Ein falscher Vorbehalt ist so schaedlich wie ein
# fehlender, und bei heiklen Themen besonders.
_BEZUGSBASIS = re.compile(
    r"(?<![a-z])("
    r"ueberproportional|unterproportional|proportional|anteilig|prozentual|"
    r"pro kopf|je einwohner|pro einwohner|im verhaeltnis zu[rm]?|gemessen an|"
    r"gemessen am|bezogen auf|im vergleich zu[rm]?"
    r")(?![a-z])"
)

_BESTIMMTE_VERDICTS = ("true", "mostly_true", "false", "mostly_false")


def hat_vage_mengenangabe(claim: str) -> bool:
    """Enthaelt der Claim eine Mengenangabe ohne feste Schwelle?

    „kaum", „viele", „zahlreiche" haben keine Grenze, ab der sie zutreffen.
    Nennt der Claim dagegen selbst eine Schwelle („mehr als 3.000", „unter
    5 %") ODER eine Bezugsbasis („ueberproportional", „pro Kopf", „gemessen
    an"), ist er pruefbar und faellt nicht unter die Regel — eine
    Bezugsbasis ist eine Schwelle ohne Zahl.
    """
    if not claim:
        return False
    n = normalisiere(claim)
    if _SCHWELLE.search(n) or _BEZUGSBASIS.search(n):
        return False
    if _VAGE_INTENSITAET.search(n):
        return True
    # "wie viel(e)" ist ein INTERROGATIV, keine Mengenangabe — dasselbe
    # Wort in einer anderen Rolle. Live am 30.10.2026 gemessen:
    #
    #   "Wie viele Erfolgskriterien hat WCAG 2.2?"   true @ 0,70
    #   "WCAG 2.2 hat 86 Erfolgskriterien"           true @ 0,80
    #
    # Beide Antworten nannten dieselbe richtige Zahl (86 aktive, 87
    # gelistet). Die FRAGE bekam trotzdem den Deckel und dazu den Hinweis
    # "nutzt eine Angabe ohne feste Schwelle (etwa 'kaum', 'viele')" —
    # eine Auskunft, die schlicht nicht stimmt. Die Form der Eingabe ist
    # kein Grund fuer einen Deckel (#232).
    #
    # Geprueft wird die linke Nachbarschaft jedes einzelnen Treffers,
    # nicht der ganze Claim: "So viele Menschen wie nie" enthaelt beides
    # und muss weiter greifen.
    #
    # Gemessen ueber 11.032 echte Claims: 251 -> 245 gedeckelt. Die
    # sechs sind alle Zaehlfragen ("Wie viele Menschen sind im
    # Pandemie-Jahr 2020 gestorben?", "Wie viel Kosten entstehen durch
    # Fluechtlinge?"). "so viele", "viele", "kaum" bleiben unberuehrt.
    #
    # ⚠️ Die alte Zusammenschreibung "wieviele" war nie betroffen: Die
    # linke Wortgrenze in _VAGE_MENGE verhindert den Treffer schon.
    for m in _VAGE_MENGE.finditer(n):
        if _INTERROGATIV_DAVOR.search(n[max(0, m.start() - 9):m.start()]):
            continue
        return True
    return False


def apply_vage_menge_cap(synthesis, claim, lang="de",
                         cap=VAGE_MENGE_CONFIDENCE_CAP):
    """Kappt die Konfidenz bei Mengenangaben ohne Schwelle.

    QA50F-Befund 5, gemessen als Spiegel-Paar gegen die Live-Instanz:

        „Ueber die oestliche Landgrenze kommen kaum noch Menschen"      true@0.9
        „Ueber die oestliche Landgrenze kommen weiterhin viele Menschen" true@0.9

    Beide Richtungen wahr, auf derselben Zahl (3.209 Detektionen, 5 % aller
    Grenzuebertritte). Logisch unmoeglich. Dieselben zwei Saetze fuer die
    zentrale Mittelmeerroute (16.454) trennt das System korrekt — der
    Unterschied ist nicht die Logik, sondern die Grauzone.

    #174 hat dem Modell die Bezugsgroesse gegeben (Anteil + groesste Route).
    Nachgemessen: die Zahlen kommen in der Summary an, **der Widerspruch
    bleibt**. Bessere Daten loesen ihn nicht — das Modell stimmt der
    Behauptung zu, egal in welche Richtung sie zeigt.

    Dieser Deckel loest ihn auch nicht. Er sorgt dafuer, dass eine
    Auslegungsfrage nicht mit 0,9 Selbstsicherheit ausgeliefert wird, und
    sagt dem Leser, woran es liegt. Das Verdict bleibt unangetastet: in der
    Grauzone ist die Antwort nicht falsch, nur nicht so sicher, wie sie
    aussah.

    Mutiert ``synthesis`` und gibt es zurueck. No-op bei ``unverifiable`` und
    ``mixed`` (dort ist die Unsicherheit schon ausgesprochen).
    """
    if synthesis.get("verdict") not in _BESTIMMTE_VERDICTS:
        return synthesis
    if not hat_vage_mengenangabe(claim):
        return synthesis

    synthesis["_vage_menge"] = True
    orig = synthesis.get("confidence") or 0.0
    if orig <= cap:
        return synthesis
    synthesis["confidence"] = cap

    hinweis = (
        "Hinweis: Die Behauptung nutzt eine Angabe ohne feste Schwelle "
        "(etwa „kaum“, „viele“ oder „besonders stark“). Ob die genannten "
        "Zahlen sie erfuellen, "
        "ist Auslegungssache — der Zahlenbefund ist belastbarer als die "
        "Bewertung."
        if lang == "de" else
        "Note: The claim uses a wording without a fixed threshold (such "
        "as \"few\", \"many\" or \"particularly strong\"). Whether the figures "
        "meet it is a matter of "
        "interpretation — the figures are firmer than the verdict."
    )
    bisher = synthesis.get("nuance")
    synthesis["nuance"] = f"{bisher} {hinweis}".strip() if bisher else hinweis

    logger.info(
        "Vage Mengenangabe: Verdict '%s', Konfidenz %.2f -> %.2f, "
        "Hinweis angehaengt.",
        synthesis.get("verdict"), orig, synthesis.get("confidence") or 0.0,
    )
    return synthesis


ANALYSIS_FALLBACK_CONFIDENCE_CAP = 0.5


def apply_analysis_fallback_cap(synthesis, analysis, lang="de", cap=ANALYSIS_FALLBACK_CONFIDENCE_CAP):
    """Quick-Win #5 — Degraded-Analysis-Guard.

    Wenn ``claim_analyzer.analyze_claim`` nach dem Retry nur den
    ``_fallback_analysis``-Stub liefern konnte (unparsebares Mistral-JSON),
    sind alle wiss./med./klima-/wirtschafts-Quellen-Flags auf False gesetzt —
    der med./wiss. Pipeline-Zweig faellt weg, das Verdict steht auf duennerer
    Basis als normal. Diese Funktion cappt dann die Konfidenz und haengt einen
    transparenten Hinweis an (analog zur Motivation von Fix #1: kein
    selbstsicheres Verdict auf degradierter Analyse ausliefern).

    Mutiert ``synthesis`` und gibt es zurueck. No-op, wenn kein ``_fallback``
    vorliegt. Bei bereits ``unverifiable``-Verdict nur Observability-Flag, kein
    Cap (Konfidenz ist dort schon 0.0).
    """
    if not (analysis or {}).get("_fallback"):
        return synthesis

    synthesis["_analysis_fallback"] = True

    if synthesis.get("verdict") == "unverifiable":
        return synthesis

    orig_conf = synthesis.get("confidence") or 0.0
    if orig_conf > cap:
        synthesis["confidence"] = cap

    caveat = (
        "Hinweis: Die automatische Claim-Analyse war eingeschraenkt — diese "
        "Bewertung stuetzt sich auf eine reduzierte Quellenauswahl und ist "
        "entsprechend vorsichtig zu interpretieren."
        if lang == "de" else
        "Note: Automated claim analysis was degraded — this verdict draws on a "
        "reduced set of sources and should be read with caution."
    )
    existing = synthesis.get("nuance")
    synthesis["nuance"] = f"{existing} {caveat}".strip() if existing else caveat

    logger.warning(
        "Analysis fallback active — confidence capped %.2f→%.2f, caveat added",
        orig_conf, synthesis.get("confidence") or 0.0,
    )
    return synthesis
