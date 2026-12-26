"""AT Factbook — kuratierte österreichische Faktoide aus offiziellen
Primärquellen, für die kein eigener Online-Service existiert oder die
Datenlage zu fragmentiert für ein generisches Statistik-API ist.

Warum dieser Service?
---------------------
Wir haben in mehreren Verifikations-Runden Claims gesehen, deren Daten
bei offiziellen AT-Stellen (Bildungsdirektion Wien, BMF Förderungs-
bericht) öffentlich verfügbar sind, aber:

- Bildungsdirektion Wien publiziert die Religions-Erhebung als PDF /
  Pressemeldung — kein API.
- BMF Förderungsbericht ist ein jährlicher PDF-Bericht an den
  Nationalrat — kein API.
- Statistik Austria ESVG-Förderquote ist ein Tabellen-Auszug aus den
  VGR — theoretisch via STATcube, aber für eine einzelne Kennzahl
  overkill.

Lösung: **Static-Curated JSON.**  Wir pflegen die für AT-politische
Debatten häufig wiederkehrenden Kennzahlen manuell in
``data/at_factbook.json``.  Refresh-Cadence: einmal pro Jahr (BMF-
Bericht erscheint Q1, Bildungsdirektions-Erhebung Q4).

v1-Themen:
- ``religion_schools_vienna`` — Religionsbekenntnisse Wiener Pflicht-
  schulen (Stichtagserhebung Bildungsdirektion).
- ``federal_subsidies_austria`` — Bundesförderungen 2019-2024
  (BMF-Förderungsbericht + Statistik Austria ESVG-Quote).

GUARDRAILS (siehe project_political_guardrails.md):
- Wir geben keine Bewertung der Daten ab (keine "zu hoch / zu niedrig").
- Wir liefern explizit den Kontext mit (z.B. "Pflichtschulen Wien" ≠
  "alle Schulen Wien" ≠ "alle Schulen Österreich"), damit die Synthese
  Behauptungen nicht mit irreführendem Geltungsbereich bestätigt.
- Bei zeitreihen-basierten Claims liefern wir stets Krisenjahre + Vor-
  Krisen-Niveau mit, damit selektive Basis-/Endjahr-Wahl auffällt.
"""

import json
import logging
import os

logger = logging.getLogger("evidora")

STATIC_JSON_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "data",
    "at_factbook.json",
)

_cache: dict | None = None


# ---------------------------------------------------------------------------
# AT-Kontext (geteilt mit anderen AT-Services)
# ---------------------------------------------------------------------------
from services._schreibweise import normalisiere, norm_terme
_AT_CONTEXT_TERMS = norm_terme(
    "österreich", "austria", "österreichisch",
    "republik österreich", "wien", "vienna",
    "bundeskanzler", "bundesregierung",
    "bmf", "bundesministerium für finanzen",
    "bildungsdirektion",
    "burgenland", "kärnten", "niederösterreich", "oberösterreich",
    "salzburg", "steiermark", "tirol", "vorarlberg",
    "fpö", "övp", "spö", "neos", "grüne",
)


def _has_at_context(claim_lc: str) -> bool:
    # Modul-Grenze: von aussen (Tests, main.py) kommt der Claim nur
    # kleingeschrieben. Die Trigger-Terme dieses Moduls sind seit
    # PR #144 normalisiert — also hier defensiv nachziehen.
    # normalisiere() ist idempotent und lru_cached, kostet also nichts.
    claim_lc = normalisiere(claim_lc)
    return any(_flexion_trifft(claim_lc, t) for t in _AT_CONTEXT_TERMS)


# ---------------------------------------------------------------------------
# Topic 1: Religionsbekenntnisse Wiener Pflichtschulen
# ---------------------------------------------------------------------------
# Trigger erfordert (Religions-Vokabel + Schul-Vokabel + Wien) ODER
# (eine eindeutig Religions+Schule-Kombination wie "muslimische Schüler").
_RELIGION_TERMS = norm_terme(
    "religion", "religiös", "konfession", "bekenntnis", "glaube",
    "muslim", "muslimisch", "islam", "islamisch",
    "christ", "christlich", "katholisch", "katholik",
    "orthodox", "evangelisch", "protestant",
    "jüdisch", "judentum",
    "ohne bekenntnis", "konfessionslos",
    # Wiener Schulstatistik geht auch um Sprache + Staatsbürgerschaft —
    # selber Datensatz (Bildungsdirektion Wien), gleicher Topic-Trigger.
    "umgangssprache", "muttersprache",
    "nicht-deutsch", "nicht deutsch",
    "nicht deutschsprachig", "nicht-deutschsprachig",
    "deutsch zuhause", "zuhause nicht deutsch",
    "ausländische schüler", "auslaendische schueler",
    "ausländische staatsbürger schüler",
    "migrationshintergrund schule", "migrationshintergrund schüler",
)
_SCHOOL_TERMS = norm_terme(
    "schule", "schul", "schüler", "schülerinnen", "schulkind",
    "pflichtschul", "volksschul", "mittelschul", "gymnasium",
    "polytechnisch", "klasse", "klassen", "schulkinder",
    "schulkindern",
)
# Wien-Kontext eng: nur "wien" oder "wiener". Nicht "wienerwald" o.ä.
_WIEN_TERMS = norm_terme("wien ", " wien", "wien.", "wien,", "wien:", "wien?",
               "wien!", "wiener", "vienna")


def _claim_mentions_religion_schools_vienna(claim_lc: str) -> bool:
    has_relig = any(_flexion_trifft(claim_lc, t) for t in _RELIGION_TERMS)
    has_school = any(_flexion_trifft(claim_lc, t) for t in _SCHOOL_TERMS)
    has_wien = any(_flexion_trifft(claim_lc, t) for t in _WIEN_TERMS) or claim_lc.startswith("wien")
    if has_relig and has_school and has_wien:
        return True
    # Erweiterung: auch wenn Religion fehlt, aber „ausländische Staatsbürger
    # Schüler" / „Migrationshintergrund Schüler" / „nicht-deutsch Schüler" +
    # Wien-Bezirke explicit genannt werden, ist es derselbe Datensatz.
    has_demographic = any(_flexion_trifft(claim_lc, t) for t in (
        "ausländische staatsbürger", "auslaendische staatsbuerger",
        "ausländische schüler", "ausländer schüler",
        "migrationshintergrund",
        "nicht-deutsch", "nicht deutsch",
        "umgangssprache", "muttersprache",
    ))
    has_wien_bezirk = any(_flexion_trifft(claim_lc, b) for b in (
        "favoriten", "ottakring", "rudolfsheim", "fünfhaus",
        "leopoldstadt", "donaustadt", "floridsdorf", "brigittenau",
        "wien-favoriten", "wien favoriten",
    ))
    if has_demographic and has_school and (has_wien or has_wien_bezirk):
        return True
    return False


# ---------------------------------------------------------------------------
# Topic 2: Bundesförderungen Österreich
# ---------------------------------------------------------------------------
_SUBSIDY_TERMS = norm_terme(
    "förderung", "förderungen", "förderquote",
    "subvention", "subventionen",
    "zuschuss", "zuschüsse",
    "transparenzdatenbank",
    "förderungsbericht",
    "esvg", "esa-2010",
    "subsidies", "subsidy",
)
# Bundesebene-Hint: dass es um Bundesförderungen geht, nicht
# Landesförderungen / Forschungsförderung / EU-Förderung.
_FEDERAL_HINTS = norm_terme(
    "bund", "bundesförderung", "bundesregierung", "bmf",
    "republik österreich", "in österreich", "österreich",
    "austria",
    "bund + länder", "alle ebenen",
)


def _claim_mentions_federal_subsidies(claim_lc: str) -> bool:
    has_subsidy = any(_flexion_trifft(claim_lc, t) for t in _SUBSIDY_TERMS)
    has_federal = any(_flexion_trifft(claim_lc, t) for t in _FEDERAL_HINTS)
    return has_subsidy and has_federal


# ---------------------------------------------------------------------------
# Topic 3: Mindestsicherung / Sozialhilfe-Höchstsätze
# ---------------------------------------------------------------------------
_SOCIAL_ASSIST_TERMS = norm_terme(
    "mindestsicherung", "sozialhilfe", "ms-bezug", "bezug sozialhilfe",
    "sozialhilfeempfänger", "sozialhilfeempfaenger",
    "bedarfsorientierte mindestsicherung", "bms",
    "social assistance austria",
)


def _claim_mentions_social_assistance(claim_lc: str) -> bool:
    has_social = any(_flexion_trifft(claim_lc, t) for t in _SOCIAL_ASSIST_TERMS)
    if not has_social:
        return False
    # "Mindestsicherung" und "BMS" sind AT-spezifische Termini (DE hat
    # Bürgergeld, kein "Mindestsicherung"). Wenn diese explizit genannt
    # werden, zählt das selbst als AT-Kontext.
    if any(_flexion_trifft(claim_lc, at_specific) for at_specific in (
        "mindestsicherung", "bedarfsorientierte mindestsicherung", "bms",
        "sozialhilfe-grundsatzgesetz",
    )):
        return True
    return _has_at_context(claim_lc)


# ---------------------------------------------------------------------------
# Topic 4: Pensionsanpassung
# ---------------------------------------------------------------------------
_PENSION_TERMS = norm_terme(
    "pensionserhöhung", "pensionserhoehung",
    "pensionsanpassung",
    "pensionen erhöht", "pensionen erhoeht",
    "pensionen werden", "anpassungsfaktor",
    "ausgleichszulage", "ausgleichszulagen-richtsatz",
    "mindestpension",
    "luxus-pension", "luxuspension",
    # Pension-Spezialfall-Phrasings: Claim mit Pauschalbetrag + EUR-Schwelle
    "pauschalbetrag pension", "pension pauschal",
    "67,50 euro pension", "67,50 pension",
    "2.500 euro brutto", "2500 euro brutto",
    "über 2500 euro pension", "über 2.500 euro pension",
    # OE24-Format mit Komma-Schreibweise
    "1.308 euro", "1308 euro", "1308,39",
    "pension increase austria", "pension adjustment austria",
)
# Composite-Pattern: "pension*" UND ("erhöh*" ODER "anpass*" ODER Prozentzahl)
# fängt Phrasings wie "Die Pensionen werden 2026 um 2,7 % erhöht" ab.
_PENSION_NOUNS = norm_terme("pension", "pensionen", "rente", "renten")
_PENSION_VERBS = norm_terme("erhöh", "erhoeh", "anpass", "steigen", "gestiegen",
                   "angehoben", "anhebung")


# ---------------------------------------------------------------------------
# Topic 5: 22-Mio-Behandlungen-Claim (strukturell ungeprüfbar)
# ---------------------------------------------------------------------------
_HEALTH_BLOCKED_TERMS = norm_terme(
    "22 millionen behandlungen", "22 mio behandlungen", "22 mio. behandlungen",
    "spitals-touristen", "spitals touristen", "spitalstouristen",
    "krankenhaus-touristen", "krankenhaus touristen",
    "krankenhauskosten ausländer", "krankenhauskosten migranten",
    "behandlungen nicht-österreich", "behandlungen drittstaatsangehörige",
    "drittstaatsangehörige behandlungen",
    "ausländer gesundheitssystem milliarden",
    "krone gesundheitssystem", "krone spitalstouristen",
)


def _claim_mentions_health_blocked(claim_lc: str) -> bool:
    if any(_flexion_trifft(claim_lc, t) for t in _HEALTH_BLOCKED_TERMS):
        return True
    # Composite-Check: ([Behandlungen|Gesundheit|Krankenhaus] +
    #                   [große Kosten/Anzahl] +
    #                   [nicht-AT-Begriff])
    has_health = any(_flexion_trifft(claim_lc, t) for t in (
        "behandlungen", "behandlung", "treatments",
        "gesundheitssystem", "gesundheits-system",
        "krankenhaus", "krankenhäuser", "spital", "spitäler",
        "krankenkasse", "krankenversicherung",
        "arztbesuch", "arztbesuche",
        "in anspruch nehm",  # "in Anspruch nehmen", verschiedene Konjugationen
    ))
    has_quantity = any(_flexion_trifft(claim_lc, t) for t in (
        "million", "mio.", "mio ", "millionen",
        "milliard", "billion",
        "kosten",
        "überproportional", "ueberproportional",
        "viel mehr", "deutlich mehr",
    ))
    has_non_at = any(_flexion_trifft(claim_lc, t) for t in (
        "nicht-österreich", "ausländer", "migrant", "drittstaat",
        "asyl", "non-austrian", "foreigner",
        "drittstaatsangehörig", "drittstaatsangehoerig",
    ))
    return has_health and has_quantity and has_non_at


# ---------------------------------------------------------------------------
# Topic 6: BMI Asyl-Quartalsbilanz
# ---------------------------------------------------------------------------
_ASYL_QUARTAL_TERMS = norm_terme(
    "abschiebung", "abschiebungen",
    "ausreise", "ausreisen", "ausreisepflichtig",
    "asylantrag", "asylanträge", "asyl-antrag", "asyl-anträge",
    "familienzusammenführung", "familienzusammenfuehrung",
    "asyl quartal", "asyl-bilanz", "asylbilanz",
    "asylum applications austria", "deportations austria",
)


def _claim_mentions_asyl_quartal(claim_lc: str) -> bool:
    has_term = any(_flexion_trifft(claim_lc, t) for t in _ASYL_QUARTAL_TERMS)
    if not has_term:
        return False
    return _has_at_context(claim_lc)


# ---------------------------------------------------------------------------
# Topic 7: Staatsbürgerschaft / Wohnbevölkerung
# ---------------------------------------------------------------------------
_CITIZEN_TERMS = norm_terme(
    "staatsbürgerschaft", "staatsbuergerschaft",
    "ohne österreichische staatsbürger", "ohne staatsbürgerschaft",
    "nicht-österreich", "nichtoesterreich",
    "ausländerquote", "auslaenderquote",
    "fremdenanteil", "fremde wohnbevölkerung",
    "anteil ausländer bevölkerung",
    "anteil ausländischer", "anteil auslaendischer",
    "ausländischer bevölkerung", "auslaendischer bevoelkerung",
    "ausländeranteil", "auslaenderanteil",
    "non-austrian citizens", "share of foreigners",
    "wohnbevölkerung",
    "ein drittel der wiener", "drittel ausländer", "drittel auslaender",
)


# Nationalitäten-Stems der Top-10-Herkunftsländer (+ Rang 11 Afghanistan).
# " polen" mit führendem Leerzeichen gegen "Metropolen" (Substring-Falle).
# Geteilt zwischen Gate (Bestandsfragen/Vergleiche) und Top-10-Rendering.
_NATIONALITY_STEMS = norm_terme(
    "deutsche", "rumän", "rumaen", "serb", "syrer", "syrisch",
    "türk", "tuerk", "ungar", "bosn", "kroat", "polnisch", " polen",
    "ukrain", "afghan",
)


_AT_BUNDESLAENDER_GATE = norm_terme(
    "wien", "niederösterreich", "niederoesterreich", "oberösterreich",
    "oberoesterreich", "salzburg", "tirol", "vorarlberg", "kärnten",
    "kaernten", "steiermark", "burgenland",
)


def _claim_mentions_citizenship(claim_lc: str) -> bool:
    # Modul-Grenze: von aussen (Tests, main.py) kommt der Claim nur
    # kleingeschrieben. Die Trigger-Terme dieses Moduls sind seit
    # PR #144 normalisiert — also hier defensiv nachziehen.
    # normalisiere() ist idempotent und lru_cached, kostet also nichts.
    claim_lc = normalisiere(claim_lc)
    has_term = any(_flexion_trifft(claim_lc, t) for t in _CITIZEN_TERMS)
    if has_term and _has_at_context(claim_lc):
        return True
    # Composite: "Anteil/Prozent" + "Ausländer/Migranten" + AT-Kontext
    has_share = any(_flexion_trifft(claim_lc, t) for t in (
        "anteil", "prozent", "%", "quote",
        "drittel", "viertel", "fünftel", "fuenftel", "hälfte", "haelfte",
        "jeder dritte", "jeder vierte", "jeder zweite", "jeder fünfte", "jeder fuenfte",
        "jede dritte", "jede vierte", "jede zweite", "jede fünfte", "jede fuenfte",
        "ein drittel", "ein viertel", "ein fünftel", "ein fuenftel",
    ))
    has_foreign = any(_flexion_trifft(claim_lc, t) for t in (
        "ausländer", "auslaender", "migrant", "ausländisch", "auslaendisch",
        "nicht-österreich", "nichtoesterreich",
    ))
    if has_share and has_foreign and _has_at_context(claim_lc):
        return True
    # Composite: "größte Gruppe/Migrantengruppe" + AT-Kontext
    has_group = any(_flexion_trifft(claim_lc, t) for t in (
        "größte gruppe", "groesste gruppe",
        "größte migrant", "groesste migrant",
        "größte herkunft", "groesste herkunft",
        "top herkunft", "top-herkunft",
        "rangliste herkunft",
        # QA50B #12 (2026-07-11): "zu den zehn größten Ausländergruppen"
        # — Komposita/Plural erreichten keines der Muster. Bewusst nur
        # gruppen-spezifische Tokens (kein generisches "top 10"/"zehn
        # größten" solo — das würde auf Städte-/Firmen-Rankings feuern).
        "ausländergruppe", "auslaendergruppe",
        "migrantengruppe", "herkunftsgruppe",
        "größten gruppen", "groessten gruppen",
    ))
    if has_group and _has_at_context(claim_lc):
        return True
    # Composite: Bestands-Frage nach einer Herkunftsgruppe — "Wie viele
    # Ukrainer leben in Österreich?" (Refresh 2026-07-11: Ukraine neu in
    # Top-10, solche Claims erreichten das Ranking nie). Drei-fach-AND
    # hält die Einzel-Tokens sicher; " polen" mit führendem Leerzeichen
    # gegen "Metropolen" (Substring-Falle).
    nationality_hits = [t for t in _NATIONALITY_STEMS if t in claim_lc]
    has_count = any(_flexion_trifft(claim_lc, t) for t in (
        "wie viele", "wieviele", "wie viel", "anzahl",
        "leben in", "wohnen in", "gibt es in",
        # Wortstellungs-Lücke (QA50B #11 2026-07-11): "In Österreich
        # leben fast 100.000 Ukrainer" stellt das Verb VOR die Gruppe —
        # "leben in" matcht nie. Trailing Space hält "Lebensmittel"
        # draußen (dort folgt "s", kein Leerzeichen).
        "leben ", "lebt ", "wohnen ", "wohnt ", "gibt es", "sind es",
    ))
    if nationality_hits and has_count and _has_at_context(claim_lc):
        return True
    # Composite: Nationalitäten-VERGLEICH — "Es leben mehr Türken als
    # Serben in Österreich" (QA50B #15: zwei Herkunftsgruppen im
    # Vergleich erreichten keines der Muster; Verdict blieb
    # unverifiable trotz Top-10-Daten).
    has_cmp = any(_flexion_trifft(claim_lc, t) for t in (" mehr ", " weniger ", " als "))
    if len(nationality_hits) >= 2 and has_cmp and _has_at_context(claim_lc):
        return True
    # Composite: Bundesländer-EINWOHNER-Vergleich (QA50C #5) — "Wien hat
    # mehr Einwohner als Niederösterreich" erreichte kein Gate; der LLM
    # verglich dann frei und invertierte (2,04 M > 1,73 M → false@0.85).
    _states_in_claim = [b for b in _AT_BUNDESLAENDER_GATE if b in claim_lc]
    _states_in_claim = [b for b in _states_in_claim
                        if not any(b != x and b in x for x in _states_in_claim)]
    if len(set(_states_in_claim)) >= 2 and "einwohner" in claim_lc:
        return True
    return False


# ---------------------------------------------------------------------------
# Topic 8: EU-Asyl-Ranking
# ---------------------------------------------------------------------------
_ASYL_RANKING_TERMS = norm_terme(
    "rang asyl", "stelle asyl", "platz asyl",
    "asyl pro kopf", "asylanträge pro kopf",
    "asyl pro 100",  # 100.000 Einwohner
    "asyl-ranking", "asylranking",
    "eu-vergleich asyl", "eu vergleich asyl",
    "asyl eu durchschnitt", "asyl ueber eu",
    "asylum ranking eu", "asylum per capita",
)


def _claim_mentions_asyl_ranking(claim_lc: str) -> bool:
    has_term = any(_flexion_trifft(claim_lc, t) for t in _ASYL_RANKING_TERMS)
    if has_term:
        return _has_at_context(claim_lc) or "österreich" in claim_lc
    # Composite: "asyl" + ("rang" oder "stelle" oder "platz" oder "pro 100")
    has_asyl = any(_flexion_trifft(claim_lc, t) for t in ("asyl", "asylum"))
    has_rank = any(_flexion_trifft(claim_lc, t) for t in (
        "rang ", " rang", "stelle", "platz", "pro 100", "an 11",
        "an 12", "an 10", "ranking", "vergleich",
    ))
    if has_asyl and has_rank:
        return _has_at_context(claim_lc)
    return False


# ---------------------------------------------------------------------------
# Topic 9: Sparpaket der Bundesregierung 2025/2026
# ---------------------------------------------------------------------------
_SPARPAKET_TERMS = norm_terme(
    "sparpaket", "spar-paket",
    "sparmaßnahmen", "sparmassnahmen",
    "budgetkonsolidierung",
    "verteidigungsbudget", "verteidigungs-budget",
    "bundesheer-budget", "heeresbudget",
    "korridorpension",
    "pendlereuro", "pendler-euro", "pendlerpauschale",
    "klimabonus",
    "familienbeihilfe", "familien-beihilfe",
    "krankenversicherungsbeitrag",
    "e-card-gebühr", "ecard-gebühr", "e-card gebühr",
    "reisepass kosten", "reisepass gebühr",
    "führerschein kosten", "fuehrerschein kosten",
    "budgetdefizit", "budget-defizit", "budget defizit",
    "wirtschaftslage österreich",
    "savings package austria", "austrian budget",
)
# AT-spezifische Acronyme/Termini, die selbst als AT-Kontext gelten
_SPARPAKET_AT_SPECIFIC = norm_terme(
    "korridorpension", "pendlereuro", "klimabonus",
    "klimaticket", "e-card", "ecard",
    "bundesheer", "ams-quote", "ohb-pension",
    # Wenn der Claim "sparpaket" + "familie" enthält, ist das eindeutig
    # die AT-Bundesregierungs-Maßnahme 2025/2026 (DE benutzt eher
    # "Sparkurs" oder "Konsolidierungspaket").
    "sparpaket der", "sparpaket-",
    "österreichischen sparpaket", "bundesregierungs-sparpaket",
)


def _claim_mentions_sparpaket(claim_lc: str) -> bool:
    has_term = any(_flexion_trifft(claim_lc, t) for t in _SPARPAKET_TERMS)
    if not has_term:
        return False
    if any(_flexion_trifft(claim_lc, s) for s in _SPARPAKET_AT_SPECIFIC):
        return True
    # Heuristik: "Sparpaket" + Euro-Betrag (Mio/Mrd) ist mit hoher
    # Wahrscheinlichkeit das AT-Bundesregierungs-Sparpaket 2025/2026 —
    # DE hat keine vergleichbar prominente Maßnahme zum Build-Zeitpunkt.
    if "sparpaket" in claim_lc:
        de_markers = ("deutschland", "germany", "bundestag", "berlin",
                       "merz", "scholz")
        if not any(_flexion_trifft(claim_lc, de) for de in de_markers):
            return True
    return _has_at_context(claim_lc)


# ---------------------------------------------------------------------------
# Topic 10: Energie-Tarife Österreich 2026
# ---------------------------------------------------------------------------
_ENERGY_TARIFF_TERMS = norm_terme(
    "stromsozialtarif", "strom-sozialtarif", "sozialtarif strom",
    "klimaticket",
    "gasnetzgebühr", "gasnetzgebuehr", "gasnetz-gebühr",
    "stromnetzgebühr", "stromnetz-gebühr",
    "co2-preis", "co2 preis", "co₂-preis", "co₂ preis",
    "klimabonus",
    "energiekostenpauschale", "strompreis österreich", "gaspreis österreich",
    "electricity price austria", "energy price austria",
)


def _claim_mentions_energy_tariff(claim_lc: str) -> bool:
    has_term = any(_flexion_trifft(claim_lc, t) for t in _ENERGY_TARIFF_TERMS)
    if not has_term:
        return False
    # AT-spezifische Acronyme: Klimaticket, Stromsozialtarif sind AT-eigen
    if any(_flexion_trifft(claim_lc, s) for s in (
        "klimaticket", "stromsozialtarif", "klimabonus",
        "e-control",
    )):
        return True
    return _has_at_context(claim_lc)


# ---------------------------------------------------------------------------
# Topic 16: EU-Asyl-/Migrationspakt + AT-spezifische Bestimmungen
# ---------------------------------------------------------------------------
_EU_PAKT_TERMS = norm_terme(
    "eu-asyl-pakt", "eu asyl-pakt", "eu-asylpakt",
    "eu-migrationspakt", "eu migrationspakt",
    "asyl-pakt", "migrationspakt",
    "eu-pakt", "eu pakt",
    "solidaritätspflicht", "solidaritaetspflicht",
    "solidaritätsausnahme", "solidaritaetsausnahme",
    "eu-außengrenzverfahren", "außengrenzverfahren",
    "aussengrenzverfahren",
    "verordnung 2024/1351", "verordnung 2024/1348",
    "asyl- und migrationsmanagement",
    "eu asylum pact", "eu migration pact",
)
_EU_AUSTRITT_TERMS = norm_terme(
    "eu-austritt", "eu austritt", "öxit", "oexit",
    "österreich verlassen die eu", "raus aus der eu",
    "eu verlassen", "austritt aus der eu",
    "fpö eu-austritt", "kickl eu-austritt",
    "leave eu", "exit eu",
)


def _claim_mentions_eu_pakt(claim_lc: str) -> bool:
    has_pakt = any(_flexion_trifft(claim_lc, t) for t in _EU_PAKT_TERMS)
    has_austritt = any(_flexion_trifft(claim_lc, t) for t in _EU_AUSTRITT_TERMS)
    if has_pakt or has_austritt:
        if _has_at_context(claim_lc):
            return True
        # FPÖ-/Kickl-Bezug zählt als AT-Kontext
        if any(_flexion_trifft(claim_lc, s) for s in ("fpö", "fpoe", "kickl",
                                        "österreich", "oesterreich",
                                        "austria")):
            return True
        # 'EU-Asyl-Pakt' allein ist eine globale EU-Norm — wir fired
        # ohne AT-Kontext, weil unser Topic die EU-weite Bestimmung
        # erklärt
        if has_pakt:
            return True
    return False


# ---------------------------------------------------------------------------
# Topic 17: BMF-Steuer-Pläne 2026
# ---------------------------------------------------------------------------
_BMF_STEUER_TERMS = norm_terme(
    "mehrwertsteuer", "mwst", "umsatzsteuer", "ust",
    "vat austria", "vat reduction",
    "kalte progression",
    "familienbonus",
    "tabaksteuer",
    "ustg-novelle", "umsatzsteuergesetz-novelle",
    "konjunkturpaket",
)


def _claim_mentions_bmf_steuer(claim_lc: str) -> bool:
    has_term = any(_flexion_trifft(claim_lc, t) for t in _BMF_STEUER_TERMS)
    if not has_term:
        return False
    # AT-Kontext: AT-spezifische Termini ODER Österreich-Erwähnung
    if any(_flexion_trifft(claim_lc, s) for s in (
        "kalte progression",  # AT-spezifisch
        "familienbonus",  # AT-spezifisch
        "ustg-novelle", "umsatzsteuergesetz-novelle",
    )):
        return True
    return _has_at_context(claim_lc)


# ---------------------------------------------------------------------------
# Topic 15: Lebensmittel-Inflation EU-Vergleich
# ---------------------------------------------------------------------------
_FOOD_INFLATION_TERMS = norm_terme(
    "lebensmittel-inflation", "lebensmittelinflation",
    "lebensmittel inflation",
    "lebensmittelpreise",
    "food inflation",
    "teuerung lebensmittel",
    "preissteigerung lebensmittel",
    "nahrungsmittel inflation", "nahrungsmittelpreise",
)


def _claim_mentions_food_inflation(claim_lc: str) -> bool:
    has_term = any(_flexion_trifft(claim_lc, t) for t in _FOOD_INFLATION_TERMS)
    if has_term:
        return _has_at_context(claim_lc) or "deutschland" in claim_lc or "frankreich" in claim_lc
    return False


# ---------------------------------------------------------------------------
# Topic 14: Wärmepumpen Österreich (APA-Faktencheck-Korrektur)
# ---------------------------------------------------------------------------
_WP_TERMS = norm_terme(
    "wärmepumpe", "waermepumpe", "wärmepumpen", "waermepumpen",
    "heat pump", "heat pumps",
    "luft-wasser-wärmepumpe", "luftwärmepumpe",
    "sole-wasser-wärmepumpe", "geothermie heizung",
)


def _claim_mentions_heat_pumps(claim_lc: str) -> bool:
    has_term = any(_flexion_trifft(claim_lc, t) for t in _WP_TERMS)
    if not has_term:
        return False
    # AT-Kontext oder klima-/winter-/heizungsbezug ohne DE-Marker
    if _has_at_context(claim_lc):
        return True
    has_winter = any(_flexion_trifft(claim_lc, s) for s in (
        "winter", "frost", "kälte", "kaelte", "kalter winter",
    ))
    de_markers = ("deutschland", "germany", "berlin", "münchen")
    if has_winter and not any(_flexion_trifft(claim_lc, de) for de in de_markers):
        return True
    return False


# ---------------------------------------------------------------------------
# Topic 11: Eingebürgerten-Gleichbehandlung (FPÖ-Gegenposition)
# ---------------------------------------------------------------------------
_NATURALIZED_TERMS = norm_terme(
    "eingebürgerte", "eingebuergerte",
    "naturalisierte", "naturalisierten",
    "neue staatsbürger", "neue staatsbuerger",
    "frisch eingebürgert", "frisch eingebuergert",
    "naturalized austrians", "newly naturalized",
)


def _claim_mentions_naturalized(claim_lc: str) -> bool:
    has_term = any(_flexion_trifft(claim_lc, t) for t in _NATURALIZED_TERMS)
    if not has_term:
        return False
    # Soziallleistungs-Bezug erforderlich
    has_social = any(_flexion_trifft(claim_lc, s) for s in (
        "sozialleistung", "sozialleist", "sozialhilfe", "mindestsicherung",
        "höhere", "hoehere", "mehr geld", "bevorzugt", "bevorzugung",
        "benefit", "social", "welfare",
    ))
    if not has_social:
        return False
    return _has_at_context(claim_lc) or any(_flexion_trifft(claim_lc, s) for s in (
        "gebürtige österreicher", "geburts-österreicher",
        "gebürtige oesterreicher",
    ))


# ---------------------------------------------------------------------------
# Topic 12: Gesundheits-Falschmeldungen (Krebs/Handy/Strahlung)
# ---------------------------------------------------------------------------
_HEALTH_MIS_TERMS = norm_terme(
    "krebs durch handy", "krebs durch strahlung", "krebs durch 5g",
    "handy strahlung krebs", "handy-strahlung krebs",
    "mobilfunk krebs", "mobilfunkstrahlung krebs",
    "5g krebs", "wlan krebs",
    "strahlung verursacht krebs",
    "cell phone cancer", "5g cancer",
)


def _claim_mentions_health_misinformation(claim_lc: str) -> bool:
    has_term = any(_flexion_trifft(claim_lc, t) for t in _HEALTH_MIS_TERMS)
    if has_term:
        return True
    # Composite: "krebs" + ("handy" oder "strahlung" oder "mobilfunk")
    has_cancer = any(_flexion_trifft(claim_lc, t) for t in ("krebs", "cancer"))
    has_radio = any(_flexion_trifft(claim_lc, t) for t in (
        "handy", "mobilfunk", "5g ", "strahlung", "wlan", "smartphone-",
    ))
    if has_cancer and has_radio:
        # Solche Claims sind weltweit ähnlich; AT-Kontext nicht zwingend
        return True
    return False


# ---------------------------------------------------------------------------
# Topic: Vegane Ernährung — DGE/WHO-Counter zu Mangel-Mythos
# ---------------------------------------------------------------------------
_VEGAN_TERMS = norm_terme(
    "vegan", "vegane ernährung", "veganer", "veganismus",
    "vegan eisen", "vegan b12", "vegan vitamin b",
    "pflanzliche ernährung mangel",
    "vegan mangel", "vegan ungesund",
)


def _claim_mentions_vegan(claim_lc: str) -> bool:
    has_term = any(_flexion_trifft(claim_lc, t) for t in _VEGAN_TERMS)
    if not has_term:
        return False
    has_mangel = any(_flexion_trifft(claim_lc, t) for t in (
        "mangel", "fehlen", "unterversorgung", "ungesund",
        "krank", "anämie", "anaemie", "mangelerscheinung",
        "eisen", "b12", "vitamin",
    ))
    return has_mangel


# ---------------------------------------------------------------------------
# Topic 13: AMS-Mangelberufsliste
# ---------------------------------------------------------------------------
_LABOR_SHORTAGE_TERMS = norm_terme(
    "mangelberufe", "mangelberuf",
    "mangelberufsliste",
    "fachkräftemangel", "fachkraeftemangel",
    "fachkräfte mangel", "fachkraefte mangel",
    "ams mangel",
    "berufsmangel österreich",
    "shortage occupations", "labor shortage austria",
)


def _claim_mentions_labor_shortage(claim_lc: str) -> bool:
    has_term = any(_flexion_trifft(claim_lc, t) for t in _LABOR_SHORTAGE_TERMS)
    if not has_term:
        return False
    # AT-spezifische Termini
    if any(_flexion_trifft(claim_lc, s) for s in (
        "ams ", "mangelberufsliste", "auslbg", "ausländerbeschäftigungs",
    )):
        return True
    return _has_at_context(claim_lc)


def _claim_mentions_pension_adjustment(claim_lc: str) -> bool:
    import re as _re
    has_pension = any(_flexion_trifft(claim_lc, t) for t in _PENSION_TERMS)
    has_noun = any(_flexion_trifft(claim_lc, n) for n in _PENSION_NOUNS)
    has_verb = any(_flexion_trifft(claim_lc, v) for v in _PENSION_VERBS)
    has_year = bool(_re.search(r"\b202[5-9]\b", claim_lc))
    has_pct = bool(_re.search(r"\d+(?:[,.]\d+)?\s*(?:%|prozent)", claim_lc))

    # 1. Pension-Vokabular vorhanden?
    if not has_pension and not (has_noun and has_verb):
        return False

    # 2. AT-spezifische Acronyme/Termini → automatisch AT
    if any(_flexion_trifft(claim_lc, at_specific) for at_specific in (
        "pensionsanpassung", "anpassungsfaktor",
        "ausgleichszulage", "ausgleichszulagen-richtsatz",
        "luxus-pension", "luxuspension",
    )):
        return True

    # 3. High-specificity policy claim (Pensionen/Renten + Verb + Jahr 2025+ + %)
    #    → assume AT (Krone-Kontext / typischer Lehrer-Use-Case)
    if has_noun and has_verb and has_year and has_pct:
        # DE-Marker als Hard-Exclude (z.B. "renten in deutschland")
        de_markers = ("deutschland", "germany", "deutsch", "berlin", "bundestag",
                       "deutsche rentenversicherung", "drv")
        if any(_flexion_trifft(claim_lc, de) for de in de_markers):
            return False
        return True

    # 4. Default: explizit AT-Kontext erforderlich
    return _has_at_context(claim_lc)
    # AT-spezifische Begriffe gelten selbst als AT-Kontext (DE hat
    # "Rentenanpassung" + "Eckrentner", AT hat "Pensionsanpassung" +
    # "Anpassungsfaktor" + "Ausgleichszulage").
    if any(_flexion_trifft(claim_lc, at_specific) for at_specific in (
        "pensionsanpassung", "anpassungsfaktor",
        "ausgleichszulage", "ausgleichszulagen-richtsatz",
        "luxus-pension", "luxuspension",
    )):
        return True
    return _has_at_context(claim_lc)


def _claim_mentions_orf_finanzierung(claim_lc: str) -> bool:
    """ORF-Finanzierungs-Claims (GIS vs. ORF-Beitrag, 50-Claim-Test #29).

    Feuert bei: orf+gis | orf+finanzier+(gebühr|beitrag|abgabe) |
    orf+(beitrag|haushaltsabgabe)+(höhe|euro|monat) | gis+(abgeschafft|…).
    NICHT bei VfGH-Erkenntnungs-Claims — die gehören zum at_courts-Eintrag
    (dort mit vfgh/erkenntnis-Kontext); hier nur Finanzierungs-/Höhe-Claims."""
    # Modul-Grenze: von aussen (Tests, main.py) kommt der Claim nur
    # kleingeschrieben. Die Trigger-Terme dieses Moduls sind seit
    # PR #144 normalisiert — also hier defensiv nachziehen.
    # normalisiere() ist idempotent und lru_cached, kostet also nichts.
    claim_lc = normalisiere(claim_lc)
    has_orf = "orf" in claim_lc
    if has_orf and "gis" in claim_lc:
        return True
    if has_orf and "finanzier" in claim_lc and any(
            t in claim_lc for t in ("gebühr", "gebuehr", "beitrag",
                                    "abgabe", "haushaltsabgabe")):
        return True
    if has_orf and any(_flexion_trifft(claim_lc, t) for t in ("beitrag", "haushaltsabgabe")) \
            and any(_flexion_trifft(claim_lc, t) for t in ("höhe", "hoehe", "euro", "monat",
                                            "15,30", "15.30")):
        return True
    if "gis" in claim_lc and any(
            t in claim_lc for t in ("abgeschafft", "ersetzt", "veraltet",
                                    "gibt es nicht mehr", "gibt es noch")):
        return True
    return False


def _claim_mentions_volkskanzler(claim_lc: str) -> bool:
    """'Volkskanzler'-Sprachgebrauch-Claim mit Bezug auf Kickl/FPÖ.

    Eng gefasst: 'volkskanzler' MUSS vorkommen UND ein Kickl-/FPÖ-Bezug —
    so triggert ein rein historischer NS-'Volkskanzler'-Claim (anderes Thema)
    NICHT auf diesen deskriptiven AT-Zeitgeschichte-Fakt."""
    # Modul-Grenze: von aussen (Tests, main.py) kommt der Claim nur
    # kleingeschrieben. Die Trigger-Terme dieses Moduls sind seit
    # PR #144 normalisiert — also hier defensiv nachziehen.
    # normalisiere() ist idempotent und lru_cached, kostet also nichts.
    claim_lc = normalisiere(claim_lc)
    if "volkskanzler" not in claim_lc:
        return False
    return any(_flexion_trifft(claim_lc, t) for t in (
        "kickl", "fpö", "fpoe", "freiheitlich",
    ))


# ---------------------------------------------------------------------------
# Public trigger
# ---------------------------------------------------------------------------
def _claim_matches_any_topic(claim: str) -> list[str]:
    """Returns list of topic-ids the claim matches.  Empty list = no match."""
    if not claim:
        return []
    cl = normalisiere(claim)
    matched: list[str] = []
    if _claim_mentions_religion_schools_vienna(cl):
        matched.append("religion_schools_vienna")
    if _claim_mentions_federal_subsidies(cl):
        matched.append("federal_subsidies_austria")
    if _claim_mentions_social_assistance(cl):
        matched.append("social_assistance_austria")
    if _claim_mentions_pension_adjustment(cl):
        matched.append("pension_adjustment_austria")
    if _claim_mentions_health_blocked(cl):
        matched.append("health_treatments_by_nationality")
    if _claim_mentions_asyl_quartal(cl):
        matched.append("asyl_quartal_at")
    if _claim_mentions_citizenship(cl):
        matched.append("citizenship_population_at")
    if _claim_mentions_asyl_ranking(cl):
        matched.append("asyl_eu_ranking_at")
    if _claim_mentions_sparpaket(cl):
        matched.append("budget_savings_package_at")
    if _claim_mentions_energy_tariff(cl):
        matched.append("energy_tariffs_at")
    if _claim_mentions_naturalized(cl):
        matched.append("naturalized_equal_treatment_at")
    if _claim_mentions_health_misinformation(cl):
        matched.append("health_misinformation_at")
    if _claim_mentions_labor_shortage(cl):
        matched.append("labor_shortage_jobs_at")
    if _claim_mentions_heat_pumps(cl):
        matched.append("heat_pumps_austria")
    if _claim_mentions_food_inflation(cl):
        matched.append("food_inflation_eu_compare")
    if _claim_mentions_eu_pakt(cl):
        matched.append("eu_pakt_at")
    if _claim_mentions_bmf_steuer(cl):
        matched.append("bmf_tax_plans_at")
    if _claim_mentions_vegan(cl):
        matched.append("vegan_ernaehrung_counter")
    if _claim_mentions_volkskanzler(cl):
        matched.append("volkskanzler_kickl_at")
    if _claim_mentions_orf_finanzierung(cl):
        matched.append("orf_finanzierung_at")
    return matched


def claim_mentions_factbook_cached(claim: str) -> bool:
    """Synchronous gate for the request hot path."""
    return bool(_claim_matches_any_topic(claim))


# ---------------------------------------------------------------------------
# Static load (mtime-aware, hot-reloads on edit)
# ---------------------------------------------------------------------------
from services._static_cache import load_json_mtime_aware as _hot_load
from services._flexion import trifft as _flexion_trifft




def _load_static_json() -> dict | None:
    """Load the curated factbook JSON from disk, hot-reloading on edits."""
    data = _hot_load(STATIC_JSON_PATH)
    if data is None:
        return None
    if "facts" not in data:
        logger.warning("at_factbook.json missing 'facts' key")
        return None
    return data


async def fetch_at_factbook(client=None):
    """Prefetch entry-point — keeps the data_updater interface symmetric
    with the other static-first AT services.  Returns the loaded entries
    so the prefetch logger can report a count."""
    data = _load_static_json()
    if not data:
        return []
    return data.get("facts") or []


# ---------------------------------------------------------------------------
# Result builders — one per topic
# ---------------------------------------------------------------------------
def _build_religion_results(fact: dict, claim_lc: str = "") -> list[dict]:
    """Build result entries for Wiener Pflichtschul-Religionsstatistik."""
    data = fact.get("data") or {}
    year = fact.get("year", "")
    src = fact.get("source_url") or ""
    label = fact.get("source_label") or "Bildungsdirektion Wien"

    # Helper: format float as German percent ("41,2") — Python's default
    # uses '.' as decimal separator, but AT/DE convention is ','.
    def _de_pct(v) -> str:
        if v is None:
            return "?"
        return f"{v}".replace(".", ",")

    def _de_int(v) -> str:
        if v is None:
            return "?"
        return f"{int(v):,}".replace(",", ".")

    # Hauptzeile: Pflichtschul-Aggregat
    headline = (
        f"Wiener Pflichtschulen {year} — Religionsbekenntnisse "
        f"({_de_int(data.get('schueler_gesamt'))} Schüler:innen): "
        f"islamisch {_de_pct(data.get('islamisch_pct'))} %, "
        f"christlich {_de_pct(data.get('christlich_pct_gesamt'))} % "
        f"(davon röm.-kath. {_de_pct(data.get('roemisch_katholisch_pct'))} %, "
        f"orthodox {_de_pct(data.get('orthodox_pct'))} %, "
        f"evangelisch {_de_pct(data.get('evangelisch_pct'))} %), "
        f"ohne Bekenntnis {_de_pct(data.get('ohne_bekenntnis_pct'))} %."
    )

    description_parts = [
        f"Geltungsbereich: {fact.get('scope', 'Wiener Pflichtschulen')}.",
        "WICHTIG: Diese Zahl gilt für PFLICHTSCHULEN in WIEN — nicht für "
        "alle Wiener Schulen, nicht für alle österreichischen Schulen.",
    ]
    for note in fact.get("context_notes") or []:
        description_parts.append(note)

    main_entry = {
        "indicator_name": f"Religionsbekenntnisse Wiener Pflichtschulen {year}",
        "indicator": "factbook_religion_vienna",
        "country": "AUT",
        "country_name": "Österreich",
        "year": year,
        "value": data.get("islamisch_pct"),
        "display_value": headline,
        "description": " ".join(description_parts),
        "url": src,
        "source": label,
    }

    results = [main_entry]

    # Sub-Breakdowns als Zusatz-Einträge (Volksschulen, Mittelschulen)
    for sub in fact.get("subgroup_breakdowns") or []:
        sub_label = sub.get("label", "")
        sub_parts = []
        if sub.get("islamisch_pct") is not None:
            sub_parts.append(f"islamisch {_de_pct(sub['islamisch_pct'])} %")
        if sub.get("christlich_pct") is not None:
            sub_parts.append(f"christlich {_de_pct(sub['christlich_pct'])} %")
        if sub.get("ohne_bekenntnis_pct") is not None:
            sub_parts.append(f"ohne Bekenntnis {_de_pct(sub['ohne_bekenntnis_pct'])} %")
        sub_display = (
            f"{sub_label}: " + ", ".join(sub_parts)
            if sub_parts else sub_label
        )
        if sub.get("note"):
            sub_display += f" — {sub['note']}"
        results.append({
            "indicator_name": sub_label,
            "indicator": "factbook_religion_vienna_subgroup",
            "country": "AUT",
            "country_name": "Österreich",
            "year": year,
            "display_value": sub_display,
            "description": (
                "Untergruppen-Aufschlüsselung der Wiener Pflichtschul-"
                "Religionsstatistik. Zeigt, dass der muslimische Anteil "
                "innerhalb des Pflichtschul-Sektors variiert."
            ),
            "url": src,
            "source": label,
        })

    # Sprach-Statistik (51,6 % nicht-deutschsprachig) wenn Claim Sprache erwähnt
    if any(_flexion_trifft(claim_lc, s) for s in (
        "umgangssprache", "muttersprache", "nicht-deutsch", "nicht deutsch",
        "deutsch zuhause", "zuhause nicht deutsch", "51,6", "51.6",
    )):
        sprach_pct = data.get("umgangssprache_nicht_deutsch_pct_wien_gesamt")
        if sprach_pct:
            results.insert(0, {
                "indicator_name": f"Wiener Schüler:innen — Umgangssprache nicht Deutsch ({year})",
                "indicator": "factbook_wien_schule_sprache",
                "country": "AUT", "country_name": "Österreich",
                "year": year,
                "display_value": (
                    f"In Wien sprechen rund {sprach_pct} % der Schüler:innen "
                    f"zuhause NICHT Deutsch (ÖIF-Factsheet 2024/25). "
                    f"Eine Behauptung von '51,6 %' ist faktisch korrekt."
                ),
                "description": (
                    "Bezieht sich auf alle Wiener Schultypen incl. AHS/BHS. "
                    "Die Zahl unterscheidet zwischen 'Bildungssprache Deutsch' "
                    "und 'Umgangssprache zuhause' — letztere ist deutlich "
                    "höher, weil viele Kinder aus Migrantenhaushalten in der "
                    "Schule fließend Deutsch sprechen, aber zuhause die "
                    "Familiensprache verwenden. NICHT zu verwechseln mit "
                    "'Deutschkenntnisse unzureichend'."
                ),
                "url": src, "source": label,
            })

    # Staatsbürgerschafts-Statistik nach Bezirken
    if any(_flexion_trifft(claim_lc, s) for s in (
        "ausländische schüler", "auslaendische schueler",
        "ausländische staatsbürger schüler",
        "favoriten", "ottakring", "rudolfsheim",
        "wien-favoriten", "wien favoriten",
        "45 prozent schüler", "45 % schüler",
        "47 prozent schüler", "47 % schüler",
    )):
        bezirke_top = data.get("auslaendische_staatsbuerger_top_bezirke") or []
        if bezirke_top:
            top_str = ", ".join(
                f"{b['bezirk']} {b['anteil_pct']} %" for b in bezirke_top
            )
            results.insert(0, {
                "indicator_name": f"Wiener Pflichtschulen — Ausländische Staatsbürger ({year}, Top-Bezirke)",
                "indicator": "factbook_wien_schule_staatsbuerger",
                "country": "AUT", "country_name": "Österreich",
                "year": year,
                "display_value": (
                    f"Wien-Pflichtschulen — Top-Bezirke nach Anteil ausländischer "
                    f"Staatsbürger ({year}): {top_str}. "
                    f"Wien gesamt: ~{data.get('auslaendische_staatsbuerger_pct_wien_pflichtschulen')} %."
                ),
                "description": (
                    "Quelle: ÖIF-Factsheet 2024/25 + Bildungsdirektion Wien. "
                    "Eine Behauptung 'Wien-Favoriten: 45 %' liegt im "
                    "dokumentierten ÖIF-Wert (45 %)."
                ),
                "url": src, "source": label,
            })

    return results


def _build_subsidies_results(fact: dict, claim_lc: str) -> list[dict]:
    """Build result entries for Bundesförderungen-Zeitreihe."""
    yearly = fact.get("yearly_data") or []
    src = fact.get("source_url") or ""
    label = fact.get("source_label") or "BMF Förderungsbericht"
    comparisons = fact.get("comparisons") or {}

    def _de_num(v) -> str:
        if v is None:
            return "?"
        return f"{v}".replace(".", ",")

    # Hauptzeile: Aktuellster Stand + Vergleich zu Vor-Krisen-Niveau
    latest = yearly[-1] if yearly else {}
    earliest = yearly[0] if yearly else {}
    delta_2019_2024 = comparisons.get("direkt_2019_vs_2024") or {}

    headline_parts = []
    if latest.get("year") and latest.get("direkte_foerderungen_mrd_eur") is not None:
        headline_parts.append(
            f"Direkte Bundesförderungen {latest['year']}: "
            f"{_de_num(latest['direkte_foerderungen_mrd_eur'])} Mrd EUR"
        )
    if latest.get("indirekte_foerderungen_mrd_eur") is not None:
        headline_parts.append(
            f"+ {_de_num(latest['indirekte_foerderungen_mrd_eur'])} Mrd EUR indirekt "
            f"(Steuerermäßigungen)"
        )
    if latest.get("esvg_quote_pct_bip") is not None:
        headline_parts.append(
            f"ESVG-Quote {_de_num(latest['esvg_quote_pct_bip'])} % BIP"
        )
    headline = "; ".join(headline_parts) + "."

    description_parts = [
        f"Zeitreihe direkter Bundesförderungen "
        f"{earliest.get('year', '')}–{latest.get('year', '')}: " +
        " · ".join(
            f"{e['year']}: {_de_num(e.get('direkte_foerderungen_mrd_eur'))} Mrd EUR"
            f"{' (' + e['note'] + ')' if e.get('note') else ''}"
            for e in yearly
        ),
        f"Veränderung 2019→2024: nominal "
        f"+{_de_num(delta_2019_2024.get('delta_pct'))} % "
        f"({_de_num(earliest.get('direkte_foerderungen_mrd_eur'))} → "
        f"{_de_num(latest.get('direkte_foerderungen_mrd_eur'))} Mrd EUR).",
    ]
    for note in fact.get("context_notes") or []:
        description_parts.append(note)

    main_entry = {
        "indicator_name": "Direkte Bundesförderungen Österreich (BMF) — Zeitreihe 2019–2024",
        "indicator": "factbook_subsidies_at",
        "country": "AUT",
        "country_name": "Österreich",
        "year": str(latest.get("year", "")),
        "value": latest.get("direkte_foerderungen_mrd_eur"),
        "display_value": headline,
        "description": " ".join(description_parts),
        "url": src,
        "source": label,
    }

    results = [main_entry]

    # Wenn der Claim "+76 %" o.ä. enthält → den Plus-X-Check als
    # eigenen, autoritativ-bewerteten Eintrag prepend-en.
    plus_check = comparisons.get("claim_plus_76_pct_check") or {}
    has_pct_claim = any(
        s in claim_lc for s in (
            "+76", "76 prozent", "76 %", "76%", "76prozent",
            "plus 76",
        )
    )
    if plus_check and has_pct_claim:
        results.insert(0, {
            "indicator_name": "Plausibilitäts-Check: Förderungen +76 %",
            "indicator": "factbook_subsidies_check",
            "country": "AUT",
            "country_name": "Österreich",
            "year": "2019–2024",
            "display_value": (
                f"Behauptung „{plus_check.get('phrasing', '+76 %')}" +
                "“: " + plus_check.get("verdict", "")
            ),
            "description": (
                "Direkter Vergleich der Behauptung gegen die BMF-/Statistik-"
                "Austria-Daten. Nominal liegt 2019→2024 bei +117 %, real "
                "(VPI-bereinigt) bei rund +78 %. Eine genaue +76 %-Aussage "
                "lässt sich nur durch selektive Wahl von Basis- und Endjahr "
                "konstruieren."
            ),
            "url": src,
            "source": label,
        })

    return results


# ---------------------------------------------------------------------------
# Topic 3: Mindestsicherung / Sozialhilfe
# ---------------------------------------------------------------------------
def _build_social_results(fact: dict, claim_lc: str) -> list[dict]:
    """Result entries for Mindestsicherungs-Höchstsätze."""
    data = fact.get("data") or {}
    year = fact.get("year", 2026)
    src = fact.get("source_url") or ""
    label = fact.get("source_label") or "Sozialministerium"
    comparisons = fact.get("comparisons") or {}

    def _de(v) -> str:
        if v is None:
            return "?"
        return f"{v}".replace(".", ",")

    headline = (
        f"Sozialhilfe-Höchstsätze {year}: Alleinstehende max. "
        f"{_de(data.get('alleinstehende_max_eur_pro_monat'))} EUR/Monat, "
        f"Paar max. {_de(data.get('paar_max_eur_pro_monat'))} EUR, "
        f"Kinder-Zuschlag 1./2. Kind je {_de(data.get('kinder_zuschlag_eur_pro_monat_pro_kind_erstes'))} EUR, "
        f"ab 3. Kind je {_de(data.get('kinder_zuschlag_eur_pro_monat_pro_kind_ab_drittem'))} EUR."
    )

    description_parts = [
        f"Sozialhilfe-Grundsatzgesetz (BGBl I 41/2019) — Stand {year}. ",
        f"Anpassung gegenüber Vorjahr ({year-1}: "
        f"{_de(data.get('vorjahr_alleinstehende_2025_eur'))} EUR): "
        f"+{_de(data.get('anpassung_pct'))} %.",
    ]
    for note in fact.get("context_notes") or []:
        description_parts.append(note)

    main = {
        "indicator_name": f"Mindestsicherung/Sozialhilfe-Höchstsätze {year}",
        "indicator": "factbook_social_assistance_at",
        "country": "AUT",
        "country_name": "Österreich",
        "year": str(year),
        "value": data.get("alleinstehende_max_eur_pro_monat"),
        "display_value": headline,
        "description": " ".join(description_parts),
        "url": src,
        "source": label,
    }

    results: list[dict] = [main]

    # Wenn der Claim 9000 EUR / 11 Kinder erwähnt → spezifischer Check
    is_9000_check = (
        any(_flexion_trifft(claim_lc, s) for s in ("9000", "9.000", "9 000")) or
        any(_flexion_trifft(claim_lc, s) for s in ("11 kinder", "elf kinder", "syrische familie"))
    )
    plus_check = comparisons.get("claim_9000_eur_familie_11_kinder_check") or {}
    if plus_check and is_9000_check:
        results.insert(0, {
            "indicator_name": "Plausibilitäts-Check: 9.000 EUR Sozialhilfe (11 Kinder, Wien)",
            "indicator": "factbook_social_check",
            "country": "AUT",
            "country_name": "Österreich",
            "year": str(year),
            "display_value": (
                "Behauptung 'Familie mit 11 Kindern erhält 9.000 EUR Sozialhilfe in Wien': " +
                plus_check.get("verdict", "")
            ),
            "description": (
                "Rechenweg: " + plus_check.get("rechenweg", "") + " " +
                "Wien-Spezifika: " + plus_check.get("wien_aufstockung", "") + " " +
                "Diese Konstellation existiert real (Krone-Bericht 24.05.2025), "
                "ist aber ein extrem seltener Einzelfall — KEIN repräsentativer "
                "Wert für 'Sozialhilfeempfänger' im Allgemeinen."
            ),
            "url": src,
            "source": label,
        })

    return results


# ---------------------------------------------------------------------------
# Topic 4: Pensionsanpassung
# ---------------------------------------------------------------------------
def _build_pension_results(fact: dict, claim_lc: str) -> list[dict]:
    """Result entries for jährliche Pensionsanpassung."""
    data = fact.get("data") or {}
    year = fact.get("year", 2026)
    src = fact.get("source_url") or ""
    label = fact.get("source_label") or "PV.at + BMSGPK"
    comparisons = fact.get("comparisons") or {}

    def _de(v) -> str:
        if v is None:
            return "?"
        return f"{v}".replace(".", ",")

    headline = (
        f"Pensionsanpassung {year}: +{_de(data.get('anpassung_pct_normal'))} % "
        f"(Anpassungsfaktor {data.get('anpassungsfaktor')}). "
        f"Ausgleichszulagen-Richtsatz Alleinstehend: "
        f"{_de(data.get('ausgleichszulagen_richtsatz_alleinstehend_eur'))} EUR/Monat. "
        f"Pensionen ab {_de(data.get('luxus_pension_grenze_eur_pro_monat'))} EUR: "
        f"Pauschalbetrag {_de(data.get('luxus_pension_pauschal_eur'))} EUR statt voller Anpassung."
    )

    trend = comparisons.get("trend_anpassung_letzte_jahre") or []
    trend_str = " · ".join(
        f"{e['year']}: +{_de(e['pct'])} %" for e in trend
    )

    description_parts = [
        f"Gesetzliche Pensionsanpassung nach § 108h ASVG. ",
        f"Berechnungsbasis: {data.get('berechnungsbasis')}. ",
        f"Trend letzte 5 Jahre: {trend_str}. ",
        f"Reale Kaufkraft {year}: {comparisons.get('reale_kaufkraft_2026', '')}",
    ]
    for note in fact.get("context_notes") or []:
        description_parts.append(note)

    main = {
        "indicator_name": f"Pensionsanpassung Österreich {year}",
        "indicator": "factbook_pension_at",
        "country": "AUT",
        "country_name": "Österreich",
        "year": str(year),
        "value": data.get("anpassung_pct_normal"),
        "display_value": headline,
        "description": " ".join(description_parts),
        "url": src,
        "source": label,
    }
    results: list[dict] = [main]

    # Mindestpension-Spezial-Eintrag wenn Claim einen Mindestpension-Wert nennt
    if any(_flexion_trifft(claim_lc, s) for s in (
        "mindestpension", "ausgleichszulage", "ausgleichszulagen-richtsatz",
        "1.308 euro", "1308 euro", "1.308,39", "1308,39",
        "1.218 euro", "1218 euro",  # älterer Wert
    )):
        a_richtsatz = data.get("ausgleichszulagen_richtsatz_alleinstehend_eur")
        a_paare = data.get("ausgleichszulagen_richtsatz_paare_eur")
        results.insert(0, {
            "indicator_name": "Ausgleichszulage / Mindestpension Österreich 2026",
            "indicator": "factbook_pension_mindestpension",
            "country": "AUT", "country_name": "Österreich",
            "year": str(year),
            "display_value": (
                f"Ausgleichszulagen-Richtsatz (Mindestpension) Österreich 2026: "
                f"Alleinstehend {_de(a_richtsatz)} EUR/Monat, "
                f"Paare {_de(a_paare)} EUR/Monat. "
                f"Eine Behauptung von '1.308 Euro' für Alleinstehende ist "
                f"WAHR — der exakte Wert {_de(a_richtsatz)} EUR rundet auf "
                f"1.308 EUR (Cent-Stelle ist akzeptable Rundung im Boulevard-"
                f"Journalismus). Ältere Quellen mit 1.218 EUR beziehen sich "
                f"auf den 2025-Wert vor Anpassung."
            ),
            "description": (
                "Die Ausgleichszulage ist die de-facto Mindestpension in "
                "Österreich. Sie wird jährlich angepasst und wird nach § 293 "
                "ASVG gewährt, wenn die eigene Pension unter dem Richtsatz "
                "liegt. 2026er-Werte gemäß Pensionsanpassungsgesetz."
            ),
            "url": src, "source": label,
        })

    return results


# ---------------------------------------------------------------------------
# Topic 5: 22-Mio-Behandlungen (strukturell ungeprüfbar)
# ---------------------------------------------------------------------------
def _build_health_blocked_results(fact: dict, claim_lc: str) -> list[dict]:
    """Result entry für strukturell ungeprüfbare Krone-Behauptung.

    WICHTIG: Hier liefern wir KEINE Bestätigung der 22-Mio-Zahl, sondern
    die explizite, autoritative Erklärung WARUM sie nicht direkt
    überprüfbar ist + den dokumentierten Faktencheck-Hinweis.
    """
    data = fact.get("data") or {}
    src = fact.get("source_url") or ""
    label = fact.get("source_label") or "Sozialversicherung Österreich"

    headline = (
        "STRUKTURELL UNGEPRÜFBAR: 'Behandlungen Drittstaatsangehöriger im AT-"
        "Gesundheitssystem' werden nach §§ 31 ff ASVG nicht öffentlich nach "
        "Staatsangehörigkeit ausgewiesen."
    )

    description_parts = [
        data.get("krone_zahl_22_mio_behandlungen", ""),
        data.get("kontrast_at_check_2026", ""),
        data.get("profil_check_2026", ""),
    ]
    for note in fact.get("context_notes") or []:
        description_parts.append(note)

    return [{
        "indicator_name": "AT-Gesundheitssystem — Behandlungen nach Staatsbürgerschaft (BLOCKIERT)",
        "indicator": "factbook_health_blocked",
        "country": "AUT",
        "country_name": "Österreich",
        "year": fact.get("year", ""),
        "display_value": headline,
        "description": " ".join(p for p in description_parts if p),
        "url": src,
        "source": label,
    }]


# ---------------------------------------------------------------------------
# Topic 6: BMI Asyl-Quartalsbilanz Q1 2026
# ---------------------------------------------------------------------------
def _build_asyl_quartal_results(fact: dict, claim_lc: str) -> list[dict]:
    data = fact.get("data") or {}
    src = fact.get("source_url") or ""
    label = fact.get("source_label") or "BMI Österreich"

    def _de(v):
        return f"{int(v):,}".replace(",", ".") if v is not None else "?"

    gesamt = data.get("asylantraege_gesamt_q1_2026")
    originaer = data.get("asylantraege_originaer_q1_2026")
    folge = data.get("asylantraege_folge_q1_2026")
    ausreisen = data.get("ausreisen_gesamt_q1_2026")
    rueckgang = data.get("asylantraege_rueckgang_pct_yoy")

    headline = (
        f"Q1 2026 (BMI): {_de(gesamt)} Asylanträge GESAMT "
        f"(davon {_de(originaer)} originär/Erstantrag und "
        f"{_de(folge)} Folgeanträge); "
        f"Rückgang {rueckgang} % vs. Q1 2025. "
        f"Ausreisen: {_de(ausreisen)} "
        f"(davon {_de(data.get('ausreisen_zwangsweise_q1_2026'))} zwangsweise = "
        f"{data.get('ausreisen_zwangsweise_anteil_pct')} %). "
        f"Mehr Ausreisen als Asylanträge gesamt — DIREKTER Beleg."
    )

    description_parts = [
        data.get("trend_text", ""),
        f"WICHTIG: Medien zitieren oft entweder die GESAMT-Zahl ({_de(gesamt)}, "
        f"incl. Folgeanträge) oder die ORIGINÄRE Zahl ({_de(originaer)}, nur "
        f"neu einreisende Personen) — beide sind korrekt, aber unterschiedlich definiert. "
        f"Eine Behauptung von '2.600 Anträge' meint die Gesamt-Zahl (✓), "
        f"eine Behauptung von '1.074 Erstanträge' meint die originäre Zahl (✓).",
    ]
    for note in fact.get("context_notes") or []:
        description_parts.append(note)

    results: list[dict] = [{
        "indicator_name": "BMI Asyl-Bilanz Q1 2026 (Gesamt + Originär)",
        "indicator": "factbook_asyl_quartal",
        "country": "AUT",
        "country_name": "Österreich",
        "year": "Q1-2026",
        "value": gesamt,
        "display_value": headline,
        "description": " ".join(p for p in description_parts if p),
        "url": src,
        "source": label,
    }]

    # Familienzusammenführung-Spezial-Eintrag wenn Claim das Thema nennt
    if any(_flexion_trifft(claim_lc, s) for s in (
        "familienzusammenführung", "familienzusammenfuehrung",
        "familiennachzug", "syrische kinder", "syrer kinder",
        "350 kinder", "350 syrer",
    )):
        fz_q1 = data.get("familienzusammenfuehrung_q1_2026")
        fz_q1_2025 = data.get("familienzusammenfuehrung_q1_2025")
        rueckgang = data.get("familienzusammenfuehrung_rueckgang_pct")
        # 350/Monat = 1.050/Quartal — das ist 42-mal mehr als die echten 25!
        results.insert(0, {
            "indicator_name": "Familienzusammenführung Österreich Q1 2026 — DIREKTER COUNTER",
            "indicator": "factbook_asyl_familienzu",
            "country": "AUT", "country_name": "Österreich",
            "year": "Q1-2026",
            "display_value": (
                f"Familienzusammenführungen Österreich Q1 2026: {fz_q1} Personen TOTAL "
                f"(rund {round(fz_q1/3, 1)} pro Monat) — Rückgang um {rueckgang} % "
                f"gegenüber Q1 2025 ({fz_q1_2025} Personen). "
                f"Eine Behauptung von '350 Kindern pro Monat' wäre 1.050 pro Quartal — "
                f"42-MAL HÖHER als die offizielle BMI-Zahl. STRUKTURELL FALSCH."
            ),
            "description": (
                "Die 350-Personen-pro-Monat-Zahl stammt aus Berichten von 2024/25 "
                "(als die Familienzusammenführung noch deutlich höher lag). "
                "Mit der Reform des Regierungsprogramms 2025 wurde die "
                "Familienzusammenführung de-facto eingefroren — Q1 2026 zeigt "
                "den Effekt: 25 Personen total, also rund 8 pro Monat. "
                "Eine Behauptung von 350/Monat ist zum aktuellen Stand widerlegt."
            ),
            "url": src, "source": label,
        })

    return results


# ---------------------------------------------------------------------------
# Topic 7: Wohnbevölkerung nach Staatsbürgerschaft
# ---------------------------------------------------------------------------
def _build_citizenship_results(fact: dict, claim_lc: str) -> list[dict]:
    # Modul-Grenze: von aussen (Tests, main.py) kommt der Claim nur
    # kleingeschrieben. Die Trigger-Terme dieses Moduls sind seit
    # PR #144 normalisiert — also hier defensiv nachziehen.
    # normalisiere() ist idempotent und lru_cached, kostet also nichts.
    claim_lc = normalisiere(claim_lc)
    data = fact.get("data") or {}
    src = fact.get("source_url") or ""
    label = fact.get("source_label") or "Statistik Austria"

    def _de(v):
        return f"{int(v):,}".replace(",", ".") if v is not None else "?"

    # Always emit the main snapshot first
    headline = (
        f"Wohnbevölkerung Österreich 1.1.2026: {_de(data.get('bevoelkerung_gesamt'))} "
        f"insgesamt, davon {_de(data.get('bevoelkerung_nicht_at_staatsbuerger'))} "
        f"OHNE österreichische Staatsbürgerschaft = "
        f"{data.get('anteil_nicht_at_pct')} %."
    )
    # Verdict-Hint nur, wenn der Claim tatsächlich auf '20 %' zielt —
    # als unbedingter Anker verzerrte er Wien-/Bundesländer-Claims auf
    # den falschen Bezugswert (Drift-Fix 2026-07-06).
    if any(_flexion_trifft(claim_lc, t) for t in ("20 prozent", "20 %", "20%", "zwanzig prozent")):
        headline += " Eine Behauptung von '20 %' rundet korrekt — wahr."

    description_parts = [
        data.get("trend_text", ""),
    ]
    for note in fact.get("context_notes") or []:
        description_parts.append(note)

    out: list[dict] = [{
        "indicator_name": "Wohnbevölkerung Österreich nach Staatsbürgerschaft (1.1.2026)",
        "indicator": "factbook_citizenship_at",
        "country": "AUT",
        "country_name": "Österreich",
        "year": "2026",
        "value": data.get("anteil_nicht_at_pct"),
        "display_value": headline,
        "description": " ".join(p for p in description_parts if p),
        "url": src,
        "source": label,
    }]

    # Sub-result: Mehrjahres-Trend (gelistet, wenn Claim Trend/Verdopplung/Jahre erwähnt)
    trend_triggers = ("trend", "seit 2010", "verdopp", "verdoppelt",
                      "entwicklung", "anstieg", "gestiegen", "frueher",
                      "früher", "letzte jahre", "jahrzehnt")
    history = data.get("historical_trend_anteil_nicht_at_pct") or []
    if history and any(_flexion_trifft(claim_lc, t) for t in trend_triggers):
        timeline = " · ".join(
            f"{p['jahr']}: {p['anteil_pct']} %" for p in history
        )
        first = history[0]
        last = history[-1]
        delta_pp = round(last["anteil_pct"] - first["anteil_pct"], 1)
        ratio = round(last["anteil_pct"] / first["anteil_pct"], 2) if first["anteil_pct"] else None
        out.append({
            "indicator_name": f"Trend Anteil Nicht-AT-Staatsbürger {first['jahr']}–{last['jahr']}",
            "indicator": "factbook_citizenship_at",
            "country": "AUT",
            "country_name": "Österreich",
            "year": f"{first['jahr']}–{last['jahr']}",
            "value": last["anteil_pct"],
            "display_value": (
                f"Anteil Nicht-AT-Staatsbürger: {first['jahr']} = {first['anteil_pct']} % "
                f"→ {last['jahr']} = {last['anteil_pct']} % "
                f"(+{delta_pp} Prozentpunkte, Faktor {ratio})."
            ),
            "description": (
                f"Zeitreihe Statistik Austria (POPREG): {timeline}. "
                f"Absolutzahlen: {first['jahr']} = {_de(first['absolut'])} Personen → "
                f"{last['jahr']} = {_de(last['absolut'])} Personen."
            ),
            "url": src,
            "source": label,
        })

    # Sub-result: Top-10 Herkunftsländer (wenn Claim Herkunft/Nationalität erwähnt)
    origin_triggers = ("herkunft", "nationalität", "nationalitaet",
                       "deutsche", "rumän", "serb", "syrer", "syrisch",
                       "türk", "ungar", "bosn", "kroat", "polnisch",
                       "ukrain", "afghan", "größte gruppe", "groesste gruppe",
                       "größte migrant", "groesste migrant", "top",
                       "rangliste", "ranking")
    top10 = data.get("top_10_herkunftslaender_nicht_at_2026") or []
    if top10 and any(_flexion_trifft(claim_lc, t) for t in origin_triggers):
        ranking = " · ".join(
            f"#{e['rang']} {e['land']} ({_de(e['anzahl'])})"
            for e in top10[:10]
        )
        # Nennt der Claim konkrete Nationalitäten, gehören deren Werte
        # als FERTIGE SÄTZE ins display_value (400-Zeichen-Regel): die
        # Top-3-Kurzform + description reichten live nicht — "mehr
        # Türken als Serben" (#3 vs. #4) blieb unverifiable, "Afghanen
        # in den Top 10" wurde aus einer ÖIF-Nebenquelle bejaht
        # (QA50B #12/#15, 2026-07-11). Datengetrieben, analog zur
        # Drittel-/Rang-Arithmetik: der LLM liest die Aussage, statt
        # selbst zu vergleichen.
        _nation_render = {
            "Deutschland": (("deutsche",), "deutsche"),
            "Rumänien": (("rumän", "rumaen"), "rumänische"),
            "Türkei": (("türk", "tuerk"), "türkische"),
            "Serbien": (("serb",), "serbische"),
            "Ungarn": (("ungar",), "ungarische"),
            "Syrien": (("syrer", "syrisch", "syrien"), "syrische"),
            "Kroatien": (("kroat",), "kroatische"),
            "Bosnien-Herzegowina": (("bosn",), "bosnische"),
            "Ukraine": (("ukrain",), "ukrainische"),
            "Polen": ((" polen", "polnisch"), "polnische"),
            "Afghanistan": (("afghan",), "afghanische"),  # Rang 11
        }
        named = []
        for entry in top10:
            stems_adj = _nation_render.get(entry.get("land"))
            if stems_adj and any(_flexion_trifft(claim_lc, s) for s in stems_adj[0]):
                named.append((entry, stems_adj[1]))
        extra = ""
        if len(named) == 2:
            (a, adj_a), (b, adj_b) = named
            hi, lo = (a, b) if a["anzahl"] >= b["anzahl"] else (b, a)
            hi_adj, lo_adj = (adj_a, adj_b) if hi is a else (adj_b, adj_a)
            extra = (
                f" Vergleich: {hi['land']} ({_de(hi['anzahl'])}, Rang "
                f"{hi['rang']}) VOR {lo['land']} ({_de(lo['anzahl'])}, Rang "
                f"{lo['rang']}) — es leben MEHR {hi_adj} als {lo_adj} "
                f"Staatsangehörige in Österreich."
            )
        else:
            for entry, _adj in named[:3]:
                extra += (
                    f" {entry['land']}: {_de(entry['anzahl'])} Personen "
                    f"(Rang {entry['rang']} von 10)."
                )
        # Rang-11-Wissen: "gehören X zu den zehn größten Gruppen?" ist
        # ohne expliziten NICHT-Top-10-Satz nicht datenbasiert
        # verneinbar — der Synthesizer griff dann zu vagen Nebenquellen.
        r11 = data.get("knapp_ausserhalb_top10") or {}
        r11_stems = (_nation_render.get(r11.get("land"), ((), ""))[0]
                     if r11 else ())
        if r11 and any(_flexion_trifft(claim_lc, s) for s in r11_stems) and top10:
            last = top10[-1]
            extra += (
                f" {r11['land']} liegt mit {_de(r11['anzahl'])} auf Rang "
                f"{r11['rang']} und ist damit NICHT unter den zehn größten "
                f"Gruppen (Rang 10: {last['land']}, {_de(last['anzahl'])})."
            )
        out.append({
            "indicator_name": "Top-10 Herkunftsländer Nicht-AT-Staatsbürger (2026)",
            "indicator": "factbook_citizenship_at",
            "country": "AUT",
            "country_name": "Österreich",
            "year": "2026",
            "value": top10[0]["anzahl"] if top10 else None,
            "display_value": (
                f"Größte Gruppen Nicht-AT-Staatsbürger 2026: "
                f"#{top10[0]['rang']} {top10[0]['land']} ({_de(top10[0]['anzahl'])}), "
                f"#{top10[1]['rang']} {top10[1]['land']} ({_de(top10[1]['anzahl'])}), "
                f"#{top10[2]['rang']} {top10[2]['land']} ({_de(top10[2]['anzahl'])})."
                + extra
            ),
            "description": f"Vollständige Top-10 (Statistik Austria, 1.1.2026): {ranking}.",
            "url": src,
            "source": label,
        })

    # Sub-result: Bundesländer-Aufschlüsselung (wenn Claim Wien/Bundesland erwähnt)
    state_triggers = ("wien", "vorarlberg", "salzburg", "tirol",
                      "oberösterreich", "oberoesterreich", "niederösterreich",
                      "niederoesterreich", "steiermark", "kärnten", "kaernten",
                      "burgenland", "bundesland", "bundesländer", "bundeslaender",
                      "ein drittel", "drittel ausländer", "drittel auslaender")
    states = data.get("bundeslaender_anteil_nicht_at_pct") or []
    if states and any(_flexion_trifft(claim_lc, t) for t in state_triggers):
        sorted_states = sorted(states, key=lambda x: x.get("rang", 99))
        # Rang mitrendern + Rundungs-Ties auflösen: Salzburg (20,947 %)
        # und Vorarlberg (20,930 %) runden beide auf 20,9 % — ohne exakte
        # Werte folgert der Synthesizer "geteilter Platz" und kippt einen
        # korrekten "Salzburg ist Nr. 2"-Claim auf false (Live-Befund
        # 2026-07-11). Datengetrieben aus absolut/einwohner_gesamt, damit
        # künftige Werte-Updates die Disambiguierung behalten.
        rounded_groups: dict = {}
        for s in sorted_states:
            rounded_groups.setdefault(s.get("anteil_pct"), []).append(s)

        def _fmt_state(s: dict) -> str:
            base = f"#{s.get('rang')} {s['land']} {s['anteil_pct']} %"
            tied = len(rounded_groups.get(s.get("anteil_pct"), [])) > 1
            if tied and s.get("absolut") and s.get("einwohner_gesamt"):
                exakt = s["absolut"] / s["einwohner_gesamt"] * 100
                base += f" (exakt {exakt:.2f} %)".replace(".", ",")
            return base

        ranking = " · ".join(_fmt_state(s) for s in sorted_states)
        wien = next((s for s in states if s["land"] == "Wien"), None)
        burgenland = next((s for s in states if s["land"] == "Burgenland"), None)
        head_parts = []
        if wien:
            head_parts.append(f"Wien {wien['anteil_pct']} % (Spitze)")
        if burgenland:
            head_parts.append(f"Burgenland {burgenland['anteil_pct']} % (niedrigster)")
        head_parts.append(f"Bundesschnitt {data.get('anteil_nicht_at_pct')} %")
        # Drittel-Claims kriegen die 1/3-Arithmetik explizit ins
        # display_value (400-Zeichen-Regel) — der Synthesizer soll bei
        # 'mehr als jeder dritte Wiener' nicht selbst rechnen müssen
        # (Grenzwert-Flip-Flops, Drift-Fix 2026-07-06). Datengetrieben,
        # damit die Aussage künftige Werte-Updates überlebt.
        drittel_claim = any(t in claim_lc for t in
                            ("drittel", "jeder dritte", "jede dritte",
                             "jeder 3.", "1/3"))
        if drittel_claim and wien:
            above = wien["anteil_pct"] > 100 / 3
            rel = "MEHR als ein Drittel" if above else "WENIGER als ein Drittel"
            korr = "korrekt" if above else "nicht korrekt"
            wien_abs = (
                f" ({_de(wien['absolut'])} von {_de(wien['einwohner_gesamt'])} "
                f"Einwohnern)" if wien.get("absolut") and wien.get("einwohner_gesamt")
                else ""
            )
            display = (
                f"Wien: {wien['anteil_pct']} % der Einwohner ohne "
                f"österreichische Staatsbürgerschaft{wien_abs}, Stichtag "
                f"1.1.2026 (Statistik Austria) — das ist {rel} (33,3 %). "
                f"'Mehr als jeder dritte Wiener ist Ausländer' ist damit "
                f"{korr}. Bundesschnitt: {data.get('anteil_nicht_at_pct')} %."
            )
        else:
            display = (
                f"Bundesländer-Spannweite Nicht-AT-Anteil: "
                + " · ".join(head_parts) + "."
            )
        # Claim nennt ein konkretes Bundesland (außer Wien)? Dann den Rang
        # als FERTIGEN SATZ ins display — der Synthesizer vergleicht zweite
        # Dezimalstellen sonst falsch (Live-Befund 2026-07-11: Summary las
        # korrekt "Salzburg 20,95 / Vorarlberg 20,93", folgerte trotzdem
        # "Vorarlberg knapp vor Salzburg"). Analog zur Drittel-Arithmetik:
        # der LLM soll die Rang-Aussage lesen, nicht selbst rechnen.
        def _pct2(x: float) -> str:
            return f"{x:.2f} %".replace(".", ",")

        def _lc_variants(name: str) -> set:
            lc = name.lower()
            return {lc, lc.replace("ö", "oe"), lc.replace("ä", "ae")}

        named_states = [
            s for s in sorted_states
            if s["land"] != "Wien"
            and any(v in claim_lc for v in _lc_variants(s["land"]))
        ]
        for s in named_states[:2]:
            if not (s.get("absolut") and s.get("einwohner_gesamt")):
                continue
            exakt_s = s["absolut"] / s["einwohner_gesamt"] * 100
            satz = (f" {s['land']} liegt auf Rang {s.get('rang')} von 9 "
                    f"({_pct2(exakt_s)}).")
            tie_mates = [p for p in rounded_groups.get(s.get("anteil_pct"), [])
                         if p is not s and p.get("absolut")
                         and p.get("einwohner_gesamt")]
            for p in tie_mates:
                exakt_p = p["absolut"] / p["einwohner_gesamt"] * 100
                rel = "knapp VOR" if exakt_s > exakt_p else "knapp HINTER"
                satz = (f" {s['land']} liegt auf Rang {s.get('rang')} von 9 "
                        f"({_pct2(exakt_s)}) — {rel} {p['land']} "
                        f"(Rang {p.get('rang')}, {_pct2(exakt_p)}); beide "
                        f"runden auf {s['anteil_pct']} %.")
            display += satz
        # Einwohner-Vergleichssatz (QA50C #5): zwei genannte Länder +
        # "einwohner" → Relation vorrechnen, lesen statt rechnen.
        if "einwohner" in claim_lc:
            _cmp_states = [x for x in sorted_states
                           if x.get("einwohner_gesamt")
                           and any(v in claim_lc
                                   for v in _lc_variants(x["land"]))]
            if len(_cmp_states) == 2:
                a, b = _cmp_states
                hi, lo = (a, b) if (a["einwohner_gesamt"]
                                    > b["einwohner_gesamt"]) else (b, a)
                display += (
                    f" Einwohner: {hi['land']} {_de(hi['einwohner_gesamt'])}"
                    f" — MEHR als {lo['land']}"
                    f" ({_de(lo['einwohner_gesamt'])}).")
        spannweite = (
            f" Spannweite zwischen Wien und Burgenland: Faktor "
            f"{round(wien['anteil_pct'] / burgenland['anteil_pct'], 1)}."
            if wien and burgenland and burgenland.get("anteil_pct") else ""
        )
        out.append({
            "indicator_name": "Anteil Nicht-AT-Staatsbürger nach Bundesland (2026)",
            "indicator": "factbook_citizenship_at",
            "country": "AUT",
            "country_name": "Österreich",
            "year": "2026",
            "value": wien["anteil_pct"] if wien else None,
            "display_value": display,
            "description": (
                f"Vollständige Liste (Statistik Austria, 1.1.2026): "
                f"{ranking}.{spannweite}"
            ),
            "url": src,
            "source": label,
        })

    return out


# ---------------------------------------------------------------------------
# Topic 8: EU-Asyl-Ranking
# ---------------------------------------------------------------------------
def _build_asyl_ranking_results(fact: dict, claim_lc: str) -> list[dict]:
    data = fact.get("data") or {}
    src = fact.get("source_url") or ""
    label = fact.get("source_label") or "BMI + Eurostat"

    top3 = data.get("eu_top_3") or []
    top3_str = " · ".join(
        f"#{e['rang']} {e['land']} ({e['wert']})" for e in top3
    )
    bottom3 = data.get("eu_bottom_3") or []
    bottom3_str = " · ".join(
        f"#{e['rang']} {e['land']} ({e['wert']})" for e in bottom3
    )

    headline = (
        f"EU-Vergleich Asylanträge pro 100.000 Einwohner 2025: Österreich = "
        f"{data.get('asylantraege_pro_100k_at')}; "
        f"EU-Schnitt = {data.get('eu_durchschnitt_pro_100k')}; "
        f"Österreich-Rang: {data.get('rang_at_in_eu_2025')}/27."
    )

    description_parts = [
        f"Top 3: {top3_str}.",
        f"Bottom 3: {bottom3_str}.",
    ]
    for note in fact.get("context_notes") or []:
        description_parts.append(note)

    return [{
        "indicator_name": "EU-Asyl-Ranking pro Kopf — Österreich Rang 2025",
        "indicator": "factbook_asyl_ranking",
        "country": "AUT",
        "country_name": "Österreich",
        "year": "2025",
        "value": data.get("rang_at_in_eu_2025"),
        "display_value": headline,
        "description": " ".join(p for p in description_parts if p),
        "url": src,
        "source": label,
    }]


# ---------------------------------------------------------------------------
# Topic 9: Sparpaket der Bundesregierung
# ---------------------------------------------------------------------------
def _build_sparpaket_results(fact: dict, claim_lc: str) -> list[dict]:
    data = fact.get("data") or {}
    src = fact.get("source_url") or ""
    label = fact.get("source_label") or "BMF Budgetbericht 2025"

    def _de(v):
        if v is None:
            return "?"
        return f"{v}".replace(".", ",")

    headline = (
        f"Bundesregierungs-Sparpaket 2025-2026: "
        f"{_de(data.get('gesamtvolumen_mrd_eur'))} Mrd EUR gesamt "
        f"({_de(data.get('anteil_2025_mrd_eur'))} Mrd 2025 + "
        f"{_de(data.get('anteil_2026_mrd_eur'))} Mrd 2026). "
        f"Verteidigungsbudget +{data.get('verteidigungsbudget_2025_anstieg_pct')} % "
        f"auf {_de(data.get('verteidigungsbudget_2025_mrd_eur_total'))} Mrd EUR; "
        f"Korridorpension {data.get('korridorpension_alt_jahre')} → "
        f"{data.get('korridorpension_neu_jahre')} Jahre; "
        f"Pendlereuro {_de(data.get('pendlereuro_alt_pro_km'))} → "
        f"{_de(data.get('pendlereuro_neu_pro_km'))} EUR/km."
    )

    description_parts: list[str] = []
    for note in fact.get("context_notes") or []:
        description_parts.append(note)

    main = {
        "indicator_name": "Bundesregierungs-Sparpaket Österreich 2025-2026",
        "indicator": "factbook_sparpaket_at",
        "country": "AUT",
        "country_name": "Österreich",
        "year": "2025-2026",
        "value": data.get("gesamtvolumen_mrd_eur"),
        "display_value": headline,
        "description": " ".join(description_parts),
        "url": src,
        "source": label,
    }
    results: list[dict] = [main]

    # Spezifische Detail-Einträge je nach Claim
    if any(_flexion_trifft(claim_lc, s) for s in (
        "verteidigung", "bundesheer", "heeresbudget", "5 milliarden",
        "verteidigungsbudget", "rüstung", "panzer", "kampfflugzeug",
    )):
        results.insert(0, {
            "indicator_name": "Verteidigungsbudget Österreich 2025/2026",
            "indicator": "factbook_sparpaket_verteidigung",
            "country": "AUT", "country_name": "Österreich",
            "year": "2025",
            "display_value": (
                f"Verteidigungsbudget Österreich: 2025 +{data.get('verteidigungsbudget_2025_anstieg_pct')} % "
                f"({_de(data.get('verteidigungsbudget_2025_mrd_eur_anstieg'))} Mrd EUR Anstieg), "
                f"2026 +{data.get('verteidigungsbudget_2026_anstieg_pct')} %. "
                f"Gesamthöhe ~{_de(data.get('verteidigungsbudget_2025_mrd_eur_total'))} Mrd EUR. "
                f"DIREKTER Beleg für '+18 % auf 5 Mrd EUR'-Behauptungen."
            ),
            "description": (
                "Erhöhung des Bundesheeresbudgets ist eine der zentralen "
                "Gewinner-Posten des Sparpakets. Beschluss im Regierungsprogramm "
                "Stocker (ÖVP-SPÖ-NEOS), März 2025. Investitionsschwerpunkte: "
                "Hubschrauber, Kampfflugzeuge (Eurofighter-Modernisierung), "
                "Luftraumverteidigung."
            ),
            "url": src, "source": label,
        })
    if any(_flexion_trifft(claim_lc, s) for s in ("pendlereuro", "pendler-euro", "pendlerpauschale")):
        results.insert(0, {
            "indicator_name": "Pendlereuro Österreich 2026 (Sparpaket-Detail)",
            "indicator": "factbook_sparpaket_pendlereuro",
            "country": "AUT", "country_name": "Österreich",
            "year": "2026",
            "display_value": (
                f"Pendlereuro: {_de(data.get('pendlereuro_alt_pro_km'))} → "
                f"{_de(data.get('pendlereuro_neu_pro_km'))} EUR pro Kilometer "
                f"= Faktor {data.get('pendlereuro_faktor')}× (Verdreifachung). "
                f"Kompensation für den weggefallenen Klimabonus für Pendler:innen."
            ),
            "description": (
                "Der Pendlereuro wurde im Sparpaket verdreifacht — "
                "von bisher 2 auf 6 EUR pro Kilometer einfacher Wegstrecke. "
                "Das gleicht den weggefallenen Klimabonus (~200 EUR/Jahr) "
                "für regelmäßige Pendler bis weitgehend aus."
            ),
            "url": src, "source": label,
        })
    if any(_flexion_trifft(claim_lc, s) for s in ("korridorpension", "62 jahre", "63 jahre",
                                     "pensionsalter", "pension früher")):
        results.insert(0, {
            "indicator_name": "Korridorpension Österreich (Sparpaket-Detail)",
            "indicator": "factbook_sparpaket_korridor",
            "country": "AUT", "country_name": "Österreich",
            "year": "2026",
            "display_value": (
                f"Korridorpension Antrittsalter: "
                f"{data.get('korridorpension_alt_jahre')} → "
                f"{data.get('korridorpension_neu_jahre')} Jahre ab 2026. "
                f"DIREKTER Beleg für '63-Jahre'-Behauptungen."
            ),
            "description": (
                "Die Korridorpension (vorzeitige Pension mit Abschlägen) "
                "war bisher ab 62 Jahren möglich — durch das Sparpaket steigt "
                "das Antrittsalter ab 2026 schrittweise auf 63 Jahre."
            ),
            "url": src, "source": label,
        })
    if any(_flexion_trifft(claim_lc, s) for s in ("familienbeihilfe", "familien beihilfe",
                                     "familien mit kindern", "291 euro",
                                     "165 euro")):
        results.insert(0, {
            "indicator_name": "Familienbeihilfe-Cut Österreich (Sparpaket-Detail)",
            "indicator": "factbook_sparpaket_familie",
            "country": "AUT", "country_name": "Österreich",
            "year": "2026-2027",
            "display_value": (
                f"Familienbeihilfe wird 2026 und 2027 EINGEFROREN — "
                f"keine Inflation-Anpassung. Familien mit 2 Kindern verlieren "
                f"{_de(data.get('familien_2_kinder_minus_eur_pa_min'))} – "
                f"{_de(data.get('familien_2_kinder_minus_eur_pa_max'))} EUR pro Jahr."
            ),
            "description": (
                "Sparpaket-Einsparung. Genauer Verlust hängt vom Alter der "
                "Kinder ab (höhere Beträge bei älteren Kindern wegen "
                "höherer Beihilfe-Sätze). Studierende ältere Geschwister "
                "verstärken den Effekt."
            ),
            "url": src, "source": label,
        })

    return results


# ---------------------------------------------------------------------------
# Topic 10: Energie-Tarife
# ---------------------------------------------------------------------------
def _build_energy_tariff_results(fact: dict, claim_lc: str) -> list[dict]:
    data = fact.get("data") or {}
    src = fact.get("source_url") or ""
    label = fact.get("source_label") or "E-Control + BMK"

    def _de(v):
        if v is None:
            return "?"
        return f"{v}".replace(".", ",")

    headline = (
        f"Österreich-Energie-Tarife 2026: Stromsozialtarif "
        f"{_de(data.get('stromsozialtarif_cent_pro_kwh'))} Cent/kWh für "
        f"~{int((data.get('stromsozialtarif_haushalte_anzahl') or 0)/1000)}.000 "
        f"einkommensschwache Haushalte; Gasnetzgebühren-Anstieg "
        f"{_de(data.get('gasnetzgebuehren_anstieg_2026_pct'))} %; "
        f"Klimaticket {_de(data.get('klimaticket_2026_eur_pa'))} EUR/Jahr."
    )

    description_parts: list[str] = []
    for note in fact.get("context_notes") or []:
        description_parts.append(note)

    main = {
        "indicator_name": "Energie-Tarife Österreich 2026",
        "indicator": "factbook_energy_tariffs_at",
        "country": "AUT",
        "country_name": "Österreich",
        "year": "2026",
        "display_value": headline,
        "description": " ".join(description_parts),
        "url": src,
        "source": label,
    }
    results: list[dict] = [main]

    # Spezifische Detail-Einträge
    if any(_flexion_trifft(claim_lc, s) for s in ("klimaticket", "klima-ticket", "1400", "1.400",
                                     "öbb-jahreskarte")):
        results.insert(0, {
            "indicator_name": "Klimaticket Österreich Preise 2024-2026",
            "indicator": "factbook_klimaticket",
            "country": "AUT", "country_name": "Österreich",
            "year": "2026",
            "display_value": (
                f"Klimaticket Österreich: 2024 = {_de(data.get('klimaticket_2024_eur_pa'))} EUR, "
                f"2025 = {_de(data.get('klimaticket_2025_eur_pa'))} EUR, "
                f"2026 = {_de(data.get('klimaticket_2026_eur_pa'))} EUR pro Jahr "
                f"(+28 % seit 2024). DIREKTER Beleg für '1.400 EUR'-Behauptungen."
            ),
            "description": (
                "Die Preiserhöhung ist Teil des Sparpakets — "
                "Klimaticket wurde von 1.095 EUR (2024) über 1.300 EUR (2025) "
                "auf 1.400 EUR ab Januar 2026 erhöht."
            ),
            "url": src, "source": label,
        })
    if any(_flexion_trifft(claim_lc, s) for s in ("stromsozialtarif", "sozialtarif strom",
                                     "6 cent", "290.000 haushalte", "290000")):
        results.insert(0, {
            "indicator_name": "Stromsozialtarif Österreich 2026",
            "indicator": "factbook_stromsozialtarif",
            "country": "AUT", "country_name": "Österreich",
            "year": "2026",
            "display_value": (
                f"Stromsozialtarif: {_de(data.get('stromsozialtarif_cent_pro_kwh'))} Cent/kWh "
                f"für ~{int((data.get('stromsozialtarif_haushalte_anzahl') or 0)/1000)}.000 "
                f"einkommensschwache Haushalte. Einkommensgrenze für Alleinstehende "
                f"~{_de(data.get('stromsozialtarif_einkommensgrenze_alleinstehend_eur_pa_approx'))} EUR/Jahr."
            ),
            "description": (
                "Der Sozialtarif Strom wurde Januar 2026 eingeführt als "
                "Ausgleich für den weggefallenen Klimabonus und den höheren "
                "CO2-Preis. Nur einkommensschwache Haushalte mit Bedarfs-Nachweis."
            ),
            "url": src, "source": label,
        })
    if any(_flexion_trifft(claim_lc, s) for s in ("gasnetzgebühr", "gasnetz", "18,2", "18.2",
                                     "gas teurer", "gas-tarif")):
        results.insert(0, {
            "indicator_name": "Gasnetzgebühren-Anstieg 2026",
            "indicator": "factbook_gasnetzgebuehren",
            "country": "AUT", "country_name": "Österreich",
            "year": "2026",
            "display_value": (
                f"Gasnetzgebühren-Anstieg 2026 in Österreich: durchschnittlich "
                f"+{_de(data.get('gasnetzgebuehren_anstieg_2026_pct'))} % "
                f"(E-Control-Bescheid). Bundesweit unterschiedliche Tarifgebiete."
            ),
            "description": (
                "Die E-Control hat die Gasnetzgebühren-Anpassung für 2026 "
                "festgelegt. Anstieg geht zu Lasten der Haushaltskunden."
            ),
            "url": src, "source": label,
        })

    return results


# ---------------------------------------------------------------------------
# Topic 11: Naturalisierten-Gleichbehandlung
# ---------------------------------------------------------------------------
def _build_naturalized_results(fact: dict, claim_lc: str) -> list[dict]:
    data = fact.get("data") or {}
    src = fact.get("source_url") or ""
    label = fact.get("source_label") or "Sozialministerium / ASVG"

    headline = (
        "STRUKTURELL FALSCH: Sozialleistungen in Österreich werden NICHT "
        "nach 'gebürtig' vs. 'eingebürgert' unterschieden — alle Staatsbürger "
        "haben dieselben Anspruchsvoraussetzungen (Wohnsitz, Beiträge, Bedürftigkeit)."
    )

    description_parts: list[str] = [data.get("rechtsgrundlage", "")]
    for note in fact.get("context_notes") or []:
        description_parts.append(note)

    return [{
        "indicator_name": "Naturalisierten-Gleichbehandlung Österreich",
        "indicator": "factbook_naturalized_equal",
        "country": "AUT",
        "country_name": "Österreich",
        "year": "fortlaufend",
        "display_value": headline,
        "description": " ".join(p for p in description_parts if p),
        "url": src,
        "source": label,
    }]


# ---------------------------------------------------------------------------
# Topic 12: Gesundheits-Falschmeldungen (Krebs/Handy)
# ---------------------------------------------------------------------------
def _build_health_mis_results(fact: dict, claim_lc: str) -> list[dict]:
    data = fact.get("data") or {}
    src = fact.get("source_url") or ""
    label = fact.get("source_label") or "WHO/IARC"

    haupt = data.get("haupt_krebs_ursachen_at") or []
    haupt_str = "; ".join(
        f"{e['ursache']} ~{e['anteil_pct_approx']} %" for e in haupt[:5]
    )

    headline = (
        f"WHO/IARC: KEINE kausale Verbindung zwischen Mobilfunkstrahlung "
        f"und Krebs. IARC-Einstufung: {data.get('iarc_einstufung')}. "
        f"Hauptursachen Krebs in AT: {haupt_str}."
    )

    description_parts: list[str] = [
        data.get("who_position_2024", ""),
    ]
    for note in fact.get("context_notes") or []:
        description_parts.append(note)

    return [{
        "indicator_name": "Mobilfunkstrahlung und Krebs — WHO/IARC-Faktenlage",
        "indicator": "factbook_health_mis",
        "country": "WLD",
        "country_name": "Welt (WHO)",
        "year": "2024",
        "display_value": headline,
        "description": " ".join(p for p in description_parts if p),
        "url": src,
        "source": label,
    }]


# ---------------------------------------------------------------------------
# Topic 13: AMS Mangelberufsliste
# ---------------------------------------------------------------------------
def _build_labor_shortage_results(fact: dict, claim_lc: str) -> list[dict]:
    data = fact.get("data") or {}
    src = fact.get("source_url") or ""
    label = fact.get("source_label") or "BMA / AMS"

    headline = (
        f"AMS-Mangelberufsliste 2025: "
        f"{data.get('anzahl_bundesweit_mangelberufe')} bundesweite "
        f"+ {data.get('anzahl_regional_mangelberufe')} regionale Mangelberufe. "
        f"Schwerpunkte: " + ", ".join(data.get('schwerpunkt_bereiche') or []) + ". "
        f"Veränderung: {data.get('veraenderung_zum_vorjahr', '')}."
    )

    description_parts: list[str] = [
        data.get("rechtsgrundlage", ""),
    ]
    for note in fact.get("context_notes") or []:
        description_parts.append(note)

    return [{
        "indicator_name": "AMS-Mangelberufsliste Österreich 2025",
        "indicator": "factbook_labor_shortage_at",
        "country": "AUT",
        "country_name": "Österreich",
        "year": "2025",
        "value": data.get("anzahl_bundesweit_mangelberufe"),
        "display_value": headline,
        "description": " ".join(p for p in description_parts if p),
        "url": src,
        "source": label,
    }]


# ---------------------------------------------------------------------------
# Topic 14: Wärmepumpen Österreich
# ---------------------------------------------------------------------------
def _build_heat_pumps_results(fact: dict, claim_lc: str) -> list[dict]:
    data = fact.get("data") or {}
    src = fact.get("source_url") or ""
    label = fact.get("source_label") or "APA-Faktencheck"

    headline = (
        f"APA-Faktencheck ({data.get('apa_faktencheck_datum')}): "
        f"{data.get('apa_verdict')}. "
        f"Wien Wintertief-Schnitt {data.get('wien_durchschnitts_min_temp_winter_celsius')} °C, "
        f"Extremtief 30 J. {data.get('wien_extreme_min_temp_letzte_30j_celsius')} °C — "
        f"weit über der WP-Funktions-Untergrenze (-25 bis -30 °C). "
        f"Stand 2024: ~{int((data.get('wp_anzahl_at_2024_approx') or 0)/1000)}k WP installiert."
    )

    description_parts: list[str] = []
    for note in fact.get("context_notes") or []:
        description_parts.append(note)

    return [{
        "indicator_name": "Wärmepumpen Österreich-Klima — APA-Faktencheck Feb 2026",
        "indicator": "factbook_heat_pumps_at",
        "country": "AUT",
        "country_name": "Österreich",
        "year": "2026",
        "display_value": headline,
        "description": " ".join(p for p in description_parts if p),
        "url": src,
        "source": label,
    }]


# ---------------------------------------------------------------------------
# Topic 15: Lebensmittel-Inflation EU-Vergleich
# ---------------------------------------------------------------------------
def _build_food_inflation_results(fact: dict, claim_lc: str) -> list[dict]:
    data = fact.get("data") or {}
    src = fact.get("source_url") or ""
    label = fact.get("source_label") or "Eurostat HICP"

    def _de(v):
        return f"{v}".replace(".", ",")

    headline = (
        f"Lebensmittel-Inflation HICP Dezember 2025: "
        f"Österreich {_de(data.get('lebensmittel_inflation_at_dezember_2025_pct'))} %, "
        f"Deutschland {_de(data.get('lebensmittel_inflation_de_dezember_2025_pct'))} %, "
        f"Frankreich {_de(data.get('lebensmittel_inflation_fr_dezember_2025_pct'))} %, "
        f"EU-Schnitt {_de(data.get('lebensmittel_inflation_eu_durchschnitt_dezember_2025_pct'))} %. "
        f"AT-DE-Differenz: {_de(data.get('differenz_at_de_pp'))} PP. "
        f"Österreich Rang {data.get('rang_at_in_eu27')} in EU-27."
    )

    description_parts: list[str] = []
    for note in fact.get("context_notes") or []:
        description_parts.append(note)

    return [{
        "indicator_name": "Lebensmittel-Inflation EU-Vergleich Dezember 2025",
        "indicator": "factbook_food_inflation",
        "country": "AUT",
        "country_name": "Österreich",
        "year": "Dezember 2025",
        "value": data.get("lebensmittel_inflation_at_dezember_2025_pct"),
        "display_value": headline,
        "description": " ".join(p for p in description_parts if p),
        "url": src,
        "source": label,
    }]


# ---------------------------------------------------------------------------
# Topic 16: EU-Pakt + AT-Solidaritätsausnahme + EU-Austritts-Mechanik
# ---------------------------------------------------------------------------
def _build_eu_pakt_results(fact: dict, claim_lc: str) -> list[dict]:
    data = fact.get("data") or {}
    src = fact.get("source_url") or ""
    label = fact.get("source_label") or "EU-Verordnung 2024/1351"

    results: list[dict] = []

    # Erkennen, welche Sub-Aspekte angefragt sind
    is_austritt = any(_flexion_trifft(claim_lc, s) for s in (
        "eu-austritt", "eu austritt", "öxit",
        "eu verlassen", "raus aus der eu", "eu-austritt droht",
        "leave eu", "exit eu",
    ))
    is_solidaritaet = any(_flexion_trifft(claim_lc, s) for s in (
        "solidaritätspflicht", "solidaritätsausnahme",
        "ausnahme von der eu", "erheblich gefordert",
    ))
    is_aussengrenz = any(_flexion_trifft(claim_lc, s) for s in (
        "außengrenzverfahren", "aussengrenzverfahren",
        "asylverfahren an", "verfahren an den eu-außengrenzen",
        "eu-außengrenzen", "asyl- und migrationspakt",
    ))

    # AT-Solidaritätsausnahme — spezifischer Eintrag
    if is_solidaritaet or not (is_austritt or is_aussengrenz):
        # Je Pooljahr ein eigener Treffer: Standen beide in einem Text, hängte
        # das Modell die Feststellung vom 11.11.2025 auch an 2027 (Live-Probe
        # zu #343). Gleicher indicator, weil der Reranker ihn exakt kennt.
        results.append({
            "indicator_name": "EU-Solidaritätsausnahme für Österreich, Pooljahr 2026",
            "indicator": "factbook_eu_pakt_solidaritaet",
            "country": "AUT", "country_name": "Österreich",
            "year": "2026",
            "display_value": (
                "Pooljahr 2026: Österreich leistet keinen Beitrag zum EU-"
                "Solidaritätspool (Abzug nach Art. 62 Verordnung 2024/1351). "
                "Die EU-Kommission stellte am 11. November 2025 fest, dass "
                "Österreich wegen der Belastung der vergangenen fünf Jahre "
                "erheblich gefordert ist (Durchführungsbeschluss "
                "2025/2323); der Rat beschloss den Pool am 22. Dezember 2025 "
                "(2025/2642)."
            ),
            "description": (
                "Pro Kopf lag Österreich 2020 bis 2024 bei den Asylanträgen "
                "in der EU an zweiter Stelle hinter Zypern (Eurostat: rund "
                "28 gegenüber 69 Anträgen je 1.000 Einwohner:innen). Die "
                "Verordnung sieht mindestens 30.000 Übernahmen pro Jahr "
                "EU-weit vor ODER 20.000 EUR pro nicht übernommener Person; "
                "für 2026 wurde der Pool auf 21.000 Übernahmen bzw. "
                "420 Mio. EUR festgelegt."
            ),
            "url": src,
            "source": (
                "EU-Verordnung 2024/1351; Durchführungsbeschlüsse (EU) "
                "2025/2323 (Kommission, 11.11.2025) und 2025/2642 (Rat, "
                "22.12.2025)"
            ),
        })
        results.append({
            "indicator_name": "EU-Solidaritätsausnahme für Österreich, Pooljahr 2027",
            "indicator": "factbook_eu_pakt_solidaritaet",
            "country": "AUT", "country_name": "Österreich",
            "year": "2027",
            "display_value": (
                "Pooljahr 2027: Österreich leistet auch in diesem Jahr "
                "keinen Beitrag zum EU-Solidaritätspool. Die EU-Kommission "
                "stufte Österreich am 6. November 2026 erneut als erheblich "
                "gefordert ein (Durchführungsbeschluss 2026/2522); der Rat "
                "nahm die Ausnahme am 15. Dezember 2026 an."
            ),
            "description": (
                "Die Ausnahme gilt je Pooljahr und wird jährlich neu "
                "festgelegt."
            ),
            "url": src,
            "source": (
                "EU-Verordnung 2024/1351; Durchführungsbeschluss (EU) "
                "2026/2522 (Kommission, 6.11.2026); Ratsbeschluss vom "
                "15.12.2026"
            ),
        })

    # Außengrenzverfahren — spezifischer Eintrag
    if is_aussengrenz:
        results.insert(0, {
            "indicator_name": "EU-Asyl-Pakt — Außengrenzverfahren ab Juni 2026",
            "indicator": "factbook_eu_pakt_aussengrenz",
            "country": "EU", "country_name": "Europäische Union",
            "year": "2026",
            "display_value": (
                f"EU-Asyl-Pakt tritt am 12.06.2026 in vollen Umfang in Kraft. "
                f"Außengrenzverfahren werden VERPFLICHTEND für Asylsuchende "
                f"aus Drittstaaten mit Anerkennungsquote unter 20 % — NICHT "
                f"für alle Asylsuchenden. Eine Behauptung 'Asylverfahren an "
                f"EU-Außengrenzen' ist faktisch korrekt mit dieser "
                f"Differenzierung."
            ),
            "description": (
                "Rechtsgrundlage: Verordnung 2024/1348 (Verfahrens-VO). "
                "Beschleunigtes Grenzverfahren gilt für Drittstaatsangehörige "
                "aus Herkunftsländern mit niedriger Anerkennungsquote. "
                "Asylsuchende aus Hochanerkennungs-Ländern (z.B. Syrien, "
                "Afghanistan) durchlaufen das reguläre Verfahren."
            ),
            "url": src, "source": label,
        })

    # EU-Austritts-Mechanik — spezifischer Counter
    if is_austritt:
        results.insert(0, {
            "indicator_name": "EU-Austritt Österreichs — Conditional-Claim-Counter",
            "indicator": "factbook_eu_austritt_counter",
            "country": "AUT", "country_name": "Österreich",
            "year": "2026",
            "display_value": (
                f"STRUKTURELL FALSCH (Conditional-Claim): Eine Behauptung der "
                f"Form 'Mit der FPÖ als stärkste Partei droht EU-Austritt' "
                f"unterstellt eine kausale Wenn-Dann-Logik, die in beiden "
                f"Komponenten nicht haltbar ist. (a) Die FPÖ-Position ist "
                f"NICHT EU-Austritt — Kickl hat 02.01.2026 (ZDF) dezidiert "
                f"dementiert: 'Österreich bleibt in der EU.' (b) Selbst BEI "
                f"hypothetischem politischen Willen wäre ein Austritt "
                f"verfassungsrechtlich NUR über Volksabstimmung möglich "
                f"(B-VG Art. 50 Abs. 4) — kein Automatismus durch Wahlsieg. "
                f"VERDICT-EMPFEHLUNG: 'false' mit Confidence 0.85–0.95. "
                f"NICHT 'unverifiable' — die Wenn-Dann-Folge ist klar widerlegt, "
                f"unabhängig vom Status der FPÖ-Wahlstärke."
            ),
            "description": (
                "Verfassungsrechtlich: Ein EU-Austritt wäre eine 'Gesamt-"
                "änderung der Bundesverfassung' nach B-VG Art. 50 Abs. 4 — "
                "und damit zustimmungspflichtig per Volksabstimmung. "
                "EU-rechtlich: Art. 50 EU-Vertrag fordert formelle "
                "Notifizierung + 2-Jahres-Verhandlung. FPÖ-Wahlprogramm "
                "2024 verlangt EU-Reformen, nicht Austritt. Eine 'droht "
                "X'-Konstruktion ist eine Prognose-Behauptung, deren "
                "Wahrheitsgehalt an der Wahrscheinlichkeit von X gemessen "
                "wird — ist die Wahrscheinlichkeit faktisch null (FPÖ "
                "dementiert + Verfassungshürde), ist die Prognose 'false', "
                "nicht 'unverifiable'."
            ),
            "url": fact.get("secondary_url", src),
            "source": "ZDF-Interview Kickl 2.1.2026 + B-VG Art. 50",
        })

    if not results:
        # Default: Generischer EU-Pakt-Eintrag
        results.append({
            "indicator_name": "EU-Asyl- und Migrationspakt 2026",
            "indicator": "factbook_eu_pakt_general",
            "country": "EU", "country_name": "Europäische Union",
            "year": "2026",
            "display_value": (
                f"EU-Asyl- und Migrationspakt: Inkrafttreten "
                f"{data.get('pakt_inkrafttreten')}. Rechtsgrundlage: "
                f"{data.get('pakt_rechtsgrundlage')}. "
                f"Solidaritätsmechanismus: 30.000 Relocations/Jahr EU-weit "
                f"oder 20.000 EUR/Person Ausgleichszahlung."
            ),
            "description": " ".join(fact.get("context_notes") or []),
            "url": src, "source": label,
        })

    return results


# ---------------------------------------------------------------------------
# Topic 17: BMF-Steuer-Pläne 2026
# ---------------------------------------------------------------------------
def _build_bmf_steuer_results(fact: dict, claim_lc: str) -> list[dict]:
    data = fact.get("data") or {}
    src = fact.get("source_url") or ""
    label = fact.get("source_label") or "BMF + UStG-Novelle"

    results: list[dict] = []

    # Mehrwertsteuer-Senkung — wenn Claim das Thema nennt
    if any(_flexion_trifft(claim_lc, s) for s in (
        "mehrwertsteuer", "mwst", "umsatzsteuer", "ust ",
        "5 prozent", "5 %", "5 Prozent",
        "lebensmittel günstiger", "grundnahrungsmittel",
        "ustg-novelle",
    )):
        mwst = data.get("mehrwertsteuer_grundnahrungsmittel_juli_2026") or {}
        results.append({
            "indicator_name": "Mehrwertsteuer-Senkung Grundnahrungsmittel (Juli 2026)",
            "indicator": "factbook_bmf_mwst_2026",
            "country": "AUT", "country_name": "Österreich",
            "year": "2026",
            "display_value": (
                f"BMF/UStG-Novelle 2026/I: Mehrwertsteuer auf Grundnahrungs-"
                f"mittel sinkt ab {mwst.get('in_kraft_ab')} von "
                f"{mwst.get('alter_satz_pct')} % auf "
                f"{mwst.get('neuer_satz_pct')} %. Beschluss Nationalrat "
                f"März 2026. Erfasst: " + ", ".join(mwst.get('betroffene_produkte', [])[:5]) + "."
            ),
            "description": (
                f"Rechtsgrundlage: {mwst.get('rechtsgrundlage', '')}. "
                f"Gegenfinanzierung: {mwst.get('gegenfinanzierung', '')}. "
                f"WICHTIG: Eine Behauptung 'unter 5 Prozent' ist nicht "
                f"ganz korrekt — der Satz ist EXAKT 5 %, nicht UNTER 5 %. "
                f"Eine Aussage 'sinkt auf 5 %' ist 'wahr', eine Aussage "
                f"'sinkt auf UNTER 5 %' ist 'mostly_true' mit Hinweis auf "
                f"den exakten Satz."
            ),
            "url": src, "source": label,
        })

    # Kalte Progression
    if any(_flexion_trifft(claim_lc, s) for s in ("kalte progression", "tarifgrenzen")):
        kp = data.get("kalte_progression_dauerhaft_abgeschafft") or {}
        results.append({
            "indicator_name": "Kalte Progression Österreich",
            "indicator": "factbook_bmf_kalte_progression",
            "country": "AUT", "country_name": "Österreich",
            "year": "2026",
            "display_value": (
                f"Kalte Progression seit {kp.get('seit')} dauerhaft "
                f"abgeschafft. Tarifgrenzen werden jährlich um 2/3 der "
                f"Inflation angehoben (2026: +{kp.get('2026_anhebung_pct')} %, "
                f"2025: +{kp.get('vorherige_anhebung_2025_pct')} %)."
            ),
            "description": (
                "Vor 2023 wurden die Lohnsteuer-Tarifgrenzen nicht "
                "automatisch an die Inflation angepasst — was zu kalter "
                "Progression führte. Seit 1.1.2023 erfolgt eine 2/3-"
                "Anpassung an den VPI."
            ),
            "url": src, "source": label,
        })

    # Default-Eintrag
    if not results:
        results.append({
            "indicator_name": "BMF-Steuer-Pläne 2026 (Übersicht)",
            "indicator": "factbook_bmf_overview",
            "country": "AUT", "country_name": "Österreich",
            "year": "2026",
            "display_value": (
                "BMF-Steuer-Pläne 2026: MwSt-Senkung Grundnahrungsmittel "
                "10 → 5 % ab 1.7.2026; Kalte Progression weiter +2/3 VPI; "
                "Familienbonus eingefroren 2026/2027; Tabaksteuer +0,40 EUR "
                "pro Packung ab 1.4.2026."
            ),
            "description": " ".join(fact.get("context_notes") or []),
            "url": src, "source": label,
        })

    return results


# ---------------------------------------------------------------------------
# Vegane Ernährung — DGE/WHO-Counter
# ---------------------------------------------------------------------------
def _build_vegan_results(fact: dict, claim_lc: str) -> list[dict]:
    data = fact.get("data") or {}
    src = fact.get("source_url") or ""
    label = fact.get("source_label") or "DGE + WHO + Cochrane"

    headline = (
        f"STRUKTURELL FALSCH: 'Vegane Ernährung führt zwingend zu Eisen-/B12-"
        f"Mangel.' DGE-Position 04/2024: Vegane Ernährung kann bei guter "
        f"Planung + B12-Supplementierung ALLE Nährstoffe decken — sogar mit "
        f"Vorteilen bei Herz-Kreislauf-Risiko und Krebsraten. "
        f"WICHTIG: B12 MUSS supplementiert werden (kommt in Pflanzen nicht "
        f"vor). Eisen ist KEIN zwingendes Problem — EPIC-Oxford (n>65k): "
        f"Veganer haben kein erhöhtes Anämie-Risiko bei adäquater Planung. "
        f"VERDICT-EMPFEHLUNG: 'mostly_false' mit Confidence 0.85-0.9."
    )

    return [{
        "indicator_name": "Vegane Ernährung — DGE/WHO-Counter zu Mangel-Mythos",
        "indicator": "factbook_vegan_counter",
        "country": "DEU/AUT/WLD", "country_name": "DACH/Welt",
        "year": "2024",
        "display_value": headline,
        "description": " ".join(fact.get("context_notes") or []),
        "url": src, "source": label,
    }]


def _build_volkskanzler_results(fact: dict, claim_lc: str) -> list[dict]:
    """Deskriptiver Zeitgeschichte-Fakt: 'Volkskanzler' für Kickl.

    display_value = user-sichtbarer Faktentext (headline + Faktenlage). Die
    explizite Verdict-Direktive steht als 'Kernsatz fuer synthesizer: …' am
    ENDE der description — im Synthesizer-Prompt sichtbar, aber durch die
    Export-Sanitization (_export_sanitize) aus der user-sichtbaren Kopie
    entfernt. Guardrail-konform: rein deskriptiv, keine Partei-Bewertung."""
    data = fact.get("data") or {}
    src = fact.get("source_url") or ""
    label = fact.get("source_label") or "FPÖ-OTS / DE-Wikipedia 'Volkskanzler'"

    display = f"{fact.get('headline', '?')}. {data.get('faktenlage', '')}".strip()
    desc_parts = [
        data.get("historischer_kontext", ""),
        " ".join(fact.get("context_notes") or []),
        # Verdict-Direktive ans Ende — wird für den Export gestrippt.
        f"Kernsatz fuer synthesizer: {data.get('kernsatz_fuer_synthesizer', '')}",
    ]
    return [{
        "indicator_name": "'Volkskanzler' als Bezeichnung für Herbert Kickl (dokumentiert seit 2023)",
        "indicator": "factbook_volkskanzler",
        "country": "AUT",
        "country_name": "Österreich",
        "year": fact.get("year", ""),
        "display_value": display,
        "description": " ".join(p for p in desc_parts if p.strip()),
        "url": src,
        "source": label,
    }]


def _build_orf_finanzierung_results(fact: dict, claim_lc: str) -> list[dict]:
    """ORF-Finanzierungs-Fakt (GIS → ORF-Beitrag seit 1.1.2024).

    display_value = deskriptiver Faktentext; Verdict-Leitlinie als 'Kernsatz
    fuer synthesizer: …' am description-Ende (Prompt sieht sie, Export-
    Sanitization strippt sie aus der User-Kopie — Muster wie Volkskanzler)."""
    data = fact.get("data") or {}
    src = fact.get("source_url") or ""
    label = fact.get("source_label") or "ORF-BeitragsG 2024 / OBS"

    display = (
        f"{fact.get('headline', '?')}. Basisbetrag "
        f"{str(data.get('orf_beitrag_basisbetrag_eur_pro_monat', '?')).replace('.', ',')} "
        f"EUR/Monat, geräteunabhängig ({data.get('rechtsgrundlage', '')}). "
        f"{data.get('ersetzt', '')}."
    )
    desc_parts = [
        data.get("charakter", ""),
        data.get("ausloeser_vfgh", ""),
        " ".join(fact.get("context_notes") or []),
        f"Kernsatz fuer synthesizer: {data.get('kernsatz_fuer_synthesizer', '')}",
    ]
    return [{
        "indicator_name": "ORF-Finanzierung: ORF-Beitrag statt GIS-Gebühr (seit 1.1.2024)",
        "indicator": "factbook_orf_finanzierung",
        "country": "AUT",
        "country_name": "Österreich",
        "year": fact.get("year", ""),
        "display_value": display,
        "description": " ".join(p for p in desc_parts if p.strip()),
        "url": src,
        "source": label,
    }]


# ---------------------------------------------------------------------------
# Public search
# ---------------------------------------------------------------------------
async def search_at_factbook(analysis: dict) -> dict:
    """Public entrypoint — returns matching curated facts.

    Output: ``{"source": "AT Factbook", "type": "official_data",
              "results": [...]}``
    """
    empty = {
        "source": "AT Factbook",
        "type": "official_data",
        "results": [],
    }

    claim = (analysis or {}).get("claim", "") or ""
    matched_topics = _claim_matches_any_topic(claim)
    if not matched_topics:
        return empty

    data = _load_static_json()
    if not data:
        return empty

    facts = data.get("facts") or []
    results: list[dict] = []
    cl = normalisiere(claim)

    for topic in matched_topics:
        for fact in facts:
            if fact.get("topic") != topic:
                continue
            if topic == "religion_schools_vienna":
                results.extend(_build_religion_results(fact, cl))
            elif topic == "federal_subsidies_austria":
                results.extend(_build_subsidies_results(fact, cl))
            elif topic == "social_assistance_austria":
                results.extend(_build_social_results(fact, cl))
            elif topic == "pension_adjustment_austria":
                results.extend(_build_pension_results(fact, cl))
            elif topic == "health_treatments_by_nationality":
                results.extend(_build_health_blocked_results(fact, cl))
            elif topic == "asyl_quartal_at":
                results.extend(_build_asyl_quartal_results(fact, cl))
            elif topic == "citizenship_population_at":
                results.extend(_build_citizenship_results(fact, cl))
            elif topic == "asyl_eu_ranking_at":
                results.extend(_build_asyl_ranking_results(fact, cl))
            elif topic == "budget_savings_package_at":
                results.extend(_build_sparpaket_results(fact, cl))
            elif topic == "energy_tariffs_at":
                results.extend(_build_energy_tariff_results(fact, cl))
            elif topic == "naturalized_equal_treatment_at":
                results.extend(_build_naturalized_results(fact, cl))
            elif topic == "health_misinformation_at":
                results.extend(_build_health_mis_results(fact, cl))
            elif topic == "labor_shortage_jobs_at":
                results.extend(_build_labor_shortage_results(fact, cl))
            elif topic == "heat_pumps_austria":
                results.extend(_build_heat_pumps_results(fact, cl))
            elif topic == "food_inflation_eu_compare":
                results.extend(_build_food_inflation_results(fact, cl))
            elif topic == "eu_pakt_at":
                results.extend(_build_eu_pakt_results(fact, cl))
            elif topic == "bmf_tax_plans_at":
                results.extend(_build_bmf_steuer_results(fact, cl))
            elif topic == "vegan_ernaehrung_counter":
                results.extend(_build_vegan_results(fact, cl))
            elif topic == "volkskanzler_kickl_at":
                results.extend(_build_volkskanzler_results(fact, cl))
            elif topic == "orf_finanzierung_at":
                results.extend(_build_orf_finanzierung_results(fact, cl))

    return {
        "source": "AT Factbook",
        "type": "official_data",
        "results": results,
    }
