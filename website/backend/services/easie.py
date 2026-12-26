"""EASIE — European Agency Statistics on Inclusive Education (Static-First-Snapshot).

Die European Agency for Special Needs and Inclusive Education (https://www.european-agency.org)
veröffentlicht je Schuljahr einen Cross-Country Report mit 33 Indikatoren zur
schulischen Inklusion. Hier steht der Bericht zum Schuljahr 2022/2023
(veröffentlicht 2025, 35 Länder und Landesteile).

Der Bericht ist ein Word-Dokument, kein JSON-API. Daher Static-Snapshot-Modus
analog ``services/freedom_house.py``. ``data/easie.json`` führt je Land und
Schulstufe (Primarstufe, Sekundarstufe I) die Indikatoren 2A.1, 2A.3, 2A.5 und
2B.1 bis 2B.4; welches Feld welcher Indikator ist, steht dort unter
``indicators``.

Fehlende Werte: Der Bericht weist viele Quoten als „NC" (nicht berechenbar)
aus, auch die Inklusionsquote Deutschlands und Italiens. Solche Felder sind
``null``. Sie werden nicht geschätzt, zählen in keiner Rangliste und
erscheinen nicht als Strich, sondern als „nicht ausgewiesen". Für
Deutschland und Italien gibt es eine eigene Rechnung aus zwei Teilwerten; sie
steht in einem eigenen Feld und ist in jeder Ausgabe als berechnet benannt.

Lizenz: CC BY-NC-ND 4.0 (steht im Bericht). Zitat mit
voller Quellenangabe, no derivatives, non-commercial. NC-Klausel: bei
Faktencheck-Service-Einbettung wahrscheinlich legitim als 'fair use /
zitierende Verwendung', aber bei kommerzieller Nutzung im Zweifel direkt
beim Anbieter anfragen.

Komplementär zu existierenden Quellen:
  - inklusion_pack (services/inklusion_pack.py): Spezifische Mythen-Konsense
    zu Autismus / ADHS / Down-Syndrom (peer-reviewed Studien).
  - WCAG 2.2 (services/wcag22.py): Web-Accessibility-Standards.
  - destatis / oecd: Allgemeine Bildungs-Statistik DACH.
  - EASIE: Cross-Country-Vergleichsdaten zur SCHUL-Inklusion (kein Web,
    keine Spezifik-Diagnose, sondern Quoten-Indikatoren je Land).

GUARDRAILS — Politik-Tabu (siehe project_political_guardrails.md):
  - WIR ZITIEREN Quoten, WIR BEWERTEN NICHT, ob ein Land "gut" oder
    "rückständig" abschneidet.
  - WIR NEHMEN KEINE eigene normative Klassifikation vor ("progressiv",
    "fortgeschritten"). Methodik-Caveat ist Pflicht.
  - Hinweis auf unterschiedliche nationale SEN-Definitionen ist immer
    Teil der description (sonst Vergleich irreführend).

Trigger-Strategie:
  Claim enthält Inklusions-/SEN-Keyword UND mindestens ein Land-Alias
  ODER nur das EASIE-Vokabular ("inklusive bildung quote", "sen-quote
  europa", ...) — dann DACH-Default (AT/DE/CH).
  Reine Österreich-Fragen beantwortet die Schulstatistik, siehe
  ``_schulstatistik_reicht``.

Result-Schema:
  {
    "indicator_name": "EASIE 2022/2023 — Österreich: 53,4% inklusiv beschult (Primarstufe)",
    "indicator": "easie_inclusive_enrolment",
    "country": "AT",
    "year": "2022/2023",
    "topic": "inclusive_education_stats",
    "value": 53.4,          # nur EASIE-Wert, nie die eigene Rechnung
    "display_value": "AT, Primarstufe 2022/2023: 53,4% der Kinder mit Förderbescheid inklusiv beschult, …",
    "description": "Sekundarstufe I + Länder-Hinweis + Definition + Lizenz",
    "url": "https://www.european-agency.org/activities/data/cross-country-reports",
    "source": "EASIE Cross-Country Report 2022/2023 (…)",
  }

# WIRING für main.py (NICHT in diesem Patch — manuell):
#
#   from services.easie import (
#       search_easie,
#       claim_mentions_easie_cached,
#   )
#
#   if claim_mentions_easie_cached(claim):
#       tasks.append(cached("EASIE", search_easie, analysis))
#       queried_names.append("EASIE")
#
# WIRING für services/reranker.py (Indicator-Whitelist):
#   "easie_" als Whitelist-Prefix in INDICATOR_WHITELIST_PREFIXES
#
# data_updater.py: KEIN Prefetch (reines Static-JSON via Hot-Reload-Cache).
"""

from __future__ import annotations

import logging
import os
import re
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from functools import lru_cache

from services import _laender as _LAENDER
from services._static_cache import load_json_mtime_aware
from services._schreibweise import normalisiere, norm_terme
from services._flexion import trifft as _flexion_trifft
from services._orte import orte
from services.iqs_bildung import AHS_WORT, spf_bestand_trifft

logger = logging.getLogger("evidora")

STATIC_JSON_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "data",
    "easie.json",
)

MAX_PRIMARY_COUNTRIES = 3
MAX_DISPLAY_REFERENCE_COUNTRIES = 4

# Wenn Claim Inklusions-Keyword nennt, aber kein Land — fall back auf DACH.
_DEFAULT_COUNTRIES_FOR_DACH_CLAIMS = norm_terme("AUT", "DEU", "CHE")

# Claims mit einem dieser Wörter fragen nach dem Anteil außerhalb der
# Regelschule, alle anderen Ranglisten-Claims nach der Inklusionsquote.
_SONDERSCHUL_WOERTER = (
    "sonderschul", "förderschul", "foerderschul", "förderzentr",
    "sonderschül", "sonderschuel", "förderschül", "foerderschuel",
    "segregation", "exklusion", "separat",
)

# „Kinder mit (sonderpädagogischem) Förderbedarf", „mit SPF", „SPF-Kinder": Der
# Claim fragt nach dem Anteil an DIESEN Kindern (2B.4), nicht an allen (2A.5).
_KINDER_MIT_BEDARF = re.compile(
    r"\bmit (?:\w+ ){0,2}(?:f(?:ö|oe)rder(?:bedarf|bescheid)|spf\b)"
    r"|\bspf[- ](?:kind|sch(?:ü|ue)ler)")

# Welche Schulstufe die Karte zuerst nennt. Ohne Angabe im Claim die Primarstufe.
_SEKUNDARSTUFE = re.compile(
    r"sekundar(?!(?:stufe|bereich)? ?(?:ii|2)\b)|hauptschul(?!abschl)|isced[- ]?2")
# In der Schweiz ist die Mittelschule Sekundarstufe II, die Unterstufe sind die
# ersten Primarklassen. Dort zählen diese beiden Wörter nicht.
_SEKUNDARSTUFE_AUSSER_CH = re.compile(r"mittelschul|unterstufe")
_PRIMARSTUFE = re.compile(r"volksschul|grundschul|primar|isced[- ]?1")
_STUFEN = {"primarstufe": "Primarstufe", "sekundarstufe_1": "Sekundarstufe I"}

# Steht bei Sonderschul-Fragen in der Beschreibung, nicht an der Zahl: Aus
# „2,9% aller Kinder lernen mit Förderbescheid außerhalb der Regelschule"
# machte das Modell „2,9 % aller Kinder mit Förderbescheid" (26.12.2026).
_ZAEHL_HINWEIS = (
    "Gezählt sind Kinder mit Förderbescheid, geteilt wird durch alle Kinder der Stufe."
)

_VERGLEICHS_HINWEIS = (
    "Wer einen Förderbescheid bekommt, regelt jedes Land anders. Eine hohe oder "
    "niedrige Quote sagt nichts über die Qualität des Schulsystems."
)
_LIZENZ_HINWEIS = (
    "Lizenz: CC BY-NC-ND 4.0 (European Agency), Zitat mit Quellenangabe."
)

# ISO3 → ISO2 für kompakte display_value-Darstellung.
_ISO3_TO_ISO2 = {
    "AUT": "AT", "DEU": "DE", "CHE": "CH", "FRA": "FR", "ITA": "IT",
    "ESP": "ES", "GBR": "UK", "SWE": "SE", "NOR": "NO", "DNK": "DK",
    "FIN": "FI", "NLD": "NL", "BEL": "BE", "IRL": "IE", "ISL": "IS",
    "LUX": "LU", "MLT": "MT", "PRT": "PT", "GRC": "GR", "HUN": "HU",
    "POL": "PL", "CZE": "CZ", "SVK": "SK", "SVN": "SI", "EST": "EE",
    "LVA": "LV", "LTU": "LT", "ROU": "RO", "BGR": "BG", "HRV": "HR",
    "CYP": "CY", "SRB": "RS", "RKS": "XK",
}

# ---------------------------------------------------------------------------
# Trigger
# ---------------------------------------------------------------------------
# Kern-Trigger: explizite Inklusions-/SEN-Statistik-Vokabeln.
_EASIE_KEYWORDS = norm_terme(
    # Quelle direkt
    "easie", "european agency", "european-agency",
    # Inklusive-Bildungs-Konzept (statistik-fokus, nicht behinderten-spezifik)
    "inklusive bildung", "inklusiver unterricht", "inklusive beschulung",
    "inklusions-quote", "inklusionsquote", "inklusion in der schule",
    "inklusion schule", "inklusion in schulen", "inklusion in regelschule",
    "inklusiv beschult", "regelschul-inklusion", "regelschulinklusion",
    "inclusive education", "inclusive schooling", "inclusive enrolment",
    # 2026-05-23: Schul-/Klassen-Komposita ergänzt
    "inklusive schul", "inklusive klasse", "inklusive klassen",
    "inklusionsrate", "inklusions-rate", "inclusion rate",
    # Sonderpädagogik + SEN
    "sonderpädagogisch", "sonderpädagogischer förderbedarf", "spf",
    "sonderschule", "sonderschulen", "sonderschul-quote",
    "sonderschulquot", "sonderschulanteil",
    "sonderschul-pflicht", "sonderschulpflicht",
    "sonderpädagogische förderung", "sonderpaedagogik",
    "special educational needs", "special needs education",
    "sen-quote", "sen quote", "sen rate", "sen-rate",
    "förderschule", "förderschulen", "förderschulquot", "förderquote",
    "förderschwerpunkt", "förder-schwerpunkt", "förderbedarf",
    "foerderbedarf", "foerderschule", "foerderschulen", "foerderschulquot",
    "separate beschulung", "separate setting", "separate settings",
    # Statistik-Marker (wenn mit Inklusions-Kontext)
    "isced 1", "isced 2", "isced-1", "isced-2",
    # AT/DE-spezifische Marker
    "integrationsklasse", "integrationsklassen",
    "i-klasse", "i-klassen",
    "förderzentrum", "förderzentren",
)

# Diese Wörter meinen oft eine einzelne Person („Einstein war Sonderschüler").
# Sie zählen nur, wenn der Claim ein Land oder Europa nennt; sonst bekäme er
# über den DACH-Default drei fremde Länderkarten.
_EASIE_PERSONEN = norm_terme("sonderschüler", "förderschüler")

# Politik-sensitive Marker, die NICHT triggern dürfen (Wertungs-Claims).
# Wenn nur einer dieser Terms ohne deskriptiven Inklusions-Term vorkommt,
# unterbinden wir den Trigger.
_NORMATIVE_BLOCKLIST = norm_terme(
    "rückständig", "rueckstaendig", "fortschrittlich", "progressiv",
    "vorbild-land", "vorbildland", "vorbild land",
)


@lru_cache(maxsize=2048)
def claim_mentions_easie_cached(claim: str) -> bool:
    """LRU-gecachter Trigger-Check für die main.py-Pipeline.

    True wenn:
      1. Claim enthält EASIE-/Inklusions-/SEN-Keyword (siehe _EASIE_KEYWORDS)
         oder ein Personenwort (_EASIE_PERSONEN) und ein Land.
      2. Claim ist KEIN reiner Wertungs-/Normativ-Claim (siehe Blocklist).
    """
    if not claim:
        return False
    claim_lc = normalisiere(claim)
    if not any(_flexion_trifft(claim_lc, kw) for kw in _EASIE_KEYWORDS) and not (
            any(_flexion_trifft(claim_lc, kw) for kw in _EASIE_PERSONEN)
            and any(not o.startswith("AT-") for o in orte(claim))):
        return False
    # Wenn ein normativer Marker auftaucht ohne deskriptiven Anker (Quote,
    # Prozent, Zahl, Vergleich), blocken wir. Wertungs-Aussagen wie
    # "AT ist rückständig in Inklusion" wollen wir nicht beantworten.
    has_normative = any(_flexion_trifft(claim_lc, t) for t in _NORMATIVE_BLOCKLIST)
    if has_normative:
        has_descriptive_anchor = any(_flexion_trifft(claim_lc, t) for t in (
            "%", "prozent", "quote", "anteil",
            "rate", "ratio", "zahl", "anzahl", "statistik",
            "wie hoch", "wie viele", "wie viel",
        ))
        if not has_descriptive_anchor:
            return False
    return True


def _load_data() -> dict | None:
    """Lade JSON mit Hot-Reload-Awareness (mtime-aware)."""
    return load_json_mtime_aware(STATIC_JSON_PATH)


def _detect_countries(claim_lc: str, data: dict) -> list[str]:
    """Erkenne ISO3-Codes der im Claim genannten Länder."""
    return _LAENDER.finde(claim_lc, frozenset(data.get("country_data") or {}), max_n=5)


def _stufen_folge(claim_lc: str, requested: list[str]) -> tuple[str, str]:
    """Die gefragte Schulstufe zuerst, die andere danach."""
    sekundar = _SEKUNDARSTUFE.search(claim_lc) or (
        "CHE" not in requested and _SEKUNDARSTUFE_AUSSER_CH.search(claim_lc)) or (
        "AUT" in requested and "CHE" not in requested and AHS_WORT.search(claim_lc))
    if sekundar and not _PRIMARSTUFE.search(claim_lc):
        return "sekundarstufe_1", "primarstufe"
    return "primarstufe", "sekundarstufe_1"


def _fmt_pct(value) -> str | None:
    """Prozentwert mit einer Nachkommastelle und Komma; ``None`` bleibt ``None``.

    Kaufmännisch gerundet: 67.95 wird 68,0 und nicht je nach Binärdarstellung
    67,9. Werte unter 0,1 behalten zwei Stellen, sonst stünde bei Italien
    „0,0% außerhalb der Regelschule".
    """
    if value is None:
        return None
    try:
        zahl = Decimal(str(value))
    except InvalidOperation:
        return None
    stellen = Decimal("0.01") if 0 < zahl < Decimal("0.1") else Decimal("0.1")
    return str(zahl.quantize(stellen, rounding=ROUND_HALF_UP)).replace(".", ",") + "%"


def _quote_kurz(stufe: dict) -> str | None:
    """Inklusionsquote einer Schulstufe, die eigene Rechnung als solche benannt."""
    amtlich = _fmt_pct(stufe.get("inclusive_enrolment_pct"))
    if amtlich:
        return amtlich
    berechnet = _fmt_pct(stufe.get("inclusive_enrolment_berechnet_pct"))
    return f"{berechnet} (berechnet, kein EASIE-Wert)" if berechnet else None


def _stufe_text(stufe: dict) -> str:
    """Ein Satz zu einer Schulstufe. Nennt nur, was der Bericht ausweist."""
    teile: list[str] = []
    quote = _quote_kurz(stufe)
    if quote:
        teile.append(f"{quote} der Kinder mit Förderbescheid inklusiv beschult")
    else:
        teile.append("Inklusionsquote von EASIE nicht ausgewiesen")
        regel = _fmt_pct(stufe.get("mainstream_enrolment_pct"))
        if regel:
            teile.append(f"{regel} der Kinder mit Förderbescheid an Regelschulen")
    eigene = _fmt_pct(stufe.get("separate_classes_pct"))
    if eigene:
        teile.append(f"{eigene} in eigenen Klassen an Regelschulen")
    ausserhalb = _fmt_pct(stufe.get("outside_mainstream_pct"))
    if ausserhalb:
        teile.append(f"{ausserhalb} außerhalb der Regelschule")
    hinweis = " (im Bericht zusammen über 100 %)" if _ueber_hundert(stufe) else ""
    return ", ".join(teile) + hinweis


def _ueber_hundert(stufe: dict) -> bool:
    """Ergeben die gezeigten Anteile zusammen mehr als 100 %?

    Das kommt im Bericht vor, etwa bei Finnland und Litauen. Der
    Länder-Hinweis erklärt es, steht aber in ``description`` und wird für den
    Prompt auf 400 Zeichen gekürzt. Deshalb steht es auch bei den Zahlen.
    """
    inklusiv = stufe.get("inclusive_enrolment_pct")
    teile = (
        (stufe.get("mainstream_enrolment_pct"), stufe.get("outside_mainstream_pct"))
        if inklusiv is None else
        (inklusiv, stufe.get("separate_classes_pct"), stufe.get("outside_mainstream_pct"))
    )
    return sum(t for t in teile if t is not None) > 100.5


def _ausserhalb_text(stufe: dict) -> str | None:
    """Der Sonderschul-Anteil (2A.5) als Satz, Bezugsgröße: alle Kinder."""
    aus = _fmt_pct(stufe.get("outside_mainstream_all_pupils_pct"))
    return f"{aus} aller Kinder lernen außerhalb der Regelschule" if aus else None


def _bedarf_saetze(stufe: dict, vergleich: str = "") -> tuple[str, ...]:
    """Sätze zu den Kindern mit Förderbescheid, der Anteil außerhalb (2B.4) zuerst."""
    aus = _fmt_pct(stufe.get("outside_mainstream_pct"))
    rest: list[str] = []
    eigene = _fmt_pct(stufe.get("separate_classes_pct"))
    inklusiv = _fmt_pct(stufe.get("inclusive_enrolment_pct"))
    regel = _fmt_pct(stufe.get("mainstream_enrolment_pct"))
    if inklusiv:
        rest.append(f"{inklusiv} der Kinder mit Förderbescheid werden inklusiv beschult")
    elif regel:
        rest.append(f"{regel} der Kinder mit Förderbescheid sind an Regelschulen")
    if eigene:
        rest.append(f"{eigene} in eigenen Klassen an Regelschulen")
    hinweis = " (im Bericht zusammen über 100 %)" if _ueber_hundert(stufe) else ""
    return (
        f"{aus} der Kinder mit Förderbescheid lernen außerhalb der Regelschule{vergleich}"
        if aus else "",
        f"{', '.join(rest)}{hinweis}" if rest else "",
        _ausserhalb_text(stufe) or "",
        _alle_kinder_text(stufe, ohne_ausserhalb=True),
    )


def _alle_kinder_text(stufe: dict, ohne_ausserhalb: bool = False) -> str:
    """Anteile an ALLEN Kindern der Stufe — andere Bezugsgröße, eigener Satz.

    „aller Kinder" steht bei jeder Zahl, nicht einmal vorweg: In Prod wurde aus
    „Von allen Kindern der Stufe: … 2,9% lernen mit Förderbescheid außerhalb
    der Regelschule" ein „2,9 % der Kinder mit Förderbescheid" (25.12.2026).
    """
    teile: list[str] = []
    sen = _fmt_pct(stufe.get("identified_sen_rate_pct"))
    if sen:
        teile.append(f"{sen} aller Kinder haben einen Förderbescheid")
    # Der amtliche Ersatz, wo der Bericht keine Inklusionsquote ausweist.
    inkl = _fmt_pct(stufe.get("inclusive_all_pupils_pct"))
    if inkl and stufe.get("inclusive_enrolment_pct") is None:
        teile.append(f"{inkl} aller Kinder lernen mit Förderbescheid inklusiv")
    aus = _fmt_pct(stufe.get("outside_mainstream_all_pupils_pct"))
    if aus and not ohne_ausserhalb:
        teile.append(f"{aus} aller Kinder lernen mit Förderbescheid außerhalb der Regelschule")
    return ", ".join(teile)


def _select_display_countries(
    requested: list[str],
    country_data: dict,
    primary: str,
) -> list[str]:
    """Die übrigen im Claim genannten Länder, höchstens MAX_DISPLAY_REFERENCE_COUNTRIES.

    Nur genannte Länder: Der frühere Vorrat an Vergleichsländern griff nie
    (seine Codes waren kleingeschrieben) und hätte Zahlen in den Beleg
    gebracht, nach denen niemand gefragt hat.
    """
    return [c for c in dict.fromkeys(requested)
            if c != primary and c in country_data][:MAX_DISPLAY_REFERENCE_COUNTRIES]


def _build_country_result(
    iso3: str,
    rating: dict,
    display_refs: list[str],
    country_data: dict,
    data: dict,
    sonderschule: bool = False,
    mit_bedarf: bool = False,
    stufen: tuple[str, str] = ("primarstufe", "sekundarstufe_1"),
    unterstufe: bool = False,
    ahs: bool = False,
) -> dict | None:
    """Baue einen Result-Eintrag pro Land.

    ``sonderschule`` stellt den Anteil außerhalb der Regelschule voran, auch im
    Ländervergleich. Die Inklusionsquote läuft dazu gegenläufig: Stand sie
    vorn (Deutschland 49,7 %, Italien 99,4 %), urteilte das Modell auf „In
    Deutschland gehen mehr Kinder in die Sonderschule als in Italien" ``false``
    und nannte im selben Satz 2,9 % gegen 0,03 % (Prod, 26.12.2026).

    ``mit_bedarf`` stellt den Anteil an den Kindern MIT Förderbescheid voran.
    „Fast die Hälfte der Kinder mit Förderbedarf" bekam ``false``, solange die
    Karte mit „1,6% aller Kinder" begann und die 46,6 % erst danach nannte.

    ``stufen`` nennt zuerst die Schulstufe, nach der gefragt ist (``_stufen_folge``).
    „Ein Drittel" in der Mittelschule bekam ``mostly_false``, solange die Karte
    mit den 46,6 % der Primarstufe begann statt mit 33,7 %.

    ``unterstufe`` schreibt das Wort des Claims an die Schulstufe. Es stand in
    keinem Beleg, und das Modell riet: Zu „nur ein Drittel" erklärte es die
    Unterstufe in 12 von 12 Antworten als Volksschule oder als „Volksschule +
    Sekundarstufe I" (26.12.2026). In Österreich ist sie die Sekundarstufe I
    (OeAD, bildungssystem.oead.at: ISCED 2). Mit „(Mittelschule,
    AHS-Unterstufe)" statt „(Unterstufe)" schrieb es ihr öfter die 63,4 % aller
    Pflichtschulen zu.

    ``ahs``: Der Claim fragt nach der AHS allein. EASIE fasst in der
    Sekundarstufe I Mittelschule, AHS-Unterstufe und Sonderschule zusammen
    (2023/24: 354.105 Kinder, davon rund 125.000 in der AHS-Unterstufe). Solange
    das nirgends stand, gab das Modell die 66,3 % als Wert der AHS aus und
    urteilte in 18 von 18 Antworten falsch (26.12.2026).
    """
    erste, zweite = (rating.get(s) or {} for s in stufen)
    if not erste:
        return None
    erste_name, zweite_name = (_STUFEN[s] for s in stufen)
    iso2 = _ISO3_TO_ISO2.get(iso3, iso3[:2])
    name = rating.get("country_name") or iso3
    jahr = data.get("reference_school_year")

    # vs.-Vergleich mit anderen Ländern; ohne Quote kein Vergleichswert.
    ref_parts: list[str] = []
    for ref_iso3 in display_refs:
        ref_stufe = (country_data.get(ref_iso3) or {}).get(stufen[0]) or {}
        if mit_bedarf:
            ref_quote = _fmt_pct(ref_stufe.get("outside_mainstream_pct"))
        elif sonderschule:
            aus = _fmt_pct(ref_stufe.get("outside_mainstream_all_pupils_pct"))
            ref_quote = f"{aus} aller Kinder" if aus else None
        else:
            ref_quote = _quote_kurz(ref_stufe)
        if ref_quote:
            ref_iso2 = _ISO3_TO_ISO2.get(ref_iso3, ref_iso3[:2])
            ref_parts.append(f"{ref_iso2} {ref_quote}")
    ref = (" — im Vergleich: " if sonderschule or mit_bedarf
           else " — inklusiv im Vergleich: ") + ", ".join(ref_parts) if ref_parts else ""

    def saetze(stufe: dict, vergleich: str = "") -> str:
        if mit_bedarf:
            teile = _bedarf_saetze(stufe, vergleich)
        elif sonderschule:
            teile = (f"{_ausserhalb_text(stufe) or ''}{vergleich}", _stufe_text(stufe),
                     _alle_kinder_text(stufe, ohne_ausserhalb=True))
        else:
            teile = (_stufe_text(stufe), f"{_alle_kinder_text(stufe)}{vergleich}")
        return ". ".join(t for t in teile if t)

    zusatz = titel_zusatz = ""
    if stufen[0] == "sekundarstufe_1":
        if ahs:
            zusatz = " (Mittelschule, AHS und Sonderschule zusammen)"
            titel_zusatz = (": Mittelschule, AHS-Unterstufe und Sonderschule zusammen, "
                            "kein eigener Wert für die AHS")
        elif unterstufe:
            zusatz = " (Unterstufe)"
    display_value = f"{iso2}, {erste_name}{zusatz} {jahr}: {saetze(erste, ref)}"
    # Über 400 Zeichen kürzt der Prompt ganze Sätze weg. Mit vier Vergleichs-
    # ländern fehlen in der Sekundarstufe I zwei Zeichen; die Quelle steht auch
    # im Titel.
    if len(display_value) <= 392:
        display_value += " (EASIE)"

    # Von „Viele Länder messen das nicht" blieb nach der Kürzung nur die Definition
    # davor stehen („mindestens 80 % der Schulwoche"). Das Modell zitierte sie in
    # 47 von 48 Antworten zur Unterstufe, obwohl Österreich anders zählt. Nur bei
    # „Unterstufe": Sonst schrieb es diese Zählweise der EASIE-Methodik zu (3 von 6).
    eigene_zaehlung = (rating.get("note_inklusion")
                       if zusatz and not (sonderschule or mit_bedarf) else None)
    hinweis = eigene_zaehlung or rating.get("note")
    description = " — ".join(p for p in (
        f"{zweite_name} {jahr}: {saetze(zweite)}" if zweite else "",
        _ZAEHL_HINWEIS if sonderschule and not mit_bedarf else "",
        f"Länder-Hinweis: {hinweis}" if hinweis else "",
        "" if eigene_zaehlung else data.get("methodology_note") or "",
        _VERGLEICHS_HINWEIS,
        _LIZENZ_HINWEIS,
    ) if p)

    quote = _quote_kurz(erste)
    kopf = f"{quote} inklusiv beschult" if quote else "Inklusionsquote nicht ausgewiesen"
    feld = "inclusive_enrolment_pct"
    if mit_bedarf:
        feld = "outside_mainstream_pct"
        kopf = f"{_fmt_pct(erste.get(feld))} der Kinder mit Förderbescheid außerhalb der Regelschule"
    elif sonderschule:
        feld = "outside_mainstream_all_pupils_pct"
        kopf = f"{_fmt_pct(erste.get(feld))} aller Kinder außerhalb der Regelschule"

    return {
        "indicator_name": f"EASIE {jahr} — {name}: {kopf} ({erste_name}{titel_zusatz})"[:200],
        "indicator": "easie_inclusive_enrolment",
        "country": iso2,
        "country_name": name,
        "year": str(jahr),
        "topic": "inclusive_education_stats",
        "value": erste.get(feld),
        "display_value": display_value,
        "description": description,
        "url": data.get("source_url"),
        "secondary_url": data.get("secondary_url"),
        "source": data.get("source_label"),
    }


def _build_eu_average_result(data: dict, sonderschule: bool = False,
                             mit_bedarf: bool = False,
                             stufen: tuple[str, str] = ("primarstufe", "sekundarstufe_1")
                             ) -> dict | None:
    """Durchschnitt laut Bericht als Fallback, wenn kein Land gematcht wurde.

    ``sonderschule``, ``mit_bedarf`` und ``stufen`` wie in ``_build_country_result``.
    """
    avg = data.get("eu_average") or {}
    erste, zweite = (avg.get(s) or {} for s in stufen)
    if not erste:
        return None
    erste_name, zweite_name = (_STUFEN[s] for s in stufen)
    jahr = data.get("reference_school_year")

    def mit_n(stufe: dict, feld: str) -> tuple[str | None, int | None]:
        e = stufe.get(feld) or {}
        return _fmt_pct(e.get("wert")), e.get("laender")

    incl, n_incl = mit_n(erste, "inclusive_enrolment_pct")
    aus, n_aus = mit_n(erste, "outside_mainstream_all_pupils_pct")
    zweit, n_zweit = mit_n(zweite, "inclusive_enrolment_pct")
    if mit_bedarf:
        anteil, n_anteil = mit_n(erste, "outside_mainstream_pct")
        zweit_anteil, n_zweit_anteil = mit_n(zweite, "outside_mainstream_pct")
        kopf = f"{anteil} der Kinder mit Förderbescheid außerhalb der Regelschule"
        wert = (erste.get("outside_mainstream_pct") or {}).get("wert")
        text = (
            f"{anteil} der Kinder mit Förderbescheid lernen außerhalb der Regelschule "
            f"({n_anteil} Länder und Landesteile mit Angaben), {incl} werden inklusiv "
            f"beschult ({n_incl} mit Angaben). {aus} aller Kinder lernen außerhalb der "
            f"Regelschule ({n_aus} mit Angaben)"
        )
        zweit_text = (f"{zweit_anteil} der Kinder mit Förderbescheid außerhalb der "
                      f"Regelschule ({n_zweit_anteil} mit Angaben)" if zweit_anteil else "")
    elif sonderschule:
        zweit_aus, n_zweit_aus = mit_n(zweite, "outside_mainstream_all_pupils_pct")
        kopf = f"{aus} aller Kinder außerhalb der Regelschule"
        wert = (erste.get("outside_mainstream_all_pupils_pct") or {}).get("wert")
        text = (
            f"{aus} aller Kinder lernen außerhalb der Regelschule ({n_aus} Länder und "
            f"Landesteile mit Angaben). {incl} der Kinder mit Förderbescheid inklusiv "
            f"beschult ({n_incl} mit Angaben)"
        )
        zweit_text = (f"{zweit_aus} aller Kinder außerhalb der Regelschule "
                      f"({n_zweit_aus} mit Angaben)" if zweit_aus else "")
    else:
        kopf = f"{incl} inklusiv beschult"
        wert = (erste.get("inclusive_enrolment_pct") or {}).get("wert")
        text = (
            f"{incl} der Kinder mit Förderbescheid inklusiv beschult ({n_incl} Länder und "
            f"Landesteile mit Angaben). {aus} aller Kinder lernen mit Förderbescheid "
            f"außerhalb der Regelschule ({n_aus} mit Angaben)"
        )
        zweit_text = f"{zweit} inklusiv beschult ({n_zweit} mit Angaben)" if zweit else ""
    return {
        "indicator_name": (
            f"EASIE {jahr} — Durchschnitt der teilnehmenden Länder: "
            f"{kopf} ({erste_name})"
        ),
        "indicator": "easie_eu_average",
        "country": "EU",
        "country_name": "EASIE-Teilnehmerländer (EU und weitere)",
        "year": str(jahr),
        "topic": "inclusive_education_stats",
        "value": wert,
        "display_value": f"Durchschnitt der EASIE-Länder, {erste_name} {jahr}: {text} (EASIE)",
        "description": " — ".join(p for p in (
            f"{zweite_name} {jahr}: {zweit_text}" if zweit_text else "",
            _ZAEHL_HINWEIS if sonderschule and not mit_bedarf else "",
            avg.get("note") or "",
            _VERGLEICHS_HINWEIS,
            _LIZENZ_HINWEIS,
        ) if p),
        "url": data.get("source_url"),
        "source": data.get("source_label"),
    }


def _build_ranking_result(data: dict, nach_sonderschule: bool,
                          genannt: list[str], mit_bedarf: bool = False,
                          stufe: str = "primarstufe") -> dict | None:
    """Rangliste einer Schulstufe über alle Länder MIT Wert.

    ``nach_sonderschule`` rechnet auf ALLE Kinder (2A.5). Das ist, was
    „Förderschulquote" meint, und der einzige Indikator, den der Bericht für
    jedes Land ausweist. Sonst gilt die Inklusionsquote (2B.2). Die eigene
    Rechnung für Deutschland und Italien bekommt keinen Rang.

    ``mit_bedarf`` rechnet auf die Kinder mit Förderbescheid (2B.4), wie die
    Karten daneben. Diese Größe weisen nur 22 Länder aus.
    """
    feld, bezug, was = (
        ("outside_mainstream_pct", " der Kinder mit Förderbescheid",
         "Anteil der Kinder mit Förderbescheid, die außerhalb der Regelschule lernen")
        if mit_bedarf else
        ("outside_mainstream_all_pupils_pct", " aller Kinder",
         "Anteil aller Kinder, die außerhalb der Regelschule lernen")
        if nach_sonderschule else
        ("inclusive_enrolment_pct", "",
         "Anteil der Kinder mit Förderbescheid, die inklusiv beschult werden")
    )
    country_data = data.get("country_data") or {}
    rang = sorted(
        ((iso3, (cd.get(stufe) or {}).get(feld)) for iso3, cd in country_data.items()
         if (cd.get(stufe) or {}).get(feld) is not None),
        key=lambda x: x[1], reverse=True,
    )
    if not rang:
        return None

    def name(iso3: str) -> str:
        return (country_data.get(iso3) or {}).get("country_name") or iso3

    def liste(eintraege) -> str:
        return ", ".join(f"{name(i)} {_fmt_pct(w)}" for i, w in eintraege)

    plaetze = {iso3: (i, w) for i, (iso3, w) in enumerate(rang, 1)}
    genannte = [
        f"{name(iso3)} {_fmt_pct(plaetze[iso3][1])}{bezug}, Rang {plaetze[iso3][0]} von {len(rang)}"
        if iso3 in plaetze else f"{name(iso3)} ohne Rang, weil EASIE die Quote nicht ausweist"
        for iso3 in genannt
    ]
    jahr = data.get("reference_school_year")
    # Drei genannte Länder brauchen den Platz selbst: Ab dem zweiten Ergebnis
    # schneidet der Prompt nach 400 Zeichen ab.
    spitze = rang[:5 if len(genannt) < 3 else 3]
    return {
        "indicator_name": f"EASIE {jahr} — Rangliste {_STUFEN[stufe]}: "
                          + ("außerhalb der Regelschule" if nach_sonderschule
                             else "inklusiv beschult"),
        "indicator": "easie_separate_ranking" if nach_sonderschule
                     else "easie_inclusive_ranking",
        "country": "EU",
        "country_name": "EASIE-Rangliste",
        "year": str(jahr),
        "topic": "inclusive_education_stats",
        "value": None,
        "display_value": (
            (f"{'; '.join(genannte)}. " if genannte else "")
            + f"{_STUFEN[stufe]} {jahr}, {was}. "
            f"Höchste: {liste(spitze)}. Niedrigste: {liste(rang[-3:])} (EASIE)"
        ),
        "description": " — ".join((
            f"{len(rang)} Länder mit Angaben, Rang 1 ist der höchste Wert. Für Belgien steht "
            "die Flämische Gemeinschaft. Das Vereinigte Königreich fehlt, weil EASIE nur "
            "seine Landesteile ausweist. Außerhalb der Regelschule heißt: Sonder- oder "
            "Förderschule, andere Einrichtung oder Hausunterricht."
            + (f" {_ZAEHL_HINWEIS}" if nach_sonderschule and not mit_bedarf else ""),
            _VERGLEICHS_HINWEIS,
            _LIZENZ_HINWEIS,
        )),
        "url": data.get("source_url"),
        "source": data.get("source_label"),
    }


# Damit fragt ein Claim nach mehr, als die österreichische Schulstatistik sagt:
# nach EASIE selbst, nach einem Vergleich oder nach einer Schulstufe. Andere
# Orte erkennt ``orte``.
_BRAUCHT_EASIE = re.compile(
    r"\d|easie|european.agency|vergl[ei]|international|weltweit"
    r"|durchschnitt|höchst|hoechst|niedrigst|höher|hoeher|niedriger|meisten|wenigst"
    r"|\brang|ranking|spitze|andere[nr]? (?:länder|laender|staaten)"
    r"|volksschul|grundschul|primar|mittelschul|unterstufe|sekundar|isced")


def _schulstatistik_reicht(claim: str, requested: list[str]) -> bool:
    """Reine Österreich-Frage, die die Schulstatistik schon beantwortet?

    Beide Quellen zählen dasselbe verschieden: EASIE 2022/2023 meldet 46,6 %
    (Primarstufe) und 33,7 % (Sekundarstufe I) außerhalb der Regelschule, die
    Schulstatistik 2025/26 über alle Pflichtschulen 36,6 %. Standen beide im
    Prompt, nahm das Modell in der Live-Probe vom 25.12.2026 die älteren Werte.
    Ein Hinweis im Belegtext hält es davon nicht ab (Live-Probe zu #337).

    Im Zweifel bleibt EASIE: Eine Zahl im Claim kann aus EASIE stammen.
    """
    return (requested == ["AUT"]
            and all(o == "AUT" or o.startswith("AT-") for o in orte(claim))
            and not _BRAUCHT_EASIE.search(claim.lower())
            and spf_bestand_trifft(claim))


async def search_easie(analysis: dict) -> dict:
    """Live-Lookup gegen den EASIE-Static-Cache.

    Returns Dict mit Standard-Schema:
      {
        "source": "EASIE European Agency Statistics on Inclusive Education",
        "type": "inclusive_education_stats",
        "results": [...],   # max 5 (3 primary countries + 1-2 reference/EU-avg)
      }
    """
    empty = {
        "source": "EASIE European Agency Statistics on Inclusive Education",
        "type": "inclusive_education_stats",
        "results": [],
    }

    if not analysis:
        return empty
    claim = (
        analysis.get("claim")
        or analysis.get("original_claim")
        or analysis.get("text")
        or ""
    )
    if not isinstance(claim, str):
        claim = str(claim or "")
    original = analysis.get("original_claim") or claim
    if not isinstance(original, str):
        original = str(original or "")
    combined = f"{original} {claim}".strip()
    if not combined:
        return empty
    combined_lc = combined.lower()
    # Nennt der Claim auch die Inklusion, bleibt deren Quote vorn: Sonst träfe
    # die Verwechslung aus ``_build_country_result`` die andere Richtung.
    original_lc = original.lower()
    sonderschule = ("inklusi" not in original_lc
                    and any(w in original_lc for w in _SONDERSCHUL_WOERTER))
    mit_bedarf = sonderschule and bool(_KINDER_MIT_BEDARF.search(original_lc))

    if not claim_mentions_easie_cached(combined):
        return empty

    data = _load_data()
    if not data:
        logger.warning("easie: static JSON konnte nicht geladen werden")
        return empty

    country_data = data.get("country_data") or {}
    if not country_data:
        return empty

    # Country-Detection: Claim, NER und Entity-Liste.
    requested, ohne_daten = _LAENDER.zustaendigkeit(
        analysis, frozenset(country_data), max_n=5, text=combined)

    if not requested and ohne_daten:
        # „in der EU" / „in Europa" ist genau, wofuer der EU/EFTA-Durchschnitt
        # da ist. Jeder andere genannte Ort ohne EASIE-Daten bekommt NICHTS —
        # „inklusive Bildung in Nordkorea" ist keine Frage an eine europaeische
        # Agentur, und ihr Durchschnitt keine Antwort darauf.
        if set(ohne_daten) <= {"EUR"}:
            avg_result = _build_eu_average_result(
                data, sonderschule, mit_bedarf, _stufen_folge(original_lc, requested))
            return {**empty, "results": [avg_result]} if avg_result else empty
        logger.info("easie: nicht zustaendig fuer %s — kein Ersatzland", ohne_daten)
        return empty

    if _schulstatistik_reicht(original, requested):
        logger.info("easie: reine Oesterreich-Frage, Schulstatistik antwortet")
        return empty

    # Die AHS gibt es nur in Österreich.
    if not requested and re.search(r"\bahs\b", original_lc):
        requested = ["AUT"]
    # Wenn nichts erkannt → DACH-Default.
    if not requested:
        requested = list(_DEFAULT_COUNTRIES_FOR_DACH_CLAIMS)

    # Begrenze auf MAX_PRIMARY_COUNTRIES — wir liefern max. 3 Länder-Karten.
    primary_list = [c for c in requested if c in country_data][:MAX_PRIMARY_COUNTRIES]
    if not primary_list:
        # User hat zwar Inklusions-Vokabular + (vermutlich) Country-Namen
        # genannt, aber wir haben keine Daten dazu → EU-Average ausspielen.
        avg_result = _build_eu_average_result(data)
        if avg_result:
            return {**empty, "results": [avg_result]}
        return empty

    # Nur wenn EASIE den Anteil für jedes gezeigte Land ausweist: Deutschland und
    # Italien fehlen, und zwei Karten mit verschiedener Bezugsgröße vergleicht
    # das Modell trotzdem.
    stufen = _stufen_folge(original_lc, requested)
    mit_bedarf = mit_bedarf and all(
        ((country_data.get(c) or {}).get(stufen[0]) or {}).get("outside_mainstream_pct")
        is not None for c in requested if c in country_data)

    results: list[dict] = []
    for iso3 in primary_list:
        rating = country_data.get(iso3) or {}
        if not rating:
            continue
        display_refs = _select_display_countries(requested, country_data, iso3)
        row = _build_country_result(
            iso3, rating, display_refs, country_data, data, sonderschule, mit_bedarf,
            stufen, unterstufe=iso3 == "AUT" and "unterstufe" in original_lc,
            ahs=iso3 == "AUT" and bool(AHS_WORT.search(original_lc)))
        if row:
            results.append(row)

    # Ranking-Claim: wenn nach "höchste/niedrigste/vergleich/ranking"
    # gefragt wird, EU-Ranking-Benchmark mitliefern.
    is_ranking = any(t in combined_lc for t in (
        "höchste", "hoechste", "niedrigste", "ranking", "vergleich",
        "meisten", "wenigsten", "spitze", "spitzenreiter",
        "förderschulquote", "foerderschulquote", "segregation",
        "sonderschulquote", "exklusion",
    ))
    if is_ranking and len(results) < 5:
        rang = _build_ranking_result(
            data, any(w in combined_lc for w in _SONDERSCHUL_WOERTER), primary_list,
            mit_bedarf, stufen[0])
        if rang:
            results.append(rang)

    # Wenn weniger als MAX_PRIMARY_COUNTRIES Treffer und der Claim
    # generischen EU-Bezug hat → EU-Average als zusätzlicher Treffer.
    if len(results) < 5 and any(t in combined_lc for t in (
        "eu", "europa", "europe", "europäisch", "european",
        "vergleich", "durchschnitt", "average",
    )):
        avg = _build_eu_average_result(data, sonderschule, mit_bedarf, stufen)
        if avg:
            results.append(avg)

    if not results:
        return empty

    logger.info(
        f"easie: {len(results)} Treffer "
        f"(primary={primary_list}, requested={requested[:5]})"
    )

    return {
        "source": "EASIE European Agency Statistics on Inclusive Education",
        "type": "inclusive_education_stats",
        "results": results[:5],
    }
