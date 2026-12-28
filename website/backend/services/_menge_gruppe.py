"""Nennen zwei Claims eine andere Menge, eine andere Gruppe oder eine andere
Zahl? Für den Vergleich im semantischen Cache.

Anlass, live auf Prod am 26.12.2026:

    08:31 UTC  cos 0,947  „… sitzt die Mehrheit der Kinder mit Förderbedarf …"
                      ->  Antwort auf „… lernt … fast die Hälfte der Kinder …"
    08:56 UTC  cos 0,961  „In der Mittelschule … ein Drittel der Kinder …"
                      ->  Antwort auf „In der Volksschule … fast die Hälfte …"

Bei 46,6 % ist „fast die Hälfte" richtig und „die Mehrheit" falsch. Das
Embedding trennt das nicht. Derselbe Satz, nur die Angabe getauscht, so viele
Paare kamen über die Schwelle 0,92 und durch alle bestehenden Regeln:

    Mengenangabe                 1.622 von 4.691   (35 %)
    Gruppe                         573 von 1.184   (48 %)
      davon Schulstufe             142 von   161   (88 %)
    gleiches Jahr, andere Zahl      21 von    51   (41 %)
    gleiche Zahl, anderes Jahr      41 von    51   (80 %)

NUR WENN BEIDE SEITEN ETWAS NENNEN
----------------------------------
Nennt nur ein Claim eine Menge oder Gruppe, bleibt es ein Treffer. „Mein
Lehrer hat gesagt, das EU-Parlament sitzt in Brüssel" ist dieselbe Frage wie
ohne den Lehrer. Einseitig mitzusperren kostete im Testkorpus 29 statt 4
unnötige Sperren von 761 Treffern. Der Preis: „Alle Frauen arbeiten in
Teilzeit" trifft weiter „Frauen arbeiten in Teilzeit".

Seit 28.12.2026 verlangt ``verdict_cache.get`` vorher dieselben Inhaltswörter
(``_gleiche_woerter``), einseitige Angaben kommen dort nicht mehr durch. Diese
Regeln bleiben für vertauschte Rollen und als zweite Prüfung.

GLEICHE MENGE, ANDERES WORT
---------------------------
Verglichen wird nicht das Wort, sondern Richtung und Wert. „Die Mehrheit",
„die meisten" und „mehr als die Hälfte" sind dasselbe, „jeder zweite" und
„50 Prozent" auch. „Fast die Hälfte" ist etwas anderes als „die Hälfte": Im
Zweifel lieber ein normaler Lauf als eine fremde Antwort.

GRENZE: Erkannt wird, was in den Tabellen steht. Mieter und Vermieter oder
Muslime und Christen hält der Cache weiter für dieselbe Gruppe. Englische
Gruppenwörter fehlen bewusst: Von 15 englischen Paaren lag keines über der
Schwelle.
"""

from __future__ import annotations

import re

from services._schreibweise import normalisiere

# Alle Muster laufen auf normalisiertem Text: klein, „ä" -> „ae", Bindestrich
# und Schrägstrich als Leerzeichen.

_ZAHLWORT = {
    "ein": 1, "eine": 1, "einer": 1, "eines": 1, "einem": 1, "einen": 1,
    "zwei": 2, "drei": 3, "vier": 4, "fuenf": 5, "sechs": 6, "sieben": 7,
    "acht": 8, "neun": 9, "zehn": 10, "zwanzig": 20, "dreissig": 30,
    "vierzig": 40, "fuenfzig": 50, "sechzig": 60, "siebzig": 70,
    "achtzig": 80, "neunzig": 90, "hundert": 100,
    "a": 1, "one": 1, "two": 2, "three": 3, "four": 4, "five": 5, "six": 6,
    "seven": 7, "eight": 8, "nine": 9, "ten": 10,
}
_BRUCH = {
    "haelfte": 2, "drittel": 3, "viertel": 4, "fuenftel": 5, "sechstel": 6,
    "siebtel": 7, "achtel": 8, "neuntel": 9, "zehntel": 10,
    "half": 2, "third": 3, "quarter": 4, "fifth": 5, "tenth": 10,
}
_JEDER_N = {
    "zweite": 2, "dritte": 3, "vierte": 4, "fuenfte": 5, "sechste": 6,
    "siebte": 7, "siebente": 7, "achte": 8, "neunte": 9, "zehnte": 10,
    "zwanzigste": 20, "hundertste": 100,
    "second": 2, "third": 3, "fourth": 4, "fifth": 5, "tenth": 10,
}
# Zusatz vor der Angabe -> Richtung. „Rund" ändert nichts am Wert.
_ZUSATZ = {
    **dict.fromkeys(("mehr als", "ueber", "mindestens", "wenigstens", "gut",
                     "at least", "more than", "over"), "min"),
    **dict.fromkeys(("weniger als", "unter", "hoechstens", "maximal",
                     "nicht einmal", "nicht mal", "less than", "under",
                     "at most"), "max"),
    **dict.fromkeys(("fast", "knapp", "beinahe", "nahezu", "annaehernd",
                     "nicht ganz", "praktisch", "so gut wie", "almost",
                     "nearly"), "knapp"),
    **dict.fromkeys(("rund", "etwa", "circa", "ca.", "ca", "ungefaehr",
                     "zirka", "about", "around", "roughly"), ""),
}


def _oder(woerter) -> str:
    """Alternativen, die längste zuerst („ca." vor „ca")."""
    return "|".join(re.escape(w) for w in sorted(woerter, key=len, reverse=True))


_ZIFFERN = r"\d+(?:[.,]\d+)*"
_WORT = _oder(_ZAHLWORT)
_ZAHL = rf"(?:{_ZIFFERN}|{_WORT})"
_VOR = (rf"(?<![a-z0-9])(?:(?P<zusatz>{_oder(_ZUSATZ)})\s+)?"
        r"(?:(?:die|der|das|den|dem|a|the)\s+)?")
_NACH = r"(?![a-z0-9])"
# „am meisten", „the most", „at most": Steigerung oder Grenze, keine Mehrheit.
_NICHT_AM = r"(?<!\bam )(?<!\bthe )(?<!\bat )"
# „jeden Tag", „alle paar Monate", „auf jeden Fall" sind keine Mengen.
_ZEIT = (r"(?:jahr|tag|monat|woche|fall|mal\b|zeit|stunde|minute|sekunde|"
         r"nacht|sommer|winter|day|week|month|year|time)")

# Reihenfolge zählt: Was ein Muster gelesen hat, ist für die späteren weg.
# So wird „doppelt so viele" nicht noch als „viele" gelesen und „jeder
# zweite" nicht als „jeder".
_MUSTER = tuple((art, re.compile(_VOR + m + _NACH)) for art, m in (
    ("faktor", rf"(?P<f>(?:{_ZAHL})\s?mal|doppelt|halb|twice|double|"
               rf"(?:{_ZAHL}) times)\s+(?:so|as)\s+\w+"),
    ("faktor", r"(?P<f>doppelte?[nrs]?|verdoppel\w*|halbier\w*|"
               r"dreifache?[nrs]?|verdreifach\w*)"),
    ("gleich", r"(?:(?:gleich|ebenso|genauso)\s+(?:viele?|hoch|gross|oft|haeufig)"
               r"|as many as)"),
    # Eine Jahreszahl vor „Prozent" ist ein Stichwort-Claim, kein Anteil
    # („wehrpflicht volksbefragung 2013 prozent").
    ("prozent", rf"(?P<z>(?!(?:19|20)\d\d\s?(?:%|p)){_ZIFFERN}|{_WORT})"
                r"\s?(?:%|prozent\w*|percent|per cent)"),
    ("von", rf"(?P<a>{_ZAHL})\s+(?P<w>von|in|out of)\s+(?P<b>{_ZAHL})"),
    ("jeder_n", rf"(?:jede[nrsm]?|every)\s+(?:(?P<o>{_oder(_JEDER_N)})[nrs]?|"
                r"(?P<oz>\d+)\.)"),
    ("bruch", r"(?:(?P<n>ein|eine[mnrs]?|zwei|drei|vier|fuenf|sechs|sieben|acht|neun)"
              r"\s?)?(?P<br>haelfte|drittel|viertel|fuenftel|sechstel|siebtel|"
              r"achtel|neuntel|zehntel|half)"),
    ("bruch", r"(?P<n>a|one|two|three|four)\s(?P<br>third|quarter|fifth|tenth)s?"),
    ("mehrheit", rf"(?:mehrheit(?:lich)?|mehrzahl|ueberwiegend|grossteil|majority|"
                 rf"{_NICHT_AM}(?:(?:aller)?meisten|most))"),
    ("minderheit", rf"(?:minderheit|minderzahl|minority|"
                   rf"{_NICHT_AM}(?:aller)?wenigsten)"),
    ("kaum", r"(?:kaum|hardly)"),
    ("keine", r"(?:keine?[mnrs]?|niemand\w*|none)"),
    ("alle", rf"(?:alle[nr]?(?!\s+(?:\d|paar|zwei|drei|vier|fuenf|sechs|"
             rf"sieben|acht|neun|zehn))|saemtliche[nr]?|"
             rf"jede[nrsm]?(?!\s+{_ZEIT})|every(?!\s+{_ZEIT})|all)"),
))

# Unbestimmte Mengen. Sie zählen nur, wenn der andere Claim ebenfalls eine
# Menge nennt: „viele Kinder" gegen „wenige" oder „die meisten Kinder".
_UNBESTIMMT = {
    **dict.fromkeys(("viele", "vielen", "vieler", "zahlreiche", "many"), "viele"),
    **dict.fromkeys(("wenige", "wenigen", "few"), "wenige"),
    **dict.fromkeys(("einige", "manche", "mehrere", "some"), "einige"),
}

# Art -> Schlüssel -> Muster ab dem Wortanfang. Ein Schlüssel fasst
# verschiedene Wörter für DIESELBE Gruppe zusammen. Verglichen wird je Art,
# mit Reihenfolge: Zwischen Personen verteilt sie die Rollen („Schüler mobben
# Lehrer"), zwischen Person und Schule ist sie nur Satzbau.
_GRUPPEN: dict[str, dict[str, str]] = {
    "schulstufe": {
        "KINDERGARTEN": r"kindergart\w*|kindergaert\w*|kitas?\b|vorschul\w*|krippen?\b",
        "VOLKSSCHULE": r"volksschul\w*|volksschuel\w*|grundschul\w*|"
                       r"grundschuel\w*|primarstufe",
        "MITTELSCHULE": r"mittelschul\w*|mittelschuel\w*|nms\b",
        "HAUPTSCHULE": r"hauptschul\w*|hauptschuel\w*",
        "OBERSTUFE": r"oberstufe\w*|sekundarstufe (?:ii|2)\b",
        "UNTERSTUFE": r"unterstufe\w*|sekundarstufe (?:i|1)\b",
        "GYMNASIUM": r"gymnasi\w*|ahs\b",
        "BERUFSSCHULE": r"berufsschul\w*|berufsschuel\w*",
        "BHS": r"bhs\b|htls?\b|haks?\b",
        "HOCHSCHULE": r"universitaet\w*|unis?\b|hochschul\w*|studierende\w*|"
                      r"student\w*",
    },
    "schulform": {
        "SONDERSCHULE": r"sonderschul\w*|sonderschuel\w*|foerderschul\w*|"
                        r"foerderschuel\w*",
        "REGELSCHULE": r"regelschul\w*|regelklass\w*|inklusiv\w*|"
                       r"integrationsklass\w*|inklusionsklass\w*",
    },
    "person": {
        "FRAUEN": r"frauen\w*|frau\b|weiblich\w*",
        "MAENNER": r"maenner\w*|mann\b|mannes\b|maennlich\w*",
        "MAEDCHEN": r"maedchen\w*",
        # „jungen" ist auch ein Adjektiv („die jungen Leute").
        "BUBEN": r"buben|bub\b|burschen|knaben|jungs|jungen(?!\s+(?:mensch|leut|"
                 r"erwachs|frau|maenn|generation|famil|paar))",
        "ELTERN": r"eltern\b|elternteil\w*",
        "MUETTER": r"mutter\b|muetter\w*",
        "VAETER": r"vater\b|vaeter\w*",
        "BABYS": r"babys?|saeugling\w*|neugeboren\w*",
        "JUGENDLICHE": r"jugendlich\w*|jugend\b|teenager\w*|"
                       r"junge[nr]? (?:mensch|leut)\w*",
        "ERWACHSENE": r"erwachsen\w*",
        "AELTERE": r"senior\w*|pensionist\w*|rentner\w*|"
                   r"aeltere[nr]? (?:mensch|person|leut)\w*",
        "KINDER": r"kind(?:er[ns]?|es|s)?\b|kinder\w+|schueler\w*|schulkind\w*",
        "LEHRKRAEFTE": r"lehrer\w*|lehrkraeft\w*|lehrkraft|lehrperson\w*",
        "FLUECHTLINGE": r"fluechtling\w*|gefluechtet\w*",
        "ASYLBERECHTIGTE": r"asylberechtigt\w*",
        "ASYLWERBER": r"asylwerb\w*|asylbewerb\w*|asylsuchend\w*",
        "MIGRANTEN": r"migrant\w*|zuwander\w*|einwander\w*",
        "AUSLAENDER": r"auslaender\w*",
        "INLAENDER": r"inlaender\w*|einheimisch\w*",
        "ARBEITER": r"arbeiter\w*",
        "ANGESTELLTE": r"angestellte\w*",
        "BEAMTE": r"beamt\w*",
        "UNGEIMPFTE": r"ungeimpft\w*",
        "GEIMPFTE": r"geimpft\w*",
        "NICHTRAUCHER": r"nicht\s?raucher\w*",
        "RAUCHER": r"raucher\w*",
        "ARME": r"arme[nr]?\b",
        "REICHE": r"reichen?\b",
    },
}
_SCHLUESSEL = tuple((art, schluessel)
                    for art, eintraege in _GRUPPEN.items()
                    for schluessel in eintraege)
_GRUPPE = re.compile(r"(?<![a-z0-9])(?:" + "|".join(
    f"({m})" for eintraege in _GRUPPEN.values() for m in eintraege.values()) + ")")


def _normal(text: str) -> str:
    # ``__wrapped__``: ``normalisiere`` merkt sich Eingaben ohne Ablauf. Ein
    # Claim darf laut Datenschutzerklärung höchstens 30 Minuten im
    # Arbeitsspeicher bleiben. Aus demselben Grund hat hier nichts einen
    # Zwischenspeicher (siehe ``_orte.orte``).
    return normalisiere.__wrapped__(text or "")


def _zahl(roh: str) -> float:
    """„1.000" -> 1000, „4,6" -> 4.6, „drei" -> 3."""
    if roh in _ZAHLWORT:
        return float(_ZAHLWORT[roh])
    if "," in roh and re.fullmatch(r"[\d.]*\d,\d+", roh):
        roh = roh.replace(".", "").replace(",", ".")
    elif re.fullmatch(r"\d{1,3}(?:\.\d{3})+", roh):
        roh = roh.replace(".", "")
    try:
        return float(roh)
    except ValueError:                      # „1,000,000" und Datumsreste
        return float(re.sub(r"\D", "", roh))


def _faktor(wort: str) -> str:
    if wort.startswith(("doppel", "verdoppel", "double", "twice")):
        return "x2"
    if wort.startswith(("dreifach", "verdreifach")):
        return "x3"
    if wort.startswith("halb"):
        return "x0.5"
    return f"x{_zahl(re.match(_ZAHL, wort).group()):g}"


def _deute(art: str, m: re.Match) -> tuple[str, float | str] | None:
    """(Richtung, Wert) einer Fundstelle, ``None``, wenn es keine Menge ist."""
    richtung = _ZUSATZ.get(m["zusatz"], "")
    if art == "faktor":
        return richtung, _faktor(m["f"])
    if art == "gleich":
        return richtung, "x1"
    if art == "prozent":
        return richtung, round(_zahl(m["z"]), 1)
    if art == "von":                        # „neun von zehn", „one in three"
        teil, ganzes = _zahl(m["a"]), _zahl(m["b"])
        if not 0 < teil < ganzes <= (1000 if m["w"] == "von" else 100):
            return None
        return richtung, float(int(100 * teil / ganzes))
    if art == "jeder_n":
        n = _JEDER_N[m["o"]] if m["o"] else int(m["oz"])
        return (richtung, float(100 // n)) if n else None
    if art == "bruch":
        return richtung, float(100 * _ZAHLWORT[m["n"] or "ein"] // _BRUCH[m["br"]])
    if art == "mehrheit":
        return "min", 50.0
    if art == "minderheit":
        return "max", 50.0
    if art == "kaum":
        return "knapp", 0.0
    if art == "keine":
        return "", 0.0
    # „alle", „jeder". „Unter allen Ländern" ist keine Obergrenze.
    return ("knapp" if richtung == "knapp" else ""), 100.0


def _fundstellen(text: str) -> list[tuple[int, int, tuple[str, float | str]]]:
    """Mengenangaben als (Anfang, Ende, Menge) in Satzreihenfolge."""
    funde: list[tuple[int, int, tuple[str, float | str]]] = []
    for art, muster in _MUSTER:
        for m in muster.finditer(text):
            if any(m.start() < ende and anfang < m.end() for anfang, ende, _ in funde):
                continue
            menge = _deute(art, m)
            if menge is not None:
                funde.append((m.start(), m.end(), menge))
    return sorted(funde, key=lambda f: f[0])


def mengen(text: str) -> tuple[tuple[str, float | str], ...]:
    """Mengenangaben als (Richtung, Wert) in Satzreihenfolge, jede einmal.

    Richtung ist ``""`` (der Wert selbst, auch „rund"), ``"knapp"``,
    ``"min"`` oder ``"max"``. Der Wert ist ein Anteil in Prozent oder ein
    Faktor („x2").
    """
    return tuple(dict.fromkeys(menge for _, _, menge in _fundstellen(_normal(text))))


def gruppen(text: str) -> dict[str, tuple[str, ...]]:
    """Je Art die genannten Gruppen in Satzreihenfolge, jede einmal."""
    aus: dict[str, dict[str, None]] = {}
    for m in _GRUPPE.finditer(_normal(text)):
        art, schluessel = _SCHLUESSEL[m.lastindex - 1]
        aus.setdefault(art, {}).setdefault(schluessel)
    # „Volksschüler" sind Kinder. Wer die Stufe nennt, muss sie nicht nennen.
    if "schulstufe" in aus:
        aus.get("person", {}).pop("KINDER", None)
    return {art: tuple(schluessel) for art, schluessel in aus.items() if schluessel}


def zahlen(text: str) -> frozenset[float]:
    """Zahlen in Ziffern, die nicht schon zu einer Mengenangabe gehören."""
    heu = _normal(text)
    for anfang, ende, _ in _fundstellen(heu):
        heu = heu[:anfang] + " " * (ende - anfang) + heu[ende:]
    return frozenset(_zahl(z) for z in re.findall(_ZIFFERN, heu))


def andere_menge(a: str, b: str) -> bool:
    """True, wenn beide Claims eine Menge nennen, aber nicht dieselbe."""
    ma, mb = mengen(a), mengen(b)
    if ma and mb:
        return ma != mb
    # Höchstens eine Seite nennt eine bestimmte Menge: Dann entscheidet, ob
    # die andere(n) wenigstens „viele", „wenige" oder „einige" sagt.
    ua, ub = (ma or _unbestimmt(a)), (mb or _unbestimmt(b))
    return bool(ua and ub and ua != ub)


def _unbestimmt(text: str) -> frozenset[str]:
    return frozenset(_UNBESTIMMT[w] for w in re.findall(r"\w+", _normal(text))
                     if w in _UNBESTIMMT)


def andere_gruppe(a: str, b: str) -> bool:
    """True, wenn beide Claims Gruppen nennen, aber nicht dieselben oder in
    anderer Reihenfolge („Kinder stecken Erwachsene an" und umgekehrt).

    „Fast die Hälfte der Kinder besucht eine Sonderschule" darf umgestellt
    werden, siehe ``_GRUPPEN``.
    """
    ga, gb = gruppen(a), gruppen(b)
    return bool(ga and gb and ga != gb)


def andere_zahl(a: str, b: str) -> bool:
    """True, wenn JEDE Seite eine Zahl nennt, die der anderen fehlt.

    Eine gemeinsame Zahl entschuldigt den Rest nicht: „2024 wurden 40 Frauen
    ermordet" und „2024 wurden 80 Frauen ermordet" teilen das Jahr. Fehlt nur
    einer Seite eine Zahl, bleibt es ein Treffer.
    """
    za, zb = zahlen(a), zahlen(b)
    return bool(za - zb and zb - za)
