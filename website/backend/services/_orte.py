"""Welche Orte nennt ein Claim? Für den Vergleich zweier Claims im Cache.

Anlass, 25.12.2026, 22:44 UTC, live auf Prod: „Tschechien hat eine der
höchsten Förderschulquoten in Europa." bekam wörtlich die Antwort zu „Die
Slowakei hat eine der höchsten Förderschulquoten in Europa." (cos 0,926).
Der semantische Cache kannte Regeln für Verneinung, Zahlen, Richtung,
Messgröße und Schwelle, aber keine für den Ort.

Nachgemessen mit dem Prod-Embedding: derselbe Satz, nur der Ort getauscht.
So viele Paare lagen über der Cache-Schwelle 0,92 und kamen durch alle
bestehenden Regeln:

    Länder            104 von 2.700   ( 3,9 %)
    Städte            168 von 1.680   (10,0 %)
    Bundesländer      240 von   952   (25,2 %)

WARUM NICHT EINFACH ``_laender.finde``
--------------------------------------
Die Ländertabelle und die Flexionsregel von dort werden hier mitbenutzt.
Allein reicht sie nicht:

  * Sie kennt nur Staaten. Bundesländer und Städte fehlen.
  * Sie verfehlt Personen: „Deutsche", „Österreicher", „Syrer", „Türken".
  * Sie führt „EU" und „Europa" unter einem Code. Für einen Konnektor ist das
    richtig, für den Cache nicht: „die höchsten Steuern in der EU" und „… in
    Europa" sind zwei Behauptungen (cos 0,988).

Dort ergänzen geht auch nicht: 15 Konnektoren leiten aus der Tabelle ab,
welches Land sie abfragen. Ein „Wien" darin würde ihr Verhalten ändern.

DIE REIHENFOLGE ZÄHLT
---------------------
„Deutschland schuldet Griechenland Geld" und „Griechenland schuldet
Deutschland Geld" nennen dieselben Orte und sagen das Gegenteil (cos 0,999).
Beim Vergleich als Menge blieb der Tausch in 190 von 226 Testclaims mit zwei
Orten unbemerkt. Deshalb liefert ``orte`` eine Folge. Der Preis: „Aus
Frankreich bezieht Deutschland Strom" trifft „Deutschland bezieht Strom aus
Frankreich" nicht mehr. Im Testkorpus kostet das 2 von 763 Treffern.

EIN FALSCHER FUND SCHADET NICHT
-------------------------------
Die Ortsfolge wird nur verglichen, und eine Abweichung VERHINDERT einen
Treffer. Ein irrtümlich erkannter Ort („Hamburger" als Speise) kostet
schlimmstenfalls einen Cache-Treffer, also einen normalen Lauf. Deshalb darf
hier „us" stehen, das ``_laender`` wegen des englischen Pronomens auslässt.
Draußen bleiben nur Namen, die als Alltagswort viel häufiger sind als der Ort
(Essen, Halle, Baden, Zug) — sie würden den Cache unnötig leer laufen lassen.

GRENZE: Erkannt wird, was in der Tabelle steht. Zwei kleine Gemeinden, die
hier fehlen, hält der Cache weiter für denselben Ort.
"""

from __future__ import annotations

import re
from functools import lru_cache

from services._laender import ALIASSE, _wortmuster
from services._schreibweise import normalisiere

# Schlüssel -> zusätzliche Namen. Steht ein Name auch in ``_laender``, gilt
# der Schlüssel von HIER (so wird „EU" von „Europa" getrennt).
# Flexion („Wiener", „Kärntnerin", „österreichweit") macht ``_muster``; hier
# stehen nur Formen, die sich nicht regelmäßig bilden lassen.
_ZUSATZ: dict[str, tuple[str, ...]] = {
    # --- Räume über oder quer zu Staaten ---
    "EU": ("eu", "europäische union", "european union"),
    "EUR": ("europäisch", "europäer", "european"),
    "EUROZONE": ("eurozone", "euroraum", "euro area"),
    "OSTEUROPA": ("osteuropa", "osteuropäisch", "osteuropäer", "eastern europe"),
    "WESTEUROPA": ("westeuropa", "westeuropäisch", "westeuropäer", "western europe"),
    "NORDEUROPA": ("nordeuropa", "nordeuropäisch"),
    "SUEDEUROPA": ("südeuropa", "südeuropäisch"),
    "MITTELEUROPA": ("mitteleuropa", "mitteleuropäisch"),
    "SKANDINAVIEN": ("skandinavien", "skandinavisch", "skandinavier", "scandinavia"),
    "BALKAN": ("balkan", "westbalkan"),
    "BALTIKUM": ("baltikum", "baltisch"),
    "ASIEN": ("asien", "asiatisch", "asiat", "asia", "asian"),
    "SUEDOSTASIEN": ("südostasien", "southeast asia"),
    "AFRIKA": ("afrika", "afrikanisch", "afrikaner", "africa", "african"),
    "NORDAFRIKA": ("nordafrika", "nordafrikanisch", "nordafrikaner", "north africa"),
    "SUEDAMERIKA": ("südamerika", "südamerikanisch", "south america"),
    "LATEINAMERIKA": ("lateinamerika", "lateinamerikanisch", "latin america"),
    "NORDAMERIKA": ("nordamerika", "nordamerikanisch", "north america"),
    "NAHOST": ("naher osten", "nahen osten", "nahost", "middle east"),
    "ARKTIS": ("arktis", "arktisch", "arctic"),
    "ANTARKTIS": ("antarktis", "antarktisch", "antarctica", "antarctic"),

    # --- Teile und Vorgänger von Staaten ---
    "OSTDEUTSCHLAND": ("ostdeutschland", "ostdeutsch", "eastern germany"),
    "WESTDEUTSCHLAND": ("westdeutschland", "westdeutsch", "western germany"),
    "DDR": ("ddr", "east germany"),
    "SOWJETUNION": ("sowjetunion", "sowjetisch", "udssr", "soviet union", "soviet"),
    "JUGOSLAWIEN": ("jugoslawien", "jugoslawisch", "ex jugoslawien", "yugoslavia"),
    "SUEDTIROL": ("südtirol", "south tyrol", "alto adige"),
    "SCHOTTLAND": ("schottland", "schottisch", "schotte", "scotland", "scottish"),
    "NORDIRLAND": ("nordirland", "nordirisch", "northern ireland"),
    "WALES": ("wales", "walisisch", "waliser", "welsh"),
    "KATALONIEN": ("katalonien", "katalanisch", "catalonia"),
    "KRIM": ("krim", "crimea"),
    "BERGKARABACH": ("bergkarabach", "berg karabach", "nagorno karabakh"),
    "KURDISTAN": ("kurdistan", "kurdisch", "kurde", "kurdish"),
    "TSCHETSCHENIEN": ("tschetschenien", "tschetschenisch", "tschetschene", "chechnya"),
    "KALIFORNIEN": ("kalifornien", "kalifornisch", "california"),
    "TEXAS": ("texas", "texanisch"),
    "FLORIDA": ("florida",),

    # --- Personen und Kurzformen zu Staaten aus ``_laender`` ---
    "AFG": ("afghane",),
    "ALB": ("albaner",),
    "BGR": ("bulgare",),
    "BIH": ("bosnier",),
    "BRA": ("brasilianer",),
    "CAN": ("kanadier",),
    "COD": ("drc",),
    "CZE": ("tscheche",),
    "DNK": ("däne",),
    "DZA": ("algerier",),
    "EGY": ("ägypter",),
    "ERI": ("eritreer",),
    "ESP": ("spanier",),
    "EST": ("este",),
    "FIN": ("finne",),
    "FRA": ("franzose", "französin", "französinnen"),
    "GBR": ("brite", "engländer", "englisch", "english"),
    "GRC": ("grieche",),
    "HRV": ("kroate",),
    "HUN": ("ungar",),
    "IND": ("inder",),
    "IRL": ("ire",),
    "ISL": ("isländer",),
    "KOR": ("südkoreaner",),
    "KOSOVO": ("kosovo", "kosovarisch", "kosovan", "kosovare"),
    "LBN": ("libanese",),
    "LTU": ("litauer",),
    "LUX": ("luxemburger",),
    "LVA": ("lette",),
    "MAR": ("marokkaner",),
    "MEX": ("mexikaner",),
    "MKD": ("mazedonisch", "nordmazedonisch", "mazedonier"),
    "MNE": ("montenegriner",),
    "NGA": ("nigerianer",),
    "NLD": ("niederländer", "holländer"),
    "POL": ("pole",),
    "PRK": ("nordkoreanisch", "nordkoreaner"),
    "PRT": ("portugiese",),
    "PSE": ("palästinenser", "gaza"),
    "ROU": ("rumäne",),
    "RUS": ("russe",),
    "SOM": ("somalier",),
    "SRB": ("serbe",),
    "SVK": ("slowake",),
    "SVN": ("slowene",),
    "SYR": ("syrer",),
    "TUN": ("tunesier",),
    "TUR": ("türke", "turk"),
    "UKR": ("ukrainer",),
    "USA": ("us", "amerikaner", "ami"),

    # --- Österreich: Bundesländer (Wien und Salzburg zugleich Stadt) ---
    "AT-1": ("burgenland", "burgenländisch", "burgenländer", "bgld"),
    "AT-2": ("kärnten", "ktn", "carinthia"),
    "AT-3": ("niederösterreich", "niederösterreichisch", "nö", "lower austria"),
    "AT-4": ("oberösterreich", "oberösterreichisch", "oö", "upper austria"),
    "AT-5": ("salzburg",),
    "AT-6": ("steiermark", "steirisch", "steirer", "stmk", "styria"),
    "AT-7": ("tirol", "tyrol"),
    "AT-8": ("vorarlberg", "vlbg"),
    "AT-9": ("wien", "vienna", "viennese"),
    # --- Deutschland: Bundesländer (die Stadtstaaten zugleich Stadt) ---
    "DE-BW": ("baden württemberg", "württemberg"),
    "DE-BY": ("bayern", "bayerisch", "bayrisch", "bayer", "bavaria", "bavarian"),
    "DE-BE": ("berlin",),
    "DE-BB": ("brandenburg",),
    "DE-HB": ("bremen", "bremer"),
    "DE-HH": ("hamburg",),
    "DE-HE": ("hessen", "hessisch", "hesse"),
    "DE-MV": ("mecklenburg vorpommern", "mecklenburg"),
    "DE-NI": ("niedersachsen", "niedersächsisch", "lower saxony"),
    "DE-NW": ("nordrhein westfalen", "nrw", "north rhine westphalia"),
    "DE-RP": ("rheinland pfalz", "rhineland palatinate"),
    "DE-SL": ("saarland", "saarländisch", "saarländer"),
    "DE-SN": ("sachsen", "sächsisch", "saxony"),
    "DE-ST": ("sachsen anhalt", "saxony anhalt"),
    "DE-SH": ("schleswig holstein",),
    "DE-TH": ("thüringen", "thuringia"),
}

# Orte ohne eigenen Code: der erste Name ist der Schlüssel, der Rest sind
# andere Namen DESSELBEN Orts.
_STAEDTE: tuple[tuple[str, ...], ...] = (
    # Österreich
    ("graz",), ("linz",), ("innsbruck",), ("klagenfurt",), ("villach",),
    ("wels",), ("st. pölten", "st pölten", "st.pölten", "sankt pölten"),
    ("dornbirn",), ("wiener neustadt",), ("steyr",), ("feldkirch",),
    ("bregenz",), ("leonding",), ("klosterneuburg",), ("traun",), ("krems",),
    ("amstetten",), ("kapfenberg",), ("mödling",), ("hallein",),
    ("kufstein",), ("traiskirchen",), ("schwechat",), ("braunau",),
    ("eisenstadt",), ("leoben",), ("lustenau",), ("hallstatt",),
    # Deutschland
    ("münchen", "munchen", "munich"), ("köln", "cologne"), ("frankfurt",),
    ("stuttgart",), ("düsseldorf", "dusseldorf"), ("leipzig",),
    ("dortmund",), ("dresden",), ("hannover", "hanover"),
    ("nürnberg", "nuremberg"), ("duisburg",), ("bochum",), ("wuppertal",),
    ("bielefeld",), ("bonn",), ("mannheim",), ("karlsruhe",), ("augsburg",),
    ("wiesbaden",), ("kiel",), ("mainz",), ("chemnitz",), ("magdeburg",),
    ("freiburg",), ("erfurt",), ("rostock",), ("potsdam",),
    ("saarbrücken",), ("kassel",), ("heidelberg",), ("regensburg",),
    # Schweiz: Städte und Kantone
    ("zürich", "zürcher", "zurich"), ("basel", "basler"), ("bern",),
    ("genf", "geneva"), ("lausanne",), ("luzern", "lucerne"),
    ("st. gallen", "st gallen", "st.gallen", "sankt gallen"),
    ("winterthur",), ("tessin", "ticino"), ("wallis",), ("graubünden",),
    ("aargau",), ("thurgau",), ("waadt",),
    # Europa
    ("london",), ("paris",), ("marseille",), ("strassburg", "strasbourg"),
    ("madrid",), ("barcelona",), ("rom", "römer", "rome"),
    ("mailand", "milan", "milano"), ("neapel", "naples"),
    ("venedig", "venice"), ("bozen",), ("triest", "trieste"),
    ("warschau", "warsaw"), ("prag", "prague"), ("brünn", "brno"),
    ("budapest",), ("bratislava", "pressburg"), ("brüssel", "brussels"),
    ("amsterdam",), ("rotterdam",), ("den haag", "the hague"),
    ("kopenhagen", "copenhagen"), ("stockholm",), ("malmö",), ("oslo",),
    ("helsinki",), ("reykjavik",), ("dublin",), ("lissabon", "lisbon"),
    ("athen", "athens"), ("bukarest", "bucharest"),
    ("belgrad", "belgrade"), ("zagreb",), ("laibach", "ljubljana"),
    ("sarajevo",), ("tirana",), ("istanbul",), ("ankara",),
    ("moskau", "moscow"), ("kiew", "kyjiw", "kyiv", "kiev"), ("minsk",),
    ("tschernobyl", "chernobyl"), ("riga",), ("tallinn",), ("vilnius",),
    # Welt
    ("new york",), ("washington",), ("los angeles",), ("san francisco",),
    ("chicago",), ("peking", "beijing"), ("shanghai",), ("tokio", "tokyo"),
    ("fukushima",), ("jerusalem",), ("tel aviv",), ("teheran", "tehran"),
    ("kabul",), ("damaskus", "damascus"), ("bagdad", "baghdad"),
    ("kairo", "cairo"), ("dubai",), ("delhi",), ("mumbai",), ("sydney",),
    ("toronto",),
)

# Enthält einen Ortsnamen, meint aber keinen Ort. Im Korpus gemessen: „die
# 100.000 US-Dollar-Marke" gegen „die 100.000-Dollar-Marke" (cos 0,996).
_KEIN_ORT = ("us dollar",)

# Personenbezeichnungen auf „-e" (Russe, Russin, Russinnen). Sie brauchen
# ihre Endung: der nackte Stamm „russ" wäre auch der Ruß.
_PERSON_AUF_E = frozenset({
    "afghane", "asiate", "brite", "bulgare", "daene", "este", "finne",
    "franzose", "grieche", "ire", "kosovare", "kroate", "kurde", "lette",
    "libanese", "pole", "portugiese", "rumaene", "russe", "schotte", "serbe",
    "slowake", "slowene", "tscheche", "tschetschene", "tuerke",
})

_WEIT = r"weit(?:e[mnrs]?)?"                       # „österreichweit"
_ENDUNG = (r"(?:s|n|e[mnrs]?|er[ns]|(?:er)?in(?:nen)?|" + _WEIT + r")?")
# Kürzel bekommen keine Personen-Endung: „eu" + „er" wäre das Wort „euer".
_ENDUNG_KURZ = r"(?:s|" + _WEIT + r")?"


def _muster(name: str) -> str:
    """Muster für einen normalisierten Namen, ohne die Wortgrenzen."""
    if name in _PERSON_AUF_E:
        return re.escape(name[:-1]) + r"(?:e[nrs]?|in(?:nen)?)"
    if len(name) <= 3:
        return re.escape(name) + _ENDUNG_KURZ
    return r"\s+".join(_wortmuster(w) for w in name.split(" ")) + _ENDUNG


@lru_cache(maxsize=1)
def _verzeichnis() -> dict[str, tuple[re.Pattern[str], tuple[str, ...]]]:
    """Je Wortanfang (zwei Zeichen) ein Muster und der Schlüssel je Gruppe.

    Längste Namen zuerst, damit „Wiener Neustadt" nicht als „Wien" und
    „Sachsen-Anhalt" nicht als „Sachsen" endet. Die Aufteilung nach
    Wortanfang ist nur Tempo: ein einziges Muster über alle rund 1.150 Namen
    brauchte 2,4 ms je Claim, und der Cache läuft in der Event-Loop.
    """
    von: dict[str, str] = {}
    for iso, namen in ALIASSE.items():
        for n in namen:
            von.setdefault(normalisiere(n), iso)
    for schluessel, namen in _ZUSATZ.items():
        for n in namen:
            von[normalisiere(n)] = schluessel
    for namen in _STAEDTE:
        for n in namen:
            von[normalisiere(n)] = normalisiere(namen[0])
    von.update({normalisiere(n): "" for n in _KEIN_ORT})
    fach: dict[str, list[tuple[str, str]]] = {}
    for n, k in sorted(von.items(), key=lambda p: (-len(p[0]), p[0])):
        fach.setdefault(n[:2], []).append((n, k))
    return {
        anfang: (re.compile("(?:" + "|".join(f"({_muster(n)})" for n, _ in paare)
                            + r")(?![a-z])"),
                 tuple(k for _, k in paare))
        for anfang, paare in fach.items()
    }


_WORTANFANG = re.compile(r"(?<![a-z0-9])[a-z]")


def orte(text: str) -> tuple[str, ...]:
    """Schlüssel der genannten Orte in Satzreihenfolge, jeder einmal.

    Leer, wenn keiner genannt ist.
    """
    if not text:
        return ()
    verzeichnis = _verzeichnis()
    # ``__wrapped__``: ``normalisiere`` merkt sich seine Eingaben ohne
    # Ablauf. Ein Claim darf laut Datenschutzerklärung höchstens 30 Minuten
    # im Arbeitsspeicher bleiben, also geht er am Zwischenspeicher vorbei.
    # Aus demselben Grund hat auch diese Funktion keinen.
    heu = normalisiere.__wrapped__(text)
    gefunden: dict[str, None] = {}      # dict statt set: behält die Reihenfolge
    pos = 0
    while wort := _WORTANFANG.search(heu, pos):
        pos = wort.end()
        eintrag = verzeichnis.get(heu[wort.start():wort.start() + 2])
        if eintrag is None:
            continue
        muster, schluessel = eintrag
        fund = muster.match(heu, wort.start())
        if fund:
            gefunden.setdefault(schluessel[fund.lastindex - 1])
            pos = fund.end()     # Fundstelle verbraucht, siehe _laender Regel 3
    gefunden.pop("", None)
    return tuple(gefunden)
