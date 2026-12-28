"""Enthalten zwei Claims dieselben Inhaltswörter? Für den semantischen Cache.

Anlass, live auf Prod am 27. und 28.12.2026: „im November 2021 beschlossen"
bekam das ``true`` von „im Dezember 2021 beschlossen", und „nur noch in
Ausnahmefällen" das ``false`` von „uneingeschränkt". Das Embedding trennt
solche Sätze nicht (cos 0,93 bis 0,98).

WARUM KEINE LISTE GEFÄHRLICHER WÖRTER
-------------------------------------
Gemessen am 28.12.2026: Eine Liste für Datum und Einschränkung sperrte alle
bekannten Fälle, aber nur 8 von 33 Paaren mit frisch gesammelten Wörtern
(„notfalls", „gebietsweise", „bei Bedarf" …). Darum steht hier, was HARMLOS
ist. Jedes andere Wort, das nur ein Claim enthält, sperrt.

DER PREIS
---------
Umformulierungen mit anderen Wörtern treffen nicht mehr, sie laufen normal
durch die Pipeline. Es treffen weiter: andere Satzzeichen, Frage statt
Aussage, andere Wortstellung, Artikel, Mehrzahl.

GRENZE: Die Reihenfolge zählt hier nicht. „Putin hat Selenskyj beleidigt" und
die Umkehrung haben dieselben Wörter. Vertauschte Orte, Gruppen und Vergleiche
fängt ``verdict_cache._polarity_mismatch``.
Artikel und Mehrzahl trennen auch nicht: „Ein Politiker ist korrupt" bekommt
die Antwort zu „Die Politiker sind korrupt".
"""

from __future__ import annotations

import re

from services._schreibweise import normalisiere

# Nur Wörter, deren Fehlen nichts an der Behauptung ändert. Bewusst nicht
# dabei: „für" und „von" (Geld von der EU, Geld für die EU), „wird" (ist
# beschlossen, wird beschlossen), „an", „noch" und „schon", „wie" (wie hoch).
_FUELLWOERTER = frozenset("""
    der die das den dem des ein eine einen einem einer eines
    ist sind hat haben es und in im am bei beim
    stimmt dass ob man denn doch wohl eh ja so auch wirklich echt eigentlich
    the a is are do does it that and
""".split())

_ZEICHEN = str.maketrans({"%": " prozent ", "€": " euro ", "$": " dollar ",
                          "<": " unter ", ">": " ueber "})
_MINUS = re.compile(r"(?<!\w)[-\u2212\u2013](?=\d)")
_TAUSENDER = re.compile(r"(?<=\d)\.(?=\d{3}(?!\d))")
_WORT = re.compile(r"\d+(?:[.,]\d+)*|[^\W\d_]\w*")


def _stamm(wort: str) -> str:
    """Ohne Endung, wenn mindestens vier Buchstaben bleiben.

    „-er" bleibt stehen: „wenig" und „weniger" sind zwei Aussagen. Nach
    einem t bleibt jede Endung stehen: „senkt" und „senkte", „erst" und
    „erste". Das trennt auch „Staat" und „Staaten", was nur eine Prüfung
    kostet."""
    for endung in ("en", "em", "es", "e", "n", "s"):
        rest = wort[:-len(endung)]
        if wort.endswith(endung) and len(rest) >= 4 and rest[-1] != "t":
            return rest
    return wort


def inhaltswoerter(text: str) -> frozenset[str]:
    # ``__wrapped__``: ``normalisiere`` merkt sich Eingaben ohne Ablauf. Ein
    # Claim darf laut Datenschutzerklärung höchstens 30 Minuten im
    # Arbeitsspeicher bleiben (siehe ``_menge_gruppe._normal``).
    heu = normalisiere.__wrapped__(
        _MINUS.sub(" minus ", text or "").translate(_ZEICHEN))
    return frozenset(_stamm(w) for w in _WORT.findall(_TAUSENDER.sub("", heu))
                     if w not in _FUELLWOERTER)


def andere_woerter(a: str, b: str) -> bool:
    return inhaltswoerter(a) != inhaltswoerter(b)
