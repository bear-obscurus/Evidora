"""Dieselben Inhaltswörter in derselben Reihenfolge? Für den semantischen Cache.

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

WARUM DIE REIHENFOLGE ZÄHLT
---------------------------
„Die Österreicher vertrauen der EU mehr als der Regierung" und die Umkehrung
haben dieselben Wörter und liegen bei cos 0,98. Von zwölf Paaren wie „Stress
verursacht Schlafmangel" trafen acht ohne diese Prüfung. Nur das Verb einer
Frage darf vorne stehen: „Enthält Spinat Eisen?" fragt „Spinat enthält Eisen".

DER PREIS
---------
Umformulierungen mit anderen Wörtern und umgestellte Sätze treffen nicht mehr,
sie laufen normal durch die Pipeline. Es treffen weiter: andere Satzzeichen,
Frage statt Aussage, Artikel, Mehrzahl.

GRENZE: Rollen, die nur der Artikel zeigt, trennt das nicht („Der Hund beißt
den Mann", „Den Hund beißt der Mann"). Artikel und Mehrzahl trennen auch sonst
nicht: „Ein Politiker ist korrupt" bekommt die Antwort zu „Die Politiker sind
korrupt".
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

# Steht eines davon im Satz, ist das erste Inhaltswort einer Frage nicht ihr
# Verb: „Hat Putin Selenskyj beleidigt?"
_HILFSVERBEN = frozenset("ist sind hat haben is are do does".split())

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


def _woerter(text: str) -> list[str]:
    # ``__wrapped__``: ``normalisiere`` merkt sich Eingaben ohne Ablauf. Ein
    # Claim darf laut Datenschutzerklärung höchstens 30 Minuten im
    # Arbeitsspeicher bleiben (siehe ``_menge_gruppe._normal``).
    heu = normalisiere.__wrapped__(
        _MINUS.sub(" minus ", text or "").translate(_ZEICHEN))
    return _WORT.findall(_TAUSENDER.sub("", heu))


def _inhalt(woerter: list[str]) -> list[str]:
    return [_stamm(w) for w in woerter if w not in _FUELLWOERTER]


def inhaltswoerter(text: str) -> list[str]:
    """In der Reihenfolge des Satzes."""
    return _inhalt(_woerter(text))


def _fragt_nach(frage: str, wf: list[str], wa: list[str]) -> bool:
    """Ist ``frage`` (Wörter ``wf``) der Satz ``wa``, nur mit dem Verb vorne?"""
    if len(wf) < 2 or not frage.rstrip().endswith("?"):
        return False
    if wf[0] in _FUELLWOERTER or _HILFSVERBEN & {*wf, *wa}:
        return False
    verb, *rest = _inhalt(wf)
    ohne_verb = _inhalt(wa)
    if verb not in ohne_verb:
        return False
    ohne_verb.remove(verb)
    return rest == ohne_verb


def andere_aussage(a: str, b: str) -> bool:
    """Andere Inhaltswörter oder dieselben in anderer Reihenfolge."""
    wa, wb = _woerter(a), _woerter(b)
    return (_inhalt(wa) != _inhalt(wb)
            and not _fragt_nach(a, wa, wb) and not _fragt_nach(b, wb, wa))
