"""„Die meisten X tun Y": Bejaht die Begründung denselben Satz?

Anlass (27.12.2026, Nachspiel aller archivierten Antworten). Behauptung „Die
meisten Kinder mit Förderbedarf besuchen in Österreich die AHS-Unterstufe",
Begründung „Die meisten Kinder mit Förderbedarf besuchen also nicht die
AHS-Unterstufe". Das Modell gab richtig ``false``, und Pattern A in
``verdict_postprocess`` machte ``true`` daraus. Es genügte, dass „die meisten"
in beiden Texten steht.

WARUM DIE TRÄGER-PRÜFUNG VON #373/#374 DAS NICHT SAH
----------------------------------------------------
Sie fragt, WEM ein Superlativ gehört: „Die Krone hat die meisten Inserate".
Hier ist „die meisten X" selbst der Satzgegenstand, und der Träger stimmt
immer. Falsch ist die Aussage dahinter: „wohnen zur Miete" gegen „wohnen im
Eigentum".

DIE REGEL
---------
Bestätigt wird nur, wenn EIN Teilsatz der Begründung „die meisten" enthält und

  1. alle Inhaltswörter der Behauptung,
  2. dieselbe Gruppe meint („die meisten Wiener" ist nicht „die meisten
     Österreicher", „die meisten jungen Leute" nicht „die meisten Leute"),
  3. dieselben Wörter trägt, die eine Aussage kippen oder einschränken
     (nicht, nur, kaum, wollen, gegen ...),
  4. nicht bloß wiedergibt, was jemand behauptet.

Sonst schweigt Pattern A, und das Urteil des Modells bleibt stehen. Das kostet
richtige Korrekturen bei anderer Wortwahl („besitzen ein Eigenheim" statt
„wohnen im Eigentum"). Ein falsches ``true`` ist der teurere Fehler.

Rein string-basiert, kein Modell, deterministisch (CI-tauglich).
"""

from __future__ import annotations

import re

from services._orte import orte
from services._satzgrenzen import teile_in_einheiten
from services._schreibweise import normalisiere
from services._umlaut_plural import entumlaute

__all__ = ["meisten_satz_offen"]

# „Der größte Teil der Österreicher" ist dieselbe Aussage in anderen Worten.
_MEISTEN = re.compile(
    r"(?<![A-Za-zÄÖÜäöüß])(?:(?:die|den|der)\s+meisten"
    r"|(?:der|den|dem)\s+größten?\s+(?:Teil|Anteil))(?![A-Za-zÄÖÜäöüß])", re.I)

# Was in der Behauptung vor „die meisten" stehen darf, damit sie Satzgegenstand
# sind: nichts, ein Rahmen, ein Verb („In Österreich wohnen die meisten ...",
# „Stimmt es, dass die meisten ..."). In „Die Krone bekommt die meisten
# Inserate" steht dort ein Träger; das prüft ``_superlativ_gehoert_anderem``.
_VORFELD = re.compile(
    r"\s*(?:(?:dass|ob|weil|denn|und|aber)\s+)?"
    r"(?:(?:in|im|am|an|auf|bei|beim|von|unter|nach|seit|mit|zu|zur|zum|aus)\s+"
    r"(?:(?:der|den|dem|des|die|das|allen)\s+)?(?:[\w-]+\s+){1,2})?"
    r"(?:(?:heute|heutzutage|derzeit|aktuell|mittlerweile|inzwischen|"
    r"angeblich|tatsaechlich|es|\w+weit)\s+)?(?:\w+\s+)?")
# „Weltweit LEBEN die meisten Menschen in ...": Ein Verb in der Mehrzahl kann
# zu ihnen gehören. Dann wird geprüft; durchgelassen nur „Die Krone bekommt".
_MEHRZAHL = re.compile(r"\b(?:[a-z]+en|sind)\b")

_TEILSATZ = re.compile(
    r"[;:,](?!\d)|\s[–—-]\s|\b(?:während|wohingegen|wogegen|aber|jedoch|"
    r"hingegen|sondern)\b", re.I)
# „... im Eigentum und nur 43 % zur Miete": Ab hier geht es um andere.
_ANDERE_MENGE = re.compile(
    r"\s(?=(?:und|oder)\s+(?:nur|lediglich|rund|etwa|ca|knapp|fast|gut|\d|"
    r"ein\w*|wenige\w*|einige|manche|der|die|das)\b)", re.I)
# „... eher im Eigentum als zur Miete"
_VERGLICHEN_MIT = re.compile(
    r"(?<!mehr)(?<!weniger)\s(?=(?:als|statt|anstatt|anstelle)\s)", re.I)
# Klammern und eingeschobene Messwerte: „– rund 52 % –", „, also 52 %,"
_EINSCHUB = re.compile(
    r"\s*\([^)]*\)|\s*[–—,]\s*(?:[a-zäöüß]+\.?\s+){0,3}\d[\d.,]*\s*"
    r"(?:%|Prozent)\s*[–—,](?=\s)")
_ANTEIL = re.compile(
    r"(?:\b(?:mit|zu|rund|etwa|ca\.?|knapp|gut|über|fast)\s+)*"
    r"\d[\d.,]*\s*(?:%|Prozent\b)")
_JAHR = re.compile(r"\b(?:im\s+Jahre?\s+)?(?:19|20)\d\d(?:[/-]\d\d(?:\d\d)?)?\b")

# Wörter ohne eigenen Inhalt. Die Verben des Vorkommens gehören dazu: „Die
# meisten Unfälle passieren / ereignen sich / entfallen auf ...".
_OHNE_INHALT = frozenset(
    "der die das den dem des ein eine einen einem einer eines und oder es sich "
    "sie er ihr ihre ihren ihrem ihrer ihres man ist sind war waren sein bin "
    "hat haben hatte hatten habe wird werden wurde wurden worden geworden "
    "gibt gab dass ob als wie so da dabei damit daher also somit deshalb "
    "auch noch schon ja doch eh halt eben wohl laut in im an am auf bei beim "
    "von vom zu zur zum mit um aus ab bis nach vor ueber unter fuer durch "
    "hier dort heute heutzutage derzeit aktuell mittlerweile inzwischen "
    "tatsaechlich wirklich eigentlich angeblich insgesamt immer meist meisten "
    "meistens groesste groessten teil anteil stimmt wahr jahr jahre "
    "passieren passiert passierten geschehen geschieht geschahen ereignen "
    "ereigneten ereignet entfallen entfielen entfaellt stattfinden".split())
# Diese Wörter müssen in der Begründung ebenso stehen: „kommen AUS Syrien" ist
# nicht „gehen NACH Syrien".
_RICHTUNG = frozenset(
    "ueber unter vor nach aus fuer durch ab bis mehr weniger mindestens "
    "hoechstens".split())
# Diese kippen die Aussage oder schränken sie ein; sie müssen auf beiden
# Seiten dieselben sein.
_KIPPER = {
    art: re.compile(muster) for art, muster in {
        "nicht": r"nicht|kein(?:e[nmrs]?)?|nie|niemals|keineswegs|"
                 r"keinesfalls|weder",
        "nur": r"nur|lediglich|bloss|ausschliesslich|erst",
        "kaum": r"kaum|selten\w*",
        "gegen": r"gegen|ohne|weniger",
        "koennen": r"koenn\w*|kann|duerf\w*|darf",
        "wollen": r"woll\w*|will|moecht\w*|wuensch\w*|hoff\w*|plan(?:en|t)|"
                  r"lieber|gerne?",
        "oder": r"oder|bzw|beziehungsweise",
        "sollen": r"soll\w*|muess\w*|muss\w*|wuerd\w*|waeren?|haetten?|sei|"
                  r"seien",
        "glauben": r"glaub\w*|mein(?:en|t|ten)|denk\w*|fuercht\w*|vermut\w*",
    }.items()}

# Der Satz gibt eine fremde Aussage wieder oder spricht von früher.
_WIEDERGABE = re.compile(
    r"\b(?:behaupt\w*|annahme\w*|angenomm\w*|these|mythos|eindruck\w*|"
    r"vorurteil\w*|irrtum\w*|irrig\w*|geruecht\w*|glaub\w*|meinung\w*|"
    r"angeblich\w*|vermeintlich\w*|entgegen|falsch\w*|widerleg\w*|unbelegt\w*|"
    r"irrefuehr\w*|frueher\w*|einst|damals|ehemals|bis (?:19|20)\d\d|wenn|"
    r"falls)\b")
_NICHT_SO = re.compile(
    r"\s*(?:das|dies\w*)\b.{0,60}\b(?:nicht|falsch|kein\w*|widerleg\w*)\b")

_MENSCHEN = frozenset("menschen personen leute einwohner buerger".split())
# Nach dem Hauptwort beginnt damit eine Beifügung: „Kinder MIT Förderbedarf".
_BEIFUEGUNG = frozenset(
    "der des aller von vom in im mit ohne ueber unter ab bis aus zwischen auf "
    "bei und".split())

# Zwei Wörter sind gleich, wenn nach demselben Stamm nur Endungen EINER Gruppe
# folgen. „Miete/Mieter" und „Schule/Schüler" bleiben so verschieden.
_ENDUNGEN = (
    frozenset(("", "e", "en", "n", "s", "es", "em", "t", "et", "te", "ten",
               "tet", "st")),
    frozenset(("", "s", "es", "er", "ern", "ers")),
    frozenset(("", "n", "s", "in", "innen")),
)


def _norm(text: str) -> str:
    # ``__wrapped__``: am Zwischenspeicher vorbei, wie in ``_orte``. Ein Claim
    # soll nicht länger als nötig im Arbeitsspeicher bleiben.
    text = re.sub(r"(?<=\d)\.(?=\d{3})", "", text)
    return normalisiere.__wrapped__(re.sub(r"\bAT\b", "Österreich", text))


def _woerter(text: str) -> list[str]:
    return re.findall(r"\d+(?:,\d+)?|[a-z]+\d*", _norm(text))


def _inhalt(text: str) -> list[str]:
    return [w for w in _woerter(_JAHR.sub(" ", text))
            if w not in _OHNE_INHALT and w not in _RICHTUNG
            and not any(k.fullmatch(w) for k in _KIPPER.values())]


def _gleich(a: str, b: str) -> bool:
    if a == b:
        return True
    a, b = entumlaute(a), entumlaute(b)
    for n in range(3, min(len(a), len(b)) + 1):
        if a[:n] != b[:n]:
            return False
        if any(a[n:] in g and b[n:] in g for g in _ENDUNGEN):
            return True
    return False


def _steht_in(wort: str, woerter) -> bool:
    return any(_gleich(wort, w) for w in woerter)


def _kipper(text: str) -> set[str]:
    return {art for art, k in _KIPPER.items()
            if any(k.fullmatch(w) for w in _woerter(text))}


def _gruppe(danach: str) -> tuple[list[str], str]:
    """Die Wörter der Gruppe hinter „die meisten" und ihr Hauptwort.

    „jungen Österreicher in Wien wohnen im Eigentum" ->
    (jungen, Österreicher, Wien), Österreicher. Das Ende ist das erste
    kleingeschriebene Wort nach dem Hauptwort, das keine Beifügung einleitet.
    """
    woerter, kopf, offen = [], "", False
    folge = re.findall(r"[\w-]+", danach)
    for nr, wort in enumerate(folge):
        klein = _norm(wort)
        if wort[0].isupper() or wort[0].isdigit():
            if kopf and not offen:
                break
            kopf = kopf or klein
            woerter.append(klein)
            offen = False
        elif klein in _BEIFUEGUNG:
            offen = True
        elif klein in _OHNE_INHALT:
            if kopf and not offen:
                break
        elif kopf and not offen:
            break
        else:
            woerter.append(klein)
            # „Kinder unter drei | einen Kindergarten": Vor einem Artikel ist
            # die Beifügung zu Ende.
            naechstes = _norm(folge[nr + 1]) if nr + 1 < len(folge) else ""
            offen = offen and naechstes not in _BEIFUEGUNG | _OHNE_INHALT
    return woerter, kopf


def _zerlege(claim: str):
    """(davor, Gruppe, Hauptwort, danach) der Behauptung oder ``None``."""
    m = _MEISTEN.search(claim)
    if not m:
        # „Österreicher wohnen meistens zur Miete": dieselbe Aussage; wo die
        # Gruppe endet, ist hier nicht zu sehen.
        return ("", [], "", claim.strip(" .!?")) if re.search(
            r"\bmeistens\b", claim, re.I) else None
    davor = _TEILSATZ.split(claim[:m.start()])[-1]
    danach = claim[m.end():].strip(" .!?")
    if not (_VORFELD.fullmatch(_norm(davor))
            or _MEHRZAHL.search(_norm(davor))):
        return None
    if danach == danach.lower():          # durchgehend kleingeschrieben
        return davor, [], "".join(_woerter(danach)[:1]), danach
    gruppe, kopf = _gruppe(danach)
    if _inhalt(davor) and kopf and _norm(danach).endswith(kopf):
        return None                       # „In Graz leben die meisten Studenten"
    return davor, gruppe, kopf, danach


def _teilsaetze(begruendung: str, mit_als: bool):
    """Jeder Teilsatz der Begründung mit „die meisten", als
    (Teilsatz, Text hinter „die meisten", Text davor, Satz ohne Teilsatz,
    abhängig von dass/ob, Folgesatz)."""
    saetze = [_EINSCHUB.sub(" ", s) for s in teile_in_einheiten(begruendung)]
    for i, satz in enumerate(saetze):
        for m in _MEISTEN.finditer(satz):
            anfang = max([0] + [g.end() for g in _TEILSATZ.finditer(satz)
                                if g.end() <= m.start()])
            vorne = satz[anfang:m.start()]
            if re.search(r"\b(?:und|oder)\s*$", vorne):
                vorne = ""
            hinten = _ANDERE_MENGE.split(_TEILSATZ.split(satz[m.end():])[0])[0]
            if not mit_als:
                hinten = _VERGLICHEN_MIT.split(hinten)[0]
            yield (f"{vorne} meisten {hinten}".strip(" .!?"),
                   hinten.strip(" .!?"),
                   " ".join(saetze[max(0, i - 1):i] + [satz[:m.start()]]),
                   satz[:anfang] + satz[m.end() + len(hinten):],
                   bool(re.match(r"\s*(?:dass|ob)\b", satz[anfang:], re.I)),
                   saetze[i + 1] if i + 1 < len(saetze) else "")


def meisten_satz_offen(claim: str, begruendung: str) -> bool:
    """Lautet die Behauptung „die meisten X tun Y", ohne dass die Begründung
    genau das bejaht? Dann darf der Superlativ nichts bestätigen.

    ``False`` auch für jede Behauptung anderer Form.
    """
    teile = _zerlege(claim or "")
    if teile is None:
        return False
    davor, gruppe, kopf, danach = teile
    inhalt = _inhalt(claim)
    gruppe_inhalt = [w for g in gruppe for w in _inhalt(g)]
    claim_woerter = _woerter(claim)
    richtung = _RICHTUNG & set(claim_woerter)
    schluss = set(_woerter(danach)[-1:])
    claim_orte = set(orte(_norm(claim)))
    # „Die meisten Kinder besuchen IN ÖSTERREICH die AHS": Österreich darf in
    # der Begründung fehlen. „Die meisten Syrer leben in Österreich" sagt
    # gerade das; dort bleibt neben dem Ort höchstens das Verb übrig.
    rahmen = set(orte(_norm(" ".join([davor, *gruppe]))))
    aussage = [w for w in _inhalt(danach)
               if not _steht_in(w, gruppe_inhalt) and orte(w) != ("AUT",)]
    ohne_oesterreich = "AUT" in rahmen or len(aussage) >= 2

    bejaht = False
    for stueck, hinten, vorher, rest, abhaengig, folge in _teilsaetze(
            begruendung or "", "als" in claim_woerter):
        # Dieselbe Gruppe? „die meisten Wiener", „die meisten jungen Leute"
        wer, wer_kopf = _gruppe(_JAHR.sub(" ", _ANTEIL.sub(" ", hinten)))
        if any(not _steht_in(w, inhalt) and w not in _MENSCHEN
               and orte(w) != ("AUT",) for g in wer for w in _woerter(g)):
            continue
        # „Von den Österreichern ..., die meisten wohnen ...": ohne Hauptwort
        verkuerzt = not wer_kopf or bool(gruppe) and any(
            _steht_in(w, inhalt) and not _steht_in(w, gruppe_inhalt)
            for w in wer[:wer.index(wer_kopf)])
        if not (verkuerzt or wer_kopf in _MENSCHEN
                or set(orte(wer_kopf)) & claim_orte
                or any(_steht_in(w, gruppe_inhalt or inhalt)
                       for w in _woerter(wer_kopf))):
            continue

        # Derselbe Ort?
        hier = set(orte(_norm(stueck)))
        erlaubt = {"AUT"} if ohne_oesterreich else set()
        erlaubt |= rahmen & set(orte(_norm(vorher)))
        if claim_orte - hier - erlaubt or hier - claim_orte - (
                set() if claim_orte else {"AUT"}):
            continue

        # Alle Inhaltswörter und Richtungen? Ein Ort im Rahmen ist oben
        # geprüft; „sind Türken" ist nicht „haben türkische Wurzeln".
        da = _inhalt(stueck)
        fehlt = [w for w in inhalt if not _steht_in(w, da)
                 and not set(orte(w)) & (rahmen | {"AUT"})
                 and not (w == kopf and w in _MENSCHEN)]
        if verkuerzt and gruppe:
            schon_genannt = _inhalt(vorher)
            fehlt = [w for w in fehlt if not (_steht_in(w, gruppe_inhalt)
                                              and _steht_in(w, schon_genannt))]
        stueck_woerter = _woerter(stueck)
        if fehlt or richtung - set(stueck_woerter):
            continue
        # „lehnen die Kernkraft ab": Die Vorsilbe steht am Ende.
        if (schluss ^ set(stueck_woerter[-1:])) & (
                _RICHTUNG | {"zu", "an", "auf", "ein", "mit"}):
            continue

        unterschied = _kipper(stueck) ^ _kipper(claim)
        if unterschied == {"nicht"}:
            return True                   # ausdrücklich verneint
        fremd = set(_WIEDERGABE.findall(_norm(f"{rest} {stueck}"))) - set(
            _WIEDERGABE.findall(_norm(claim)))
        if not (unterschied or fremd
                or abhaengig and "nicht" in _kipper(rest)
                or _NICHT_SO.match(_norm(folge))):
            bejaht = True
    return not bejaht
