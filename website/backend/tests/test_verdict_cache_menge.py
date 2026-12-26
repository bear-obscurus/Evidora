"""Der semantische Cache liefert keine Antwort zu einer anderen Menge,
Gruppe oder Zahl.

Live auf Prod, 26.12.2026 (Stand d64774d):

    08:31 UTC  „… sitzt die Mehrheit der Kinder mit Förderbedarf …"
      -> wörtlich die Antwort auf „… fast die Hälfte der Kinder …" (cos 0,947)
    08:56 UTC  „In der Mittelschule … ein Drittel der Kinder …"
      -> dieselbe Antwort zur Volksschule (cos 0,961)

Bei 46,6 % ist „fast die Hälfte" richtig und „die Mehrheit" falsch. Wird im
selben Satz nur die Angabe getauscht, kamen 35 % der Mengen- und 48 % der
Gruppen-Paare durch (Zahlen und Methode im PR).

Die Paare laufen über ``_polarity_mismatch`` und ``get``, nicht über das neue
Modul. So sind sie gegen den alten Code rot, weil er falsch antwortet, und
nicht, weil ein Import fehlt.

Modellfrei: Die Embeddings der End-to-End-Tests sind gesetzt.
"""

import pytest

from services import verdict_cache as vc
from services.verdict_cache import _polarity_mismatch

VOLKSSCHULE = ("In der Volksschule lernt in Österreich fast die Hälfte der Kinder "
               "mit Förderbedarf in einer Sonderschule")
MEHRHEIT = ("In Österreichs Volksschulen sitzt die Mehrheit der Kinder mit "
            "Förderbedarf in einer Sonderschule")
MITTELSCHULE = ("In der Mittelschule besucht in Österreich ein Drittel der Kinder "
                "mit Förderbedarf eine Sonderschule")


def _sperrt(a, b):
    assert _polarity_mismatch(a, b) is True, (a, b)
    assert _polarity_mismatch(b, a) is True, "nicht symmetrisch"
    # Im Speicher steht der Claim kleingeschrieben.
    assert _polarity_mismatch(a, b.lower()) is True


# --- Andere Menge: muss sperren --------------------------------------------

@pytest.mark.parametrize("a,b", [
    (MEHRHEIT, VOLKSSCHULE),
    ("Die Hälfte der Kinder lebt in Armut", "Mehr als die Hälfte der Kinder lebt in Armut"),
    ("Rund die Hälfte der Haushalte heizt mit Gas", "Ein Viertel der Haushalte heizt mit Gas"),
    ("Ein Drittel der Frauen erlebt Gewalt", "Zwei Drittel der Frauen erleben Gewalt"),
    ("Drei Viertel der Betriebe suchen Personal", "Ein Viertel der Betriebe sucht Personal"),
    ("Jeder dritte Österreicher raucht", "Jeder zehnte Österreicher raucht"),
    ("Jedes 5. Kind ist arm", "Jedes 10. Kind ist arm"),
    # Eine Ausnahme widerlegt „alle", nicht „fast alle"
    ("Alle Impfstoffe enthalten Aluminium", "Fast alle Impfstoffe enthalten Aluminium"),
    ("Die meisten Flüchtlinge kommen aus Syrien", "Alle Flüchtlinge kommen aus Syrien"),
    ("In Norwegen fahren keine Autos elektrisch", "In Norwegen fahren kaum Autos elektrisch"),
    ("Viele Lehrkräfte wollen aufhören", "Nur wenige Lehrkräfte wollen aufhören"),
    ("Viele Lehrkräfte wollen aufhören", "Die Mehrheit der Lehrkräfte will aufhören"),
    # Faktoren
    ("In Wien leben doppelt so viele Hunde wie Katzen",
     "In Wien leben dreimal so viele Hunde wie Katzen"),
    ("Männer begehen gleich viele Straftaten wie Frauen",
     "Männer begehen doppelt so viele Straftaten wie Frauen"),
    # Anteil bei gleicher Jahreszahl, Wort gegen Ziffer
    ("2024 waren 30 Prozent der Schüler arm", "2024 waren 60 Prozent der Schüler arm"),
    ("Die Hälfte der Ehen wird geschieden", "40 Prozent der Ehen werden geschieden"),
    # Dieselben Angaben, vertauscht zugeordnet
    ("30 Prozent der Männer und 20 Prozent der Frauen rauchen",
     "20 Prozent der Männer und 30 Prozent der Frauen rauchen"),
    ("Half of women work part-time", "Most women work part-time"),
    ("One in three women work part-time", "One in five women work part-time"),
])
def test_andere_menge_sperrt(a, b):
    _sperrt(a, b)


# --- Andere Gruppe: muss sperren -------------------------------------------

@pytest.mark.parametrize("a,b", [
    (MITTELSCHULE, VOLKSSCHULE),
    ("In der Volksschule fehlen Lehrkräfte", "In der Oberstufe fehlen Lehrkräfte"),
    ("Volksschüler lesen schlechter", "Mittelschüler lesen schlechter"),
    ("Sonderschulen kosten viel Geld", "Regelschulen kosten viel Geld"),
    ("Frauen erkranken häufiger an Osteoporose", "Männer erkranken häufiger an Osteoporose"),
    ("Mädchen bekommen seltener Taschengeld", "Buben bekommen seltener Taschengeld"),
    ("Mütter bekommen zu wenig Karenzgeld", "Väter bekommen zu wenig Karenzgeld"),
    ("Kinder brauchen mehr Vitamin D", "Erwachsene brauchen mehr Vitamin D"),
    ("Jugendliche trinken zu viel", "Pensionisten trinken zu viel"),
    ("Asylwerber dürfen nicht arbeiten", "Asylberechtigte dürfen nicht arbeiten"),
    ("Flüchtlinge zahlen keine Steuern", "Migranten zahlen keine Steuern"),
    ("Angestellte haben sechs Wochen Urlaub", "Beamte haben sechs Wochen Urlaub"),
    ("Geimpfte landen öfter im Spital", "Ungeimpfte landen öfter im Spital"),
    ("Raucher zahlen höhere Prämien", "Nichtraucher zahlen höhere Prämien"),
    ("Lehrer sind überlastet", "Schüler sind überlastet"),
    # Vertauschte Rollen
    ("Kinder stecken Erwachsene an", "Erwachsene stecken Kinder an"),
    ("Schüler mobben Lehrer", "Lehrer mobben Schüler"),
    ("Frauen werden öfter von Männern getötet", "Männer werden öfter von Frauen getötet"),
])
def test_andere_gruppe_sperrt(a, b):
    _sperrt(a, b)


# --- Andere Zahl trotz gemeinsamer Zahl: muss sperren -----------------------

@pytest.mark.parametrize("a,b", [
    ("2024 wurden in Österreich 40 Frauen ermordet",
     "2024 wurden in Österreich 80 Frauen ermordet"),
    ("2024 starben 351 Menschen im Verkehr", "2014 starben 351 Menschen im Verkehr"),
    ("2025 kostet das Klimaticket 1.179 Euro", "2025 kostet das Klimaticket 1.400 Euro"),
    # Der Test-Zusatz mit gemeinsamer Zahl verdeckte den Unterschied
    ("Die Schulpflicht dauert bis 15 (QA-20260728)",
     "Die Schulpflicht dauert bis 18 (QA-20260728)"),
])
def test_andere_zahl_sperrt_trotz_gemeinsamer_zahl(a, b):
    _sperrt(a, b)


# --- Dasselbe in anderen Worten: muss weiter treffen -----------------------

@pytest.mark.parametrize("a,b", [
    # Gleiche Menge, anderes Wort
    ("Die Mehrheit der Österreicher ist dagegen", "Die meisten Österreicher sind dagegen"),
    ("Mehr als die Hälfte der Haushalte heizt mit Gas",
     "Die Mehrheit der Haushalte heizt mit Gas"),
    ("Jede dritte Frau erlebt Gewalt", "Ein Drittel der Frauen erlebt Gewalt"),
    ("Jede zweite Ehe wird geschieden", "50 % der Ehen werden geschieden"),
    ("Neun von zehn Ärzten empfehlen das", "90 Prozent der Ärzte empfehlen das"),
    ("Wir nutzen nur 10 Prozent unseres Gehirns",
     "Wir nutzen nur zehn Prozent unseres Gehirns"),
    ("Rund ein Drittel der Lebensmittel landet im Müll",
     "Etwa ein Drittel der Lebensmittel landet im Müll"),
    ("Fast alle Kinder haben ein Handy", "Beinahe alle Kinder haben ein Handy"),
    ("Most adults are overweight", "The majority of adults are overweight"),
    # Gleiche Gruppe, anderes Wort
    ("Kinder in der Volksschule lesen schlechter", "Volksschüler lesen schlechter"),
    ("Volksschüler lesen schlechter", "Grundschüler lesen schlechter"),
    ("Buben sind lauter", "Burschen sind lauter"),
    ("Pensionisten zahlen zu viel", "Rentner zahlen zu viel"),
    ("Jugendliche trinken zu viel", "Junge Menschen trinken zu viel"),
    ("Schüler mit Förderbedarf lernen dort besser",
     "Kinder mit Förderbedarf lernen dort besser"),
    # Umgestellt: Zwischen Person und Schule ist die Reihenfolge nur Satzbau
    ("Fast die Hälfte der Kinder mit Förderbedarf besucht eine Sonderschule",
     "Eine Sonderschule besucht fast die Hälfte der Kinder mit Förderbedarf"),
    # Gleiche Zahl, andere Schreibweise
    ("Seit 2015 kamen 100.000 Menschen", "Seit 2015 kamen 100000 Menschen"),
    ("2023 stiegen die Mieten um 8 Prozent", "2023 stiegen die Mieten um 8 %"),
    # Verneint ist keine Menge: „kein" gegen „nicht" bleibt ein Treffer
    ("Spinat ist kein guter Eisenlieferant", "Spinat ist nicht eisenreich"),
    # Kein Anteil, obwohl „Prozent" hinter einer Zahl steht
    ("wehrpflicht volksbefragung 2013 prozent", "volksbefragung 2013 wehrpflicht"),
])
def test_gleiche_aussage_trifft_weiter(a, b):
    assert _polarity_mismatch(a, b) is False, (a, b)
    assert _polarity_mismatch(b, a.lower()) is False


@pytest.mark.parametrize("a,b", [
    ("Das EU-Parlament sitzt in Brüssel",
     "Mein Lehrer hat gesagt, das EU-Parlament sitzt in Brüssel"),
    ("Mammographie unter 50 wird nicht empfohlen",
     "Mammographie wird Frauen unter 50 nicht empfohlen"),
    # Der bewusste Preis: Das ist nicht dieselbe Behauptung.
    ("Frauen arbeiten in Teilzeit", "Alle Frauen arbeiten in Teilzeit"),
    ("Die Arbeitslosigkeit sinkt", "Die Arbeitslosigkeit sinkt 2024"),
])
def test_nur_eine_seite_nennt_etwas_trifft_weiter(a, b):
    """Einseitig genannt sperrt nicht. Mitzusperren kostete im Testkorpus 29
    statt 4 unnötige Sperren von 761 Treffern (gemessen am 26.12.2026)."""
    assert _polarity_mismatch(a, b) is False
    assert _polarity_mismatch(b, a) is False


# --- Durch den echten Cache ------------------------------------------------

def _antwort(text, verdict="true"):
    return {"verdict": verdict, "confidence": 0.85, "summary": text}


@pytest.fixture
def cache(monkeypatch):
    np = pytest.importorskip("numpy")
    fest = np.ones(8, dtype=float) / np.sqrt(8)
    monkeypatch.setattr(vc, "_embed", lambda _t: fest)
    vc.clear()
    yield vc
    vc.clear()


@pytest.mark.parametrize("claim", [MEHRHEIT, MITTELSCHULE])
def test_prod_faelle_bekommen_nicht_die_antwort_zur_volksschule(cache, claim):
    cache.put(VOLKSSCHULE, _antwort("46,6 % der Kinder …"))
    assert cache.get(claim) is None
    treffer = cache.get("Lernt in der Volksschule in Österreich fast die Hälfte der "
                        "Kinder mit Förderbedarf in einer Sonderschule?")
    assert treffer is not None and treffer["_cache_hit"]["type"] == "semantic"


def _richtung(np, cosinus):
    """Einheitsvektor mit dem gewünschten Cosinus zu (1, 0)."""
    return np.array([cosinus, np.sqrt(1 - cosinus ** 2)])


@pytest.fixture
def cache_mit_cosinus(monkeypatch):
    np = pytest.importorskip("numpy")
    werte = {}
    monkeypatch.setattr(vc, "_embed", lambda t: _richtung(np, werte.get(t, 1.0)))
    vc.clear()
    yield vc, werte
    vc.clear()


def test_gesperrter_naechster_eintrag_verdeckt_den_richtigen_nicht(cache_mit_cosinus):
    """Der ähnlichste Eintrag ist gesperrt, der zweitähnlichste passt."""
    cache, werte = cache_mit_cosinus
    fremd, richtig = "Die Mehrheit der Kinder ist arm", "Die Hälfte der Kinder ist arm"
    werte.update({fremd: 0.99, richtig: 0.95})
    cache.put(fremd, _antwort("fremd"))
    cache.put(richtig, _antwort("richtig"))
    treffer = cache.get("Ist die Hälfte der Kinder arm?")
    assert treffer is not None and treffer["summary"] == "richtig"


def test_regeln_laufen_nur_ueber_der_schwelle(cache_mit_cosinus, monkeypatch):
    """Die Regeln kosten je Claim ein Vielfaches des Skalarprodukts, und
    ``get`` läuft in der Event-Loop: bei 500 Einträgen 25 ms statt 0,2 ms."""
    cache, werte = cache_mit_cosinus
    for i in range(20):
        werte[f"Ganz anderes Thema {i}"] = 0.5
        cache.put(f"Ganz anderes Thema {i}", _antwort("x"))
    werte["Knapp darunter"] = 0.919
    cache.put("Knapp darunter", _antwort("x"))
    werte["Spinat enthält Eisen"] = 0.93
    cache.put("Spinat enthält Eisen", _antwort("ja"))
    gefragt = []
    monkeypatch.setattr(vc, "_polarity_mismatch",
                        lambda a, b: gefragt.append(b) or False)
    treffer = cache.get("Enthält Spinat Eisen?")
    assert treffer is not None and treffer["summary"] == "ja"
    assert gefragt == ["spinat enthält eisen"]


# --- Die Bausteine ----------------------------------------------------------

@pytest.mark.parametrize("text,erwartet", [
    ("fast die Hälfte", (("knapp", 50.0),)),
    ("rund die Hälfte", (("", 50.0),)),
    ("über die Hälfte", (("min", 50.0),)),
    ("dreiviertel der Seen", (("", 75.0),)),
    ("knapp zwei Drittel", (("knapp", 66.0),)),
    ("fast 33,7 % der Kinder", (("knapp", 33.7),)),
    ("mehr als doppelt so hoch", (("min", "x2"),)),
    ("3-mal so viele", (("", "x3"),)),
    ("unter allen Ländern", (("", 100.0),)),
    ("at most 5 percent", (("max", 5.0),)),
    ("a third of children", (("", 33.0),)),
    # keine Mengen
    ("am meisten Bier", ()),
    ("Austria has the most doctors", ()),
    ("vor allem im Winter", ()),
    ("alle 5 Jahre", ()),
    ("jeden Tag", ()),
    ("auf jeden Fall", ()),
    ("Der Mühlviertler Speck", ()),
    ("", ()),
])
def test_mengen(text, erwartet):
    from services._menge_gruppe import mengen
    assert mengen(text) == erwartet


@pytest.mark.parametrize("text,erwartet", [
    ("2024 waren 30 Prozent von 1.000 Kindern arm", {2024.0, 1000.0}),
    ("4,6 Kilo", {4.6}),
    ("1,000,000 people", {1000000.0}),
    ("jedes 5. Kind", set()),
    ("", set()),
])
def test_zahlen_ohne_mengenangaben(text, erwartet):
    from services._menge_gruppe import zahlen
    assert zahlen(text) == erwartet


@pytest.mark.parametrize("text,erwartet", [
    ("Volksschulkinder und Lehrkräfte",
     {"schulstufe": ("VOLKSSCHULE",), "person": ("LEHRKRAEFTE",)}),
    ("Nicht-Raucher", {"person": ("NICHTRAUCHER",)}),
    ("Jungen und Mädchen", {"person": ("BUBEN", "MAEDCHEN")}),
    ("die jungen Leute", {"person": ("JUGENDLICHE",)}),
    ("Sekundarstufe II", {"schulstufe": ("OBERSTUFE",)}),
    ("Sekundarstufe I", {"schulstufe": ("UNTERSTUFE",)}),
    ("Kindergarten", {"schulstufe": ("KINDERGARTEN",)}),
    # keine Gruppen
    ("Beim Elternabend", {}),
    ("Wie man sich bettet, so liegt man", {}),
    ("Der Arm tut weh", {}),
    ("Hat Spinat viel Eisen?", {}),
])
def test_gruppen(text, erwartet):
    from services._menge_gruppe import gruppen
    assert gruppen(text) == erwartet


def test_tabellen_stehen_in_der_vergleichs_schreibweise():
    """Verglichen wird normalisierter Text. Ein „ü" in einer Tabelle träfe nie,
    und niemand sähe es."""
    from services import _menge_gruppe as mg
    from services._schreibweise import normalisiere
    woerter = [*mg._ZAHLWORT, *mg._BRUCH, *mg._JEDER_N, *mg._ZUSATZ, *mg._UNBESTIMMT]
    muster = [m.pattern for _, m in mg._MUSTER] + [mg._GRUPPE.pattern]
    assert [w for w in woerter if normalisiere(w) != w] == []
    assert [z for m in muster for z in m if z in "äöüßÄÖÜ"] == []


def test_claim_bleibt_nicht_im_speicher_haengen():
    """Datenschutzerklärung: Claims höchstens 30 Minuten im Arbeitsspeicher.
    ``normalisiere`` merkt sich Eingaben ohne Ablauf, und auch das Modul
    selbst darf keinen Zwischenspeicher haben."""
    from services import _menge_gruppe as mg
    from services._schreibweise import normalisiere
    vorher = normalisiere.cache_info()
    a = "Ein ganz bestimmter Claim über die Hälfte der Frauen, den niemand stellt"
    mg.andere_menge(a, a), mg.andere_gruppe(a, a), mg.andere_zahl(a, a)
    assert normalisiere.cache_info() == vorher
    assert [n for n, f in vars(mg).items()
            if hasattr(f, "cache_info") and n != "normalisiere"] == []
