"""Der semantische Cache liefert keine Antwort zu einem anderen Ort.

Live auf Prod, 25.12.2026, 22:44 UTC (Stand f838dd9):

    „Tschechien hat eine der höchsten Förderschulquoten in Europa."
      -> wörtlich die Antwort zu „Die Slowakei hat eine der höchsten …"

Nachgerechnet mit dem Prod-Embedding: cos 0,926, also über der Schwelle 0,92.
Für den Ort gab es keine Regel. Wird im selben Satz nur der Ort getauscht,
kamen 3,9 % der Länder-, 10,0 % der Städte- und 25,2 % der Bundesland-Paare
durch (Zahlen und Methode im PR).

Die Paare unten laufen über ``_polarity_mismatch`` und ``get``, nicht über
das neue Modul. So sind sie gegen den alten Code rot, weil er falsch
antwortet, und nicht, weil ein Import fehlt.

Auch dieselben Orte mit vertauschten Rollen sperren („A schuldet B" gegen
„B schuldet A", cos bis 0,999).

Modellfrei: Die Embeddings der End-to-End-Tests sind gesetzt (cos 1,0), nur
die Regel kann den Treffer verhindern.
"""

import pytest

from services import verdict_cache as vc
from services.verdict_cache import _polarity_mismatch

SLOWAKEI = "Die Slowakei hat eine der höchsten Förderschulquoten in Europa."
TSCHECHIEN = "Tschechien hat eine der höchsten Förderschulquoten in Europa."


# --- Anderer Ort: muss sperren -------------------------------------------

@pytest.mark.parametrize("a,b", [
    (TSCHECHIEN, SLOWAKEI),
    ("Viehbestand Tschechien Schweine", "Viehbestand Polen Schweine"),
    # Bundesländer, auch als Kürzel
    ("2024 war das wärmste Jahr in Niederösterreich seit Messbeginn.",
     "2024 war das wärmste Jahr in Wien seit Messbeginn."),
    ("In NÖ ist die Arbeitslosigkeit gestiegen",
     "In OÖ ist die Arbeitslosigkeit gestiegen"),
    ("In Bayern fehlen Lehrkräfte", "In Sachsen fehlen Lehrkräfte"),
    ("In Sachsen fehlen Lehrkräfte", "In Sachsen-Anhalt fehlen Lehrkräfte"),
    # Städte
    ("Die Luft in Wien wird schlechter", "Die Luft in Graz wird schlechter"),
    ("Die Mieten in Wien steigen", "Die Mieten in Wiener Neustadt steigen"),
    # Ort und Staat, in dem er liegt
    ("Die Mieten in Wien steigen", "Die Mieten in Österreich steigen"),
    # Personen statt Ländernamen
    ("Asylberechtigte bekommen mehr Sozialhilfe als Österreicher",
     "Asylberechtigte bekommen mehr Sozialhilfe als Syrer"),
    ("Die Tiroler verdienen am wenigsten", "Die Kärntner verdienen am wenigsten"),
    # Räume: EU ist nicht Europa (cos 0,988), Ost nicht West (0,965)
    ("Österreich hat die höchsten Steuern in der EU",
     "Österreich hat die höchsten Steuern in Europa"),
    ("In Ostdeutschland sind die Löhne niedriger",
     "In Westdeutschland sind die Löhne niedriger"),
    ("Österreichweit fehlen Lehrkräfte", "Deutschlandweit fehlen Lehrkräfte"),
    # Nur eine Seite nennt einen Ort (cos 0,921)
    ("Die Armut sinkt weltweit", "Die Armut sinkt"),
    # Ein Ort mehr auf einer Seite
    ("Österreich hat mehr Ärzte als Deutschland",
     "Österreich hat mehr Ärzte als Deutschland und die Schweiz"),
    # Dieselben Orte mit vertauschten Rollen (cos 0,990 bis 0,999)
    ("Österreich exportiert mehr Strom nach Deutschland",
     "Deutschland exportiert mehr Strom nach Österreich"),
    ("Österreich importiert Strom aus Deutschland",
     "Deutschland importiert Strom aus Österreich"),
    ("Mehr Menschen ziehen von Wien nach Niederösterreich",
     "Mehr Menschen ziehen von Niederösterreich nach Wien"),
    ("Ungarn blockiert Hilfen für die Ukraine",
     "Die Ukraine blockiert Hilfen für Ungarn"),
    ("Deutschland schuldet Griechenland Geld",
     "Griechenland schuldet Deutschland Geld"),
    # Der bewusste Preis dafür: Diese Umstellung sagt dasselbe und läuft
    # trotzdem einmal voll durch.
    ("Deutschland bezieht Strom aus Frankreich",
     "Aus Frankreich bezieht Deutschland Strom"),
])
def test_anderer_ort_sperrt(a, b):
    assert _polarity_mismatch(a, b) is True, (a, b)
    assert _polarity_mismatch(b, a) is True, "nicht symmetrisch"
    # Im Speicher steht der Claim kleingeschrieben.
    assert _polarity_mismatch(a, b.lower()) is True


# --- Derselbe Ort in anderer Form: muss weiter treffen --------------------

@pytest.mark.parametrize("a,b", [
    ("Österreichs Schulen fehlen Lehrkräfte",
     "Den österreichischen Schulen fehlen Lehrkräfte"),
    ("Oesterreich hat eine hohe Steuerquote",
     "Die Steuerquote in Österreich ist hoch"),
    ("Die Österreicher trinken viel Bier", "In Österreich wird viel Bier getrunken"),
    ("Deutsche arbeiten weniger Stunden",
     "In Deutschland wird weniger Stunden gearbeitet"),
    ("Die Wiener Luft wird schlechter", "Die Luft in Wien wird schlechter"),
    ("In Kärnten leben wenige Kinder", "Kärntner haben wenige Kinder"),
    ("Die Wirtschaft der USA wächst", "Die US-Wirtschaft wächst"),
    ("Die Tschechische Republik ist in der EU", "Tschechien ist in der EU"),
    ("Tschechen trinken viel Bier", "In Tschechien wird viel Bier getrunken"),
    ("Im europäischen Vergleich ist die Quote hoch",
     "Die Quote ist in Europa vergleichsweise hoch"),
    # Mehrere Orte, gleiche Reihenfolge
    ("Deutschland bezieht Strom aus Frankreich",
     "Bezieht Deutschland französischen Strom?"),
    # Ein Ort doppelt genannt ändert nichts
    ("Österreich hat mehr Ärzte als Deutschland",
     "Österreich hat mehr Ärzte als Deutschland, sagen Österreicher"),
    # Kein Ort auf beiden Seiten
    ("Hat Spinat viel Eisen?", "ist spinat eisenreich?"),
    # Eine Währung ist kein Ort (Paar aus dem Korpus, cos 0,996)
    ("Bitcoin hat 2024 die 100.000 US-Dollar-Marke überschritten.",
     "Bitcoin hat 2024 die 100.000-Dollar-Marke überschritten."),
])
def test_derselbe_ort_trifft_weiter(a, b):
    assert _polarity_mismatch(a, b) is False, (a, b)


# --- Durch den echten Cache ------------------------------------------------

@pytest.fixture
def cache(monkeypatch):
    np = pytest.importorskip("numpy")
    fest = np.ones(8, dtype=float) / np.sqrt(8)
    monkeypatch.setattr(vc, "_embed", lambda _t: fest)
    vc.clear()
    yield vc
    vc.clear()


def test_tschechien_bekommt_nicht_die_antwort_zur_slowakei(cache):
    cache.put(SLOWAKEI, {"verdict": "true", "confidence": 0.85,
                         "summary": "Die Slowakei hat mit 2,5 % …"})
    assert cache.get(TSCHECHIEN) is None
    # Die Umformulierung zum selben Land trifft weiter.
    treffer = cache.get("Hat die Slowakei eine der höchsten Förderschulquoten Europas?")
    assert treffer is not None
    assert treffer["_cache_hit"]["type"] == "semantic"


def test_passender_eintrag_wird_neben_dem_fremden_gefunden(cache):
    """Der gesperrte Eintrag darf den richtigen nicht verdecken."""
    cache.put(SLOWAKEI, {"verdict": "true", "confidence": 0.85, "summary": "SK"})
    cache.put(TSCHECHIEN, {"verdict": "mostly_true", "confidence": 0.85,
                           "summary": "CZ"})
    treffer = cache.get("Hat Tschechien eine der höchsten Förderschulquoten Europas?")
    assert treffer is not None and treffer["summary"] == "CZ"


# --- Der Baustein ``orte`` --------------------------------------------------

@pytest.mark.parametrize("text,erwartet", [
    ("In Niger und Nigeria", ("NER", "NGA")),
    ("In Nigeria und Niger", ("NGA", "NER")),
    ("Wiener Neustadt", ("wiener neustadt",)),
    ("Sachsen-Anhalt und Niedersachsen", ("DE-ST", "DE-NI")),
    ("Südtirol", ("SUEDTIROL",)),
    ("Oberösterreich", ("AT-4",)),
    ("Osteuropa", ("OSTEUROPA",)),
    ("Sankt Pölten, St. Pölten und St.Pölten", ("st. poelten",)),
    ("Französinnen, Russinnen und Türkinnen", ("FRA", "RUS", "TUR")),
    ("die Europäische Union", ("EU",)),
    ("Kosovaren im Kosovo", ("KOSOVO",)),
])
def test_orte_erkennt(text, erwartet):
    from services._orte import orte
    assert orte(text) == erwartet


@pytest.mark.parametrize("text", [
    "",
    "Hat Spinat viel Eisen?",
    "Die Feuerwehr löscht euer Haus",         # „eu" und „eu" + „er"
    "Ruß aus Dieselmotoren ist krebserregend",  # Stamm von „Russe"
    "Essen ist teurer geworden",              # Stadt, aber fast nie gemeint
    "Der Zug hat Verspätung",
    "100.000 US-Dollar",
])
def test_orte_meldet_keinen_ort(text):
    from services._orte import orte
    assert orte(text) == ()


def test_jeder_laendername_wird_erkannt():
    """Kein Name aus ``_laender`` geht durch die Aufteilung nach Wortanfang
    oder durch einen längeren Namen verloren."""
    from services._laender import ALIASSE
    from services._orte import orte
    fehlt = [n for namen in ALIASSE.values() for n in namen if len(orte(n)) != 1]
    assert fehlt == []


def test_kein_zusatzname_hat_zwei_schluessel():
    """Doppelt vergeben hieße: Welcher Ort gewinnt, hängt an der Reihenfolge."""
    from collections import Counter
    from services._orte import _STAEDTE, _ZUSATZ
    from services._schreibweise import normalisiere
    namen = [normalisiere(n) for al in (*_ZUSATZ.values(), *_STAEDTE) for n in al]
    assert [n for n, k in Counter(namen).items() if k > 1] == []


def test_bundeslaender_vollstaendig_und_verschieden():
    from services._orte import orte
    oesterreich = ("Burgenland", "Kärnten", "Niederösterreich", "Oberösterreich",
                   "Salzburg", "Steiermark", "Tirol", "Vorarlberg", "Wien")
    deutschland = ("Baden-Württemberg", "Bayern", "Berlin", "Brandenburg",
                   "Bremen", "Hamburg", "Hessen", "Mecklenburg-Vorpommern",
                   "Niedersachsen", "Nordrhein-Westfalen", "Rheinland-Pfalz",
                   "Saarland", "Sachsen", "Sachsen-Anhalt",
                   "Schleswig-Holstein", "Thüringen")
    mengen = [orte(f"In {n} steigt der Wert") for n in oesterreich + deutschland]
    assert all(len(m) == 1 for m in mengen)
    assert len(set(mengen)) == 9 + 16


def test_laenderkonnektoren_bleiben_unberuehrt():
    """Die Städte stehen bewusst nicht in ``_laender``: Daraus leiten die
    Konnektoren ab, welches Land sie abfragen."""
    from services._laender import finde
    assert finde("Die Mieten in Wien, Graz und Bayern steigen") == []


def test_claim_bleibt_nicht_im_speicher_haengen():
    """Datenschutzerklärung: Claims höchstens 30 Minuten im Arbeitsspeicher.
    ``normalisiere`` merkt sich Eingaben ohne Ablauf, also darf der Claim
    dort nicht landen."""
    from services._orte import orte
    from services._schreibweise import normalisiere
    orte("Aufwärmen für das Verzeichnis")
    vorher = normalisiere.cache_info()
    orte("Ein ganz bestimmter Claim über Graz, den sonst niemand stellt")
    assert normalisiere.cache_info() == vorher
