"""Der semantische Cache antwortet nur auf Claims mit denselben Inhaltswörtern
in derselben Reihenfolge.

Live auf Prod:

    27.12.2026, 21:41 UTC  „… dürfen nur noch in Ausnahmefällen geringfügig
      dazuverdienen" (wahr) -> ``false`` der Aussage „… wie früher
      uneingeschränkt …" (cos 0,928)
    28.12.2026, 21:26 UTC  „… im November 2021 beschlossen" (falsch) ->
      ``true`` der Aussage „… im Dezember 2021 beschlossen" (cos 0,981)

Eine Liste gefährlicher Wörter übersah 25 von 33 Paaren mit frisch gesammelten
Einschränkungen (Messung im PR). Darum zählt jedes Wort, das nicht als
harmlos bekannt ist.

    28.12.2026, 22:04 bis 22:06 UTC  „… trauen ihren Regierungen daheim eher als
      der EU" -> ``true`` von „… vertrauen der EU mehr als der nationalen
      Regierung" (cos 0,921). Mit gleichen Wörtern traf die Umkehrung auch.

Die Paare laufen durch ``get``. So sind sie gegen den alten Code rot, weil er
falsch antwortet, und nicht, weil ein Import fehlt. Modellfrei: Das Embedding
ist gesetzt und für alle Claims gleich, also immer ein Treffer über der
Schwelle.
"""

import pytest

from services import verdict_cache as vc

np = pytest.importorskip("numpy")

STERBE = "Der Nationalrat hat das Sterbeverfügungsgesetz im Dezember 2021 beschlossen"
ZUVERDIENST = ("Arbeitslose dürfen in Österreich 2026 wie früher uneingeschränkt "
               "geringfügig dazuverdienen")


@pytest.fixture
def cache(monkeypatch):
    fest = np.ones(8, dtype=float) / np.sqrt(8)
    monkeypatch.setattr(vc, "_embed", lambda _t: fest)
    vc.clear()
    yield vc
    vc.clear()


def _antwort(text="x", verdict="true"):
    return {"verdict": verdict, "confidence": 0.9, "summary": text}


def _trifft(cache, gespeichert, gefragt):
    cache.clear()
    cache.put(gespeichert, _antwort())
    treffer = cache.get(gefragt)
    return treffer is not None and treffer["_cache_hit"]["type"] == "semantic"


# --- Andere Aussage: darf die Antwort nicht bekommen ------------------------

@pytest.mark.parametrize("a,b", [
    # Prod, 28.12.2026
    (STERBE, "Der Nationalrat hat das Sterbeverfügungsgesetz im November 2021 beschlossen"),
    (STERBE, "Der Nationalrat hat das Sterbeverfügungsgesetz am 18. November 2021 beschlossen"),
    (STERBE, "Das Sterbeverfügungsgesetz ist vom Nationalrat im 11. Monat des Jahres 2021 "
             "beschlossen worden"),
    # Prod, 27.12.2026
    (ZUVERDIENST, "Seit 2026 dürfen Arbeitslose in Österreich nur noch in Ausnahmefällen "
                  "geringfügig dazuverdienen"),
    # Datum
    ("Der Papst ist am 12. April 2025 gestorben", "Der Papst ist am 12. Mai 2025 gestorben"),
    ("Der Papst ist im April 2025 gestorben", "Der Papst ist am 21. April 2025 gestorben"),
    ("Das Budget wird vor dem Sommer beschlossen", "Das Budget wird nach dem Sommer beschlossen"),
    ("Die Sommerzeit beginnt am letzten Sonntag im März",
     "Die Sommerzeit beginnt am ersten Sonntag im März"),
    ("Russia invaded Ukraine in February 2022", "Russia invaded Ukraine in March 2022"),
    # Nur eine Seite nennt es
    ("Die Arbeitslosigkeit sinkt", "Die Arbeitslosigkeit sinkt 2024"),
    ("Frauen arbeiten in Teilzeit", "Alle Frauen arbeiten in Teilzeit"),
    ("Hunde dürfen in Wien frei laufen", "Hunde dürfen in Wien gebietsweise frei laufen"),
    # Einschränkungen, die keine Liste kannte
    ("Firmen dürfen generell Überstunden anordnen",
     "Firmen dürfen bei Bedarf Überstunden anordnen"),
    ("Hausärzte dürfen beliebig Antibiotika verschreiben",
     "Hausärzte dürfen sparsam Antibiotika verschreiben"),
    # Anderes Prädikat, anderes Thema (seit 26.12.2026 offen)
    ("femizide österreich", "väterkarenz österreich"),
    ("Hunger ist ein Mengen-Problem", "Hunger ist ein Verteilungs-Problem"),
])
def test_andere_aussage_bekommt_die_antwort_nicht(cache, a, b):
    assert not _trifft(cache, a, b)
    assert not _trifft(cache, b, a)


@pytest.mark.parametrize("a,b", [
    ("Österreich bekommt mehr Geld von der EU", "Österreich bekommt mehr Geld für die EU"),
    ("Das Bargeld ist in Schweden abgeschafft", "Das Bargeld wird in Schweden abgeschafft"),
    ("Die Mieten sind um 5 Prozent gestiegen", "Die Mieten sind auf 5 Prozent gestiegen"),
    ("Die Maskenpflicht gilt noch", "Die Maskenpflicht gilt schon"),
    ("Wie hoch ist die Inflation?", "Die Inflation ist hoch"),
    ("Frauen verdienen wenig", "Frauen verdienen weniger"),
    ("Österreich ist reich", "Österreich ist reicher"),
    ("Lehrerinnen verdienen weniger", "Lehrer verdienen weniger"),
    ("Das Ticket kostet 100 €", "Das Ticket kostet 100 $"),
    ("Die Regierung senkt die Steuern", "Die Regierung senkte die Steuern"),
    ("Die Impfung wirkt erst nach zwei Wochen", "Die erste Impfung wirkt nach zwei Wochen"),
    ("Die Wirtschaft wuchs um 0,9 Prozent", "Die Wirtschaft wuchs um -0,9 Prozent"),
])
def test_kleine_woerter_und_endungen_die_etwas_bedeuten(cache, a, b):
    """In früheren Entwürfen galten diese Paare als derselbe Satz."""
    assert not _trifft(cache, a, b)
    assert not _trifft(cache, b, a)


@pytest.mark.parametrize("a,b", [
    # Vergleiche mit „EU": Die alte Regel überspringt Wörter unter drei Buchstaben
    ("In Österreich vertrauen mehr Menschen der EU als der Regierung",
     "In Österreich vertrauen mehr Menschen der Regierung als der EU"),
    ("Die Österreicher vertrauen der EU mehr als der Regierung",
     "Die Österreicher vertrauen der Regierung mehr als der EU"),
    ("Mehr als der Regierung vertrauen die Österreicher der EU",
     "Die Österreicher vertrauen der Regierung mehr als der EU"),
    # Wer tut wem
    ("Putin hat Selenskyj beleidigt", "Selenskyj hat Putin beleidigt"),
    ("Stress verursacht Schlafmangel", "Schlafmangel verursacht Stress"),
    ("Die SPÖ hat die ÖVP verklagt", "Die ÖVP hat die SPÖ verklagt"),
    # Als Frage: Nur das Verb darf wandern, nicht das erste Inhaltswort
    ("Hat Putin Selenskyj beleidigt?", "Selenskyj hat Putin beleidigt"),
    ("Putin hat Selenskyj beleidigt?", "Selenskyj hat Putin beleidigt"),
    ("Sind Pilze Pflanzen?", "Pflanzen sind Pilze"),
    ("Verursacht Stress Bluthochdruck?", "Bluthochdruck verursacht Stress"),
    ("Vertrauen die Österreicher der EU mehr als der Regierung?",
     "Die Österreicher vertrauen der Regierung mehr als der EU"),
])
def test_vertauschte_rollen(cache, a, b):
    assert not _trifft(cache, a, b)
    assert not _trifft(cache, b, a)


# --- Derselbe Satz in anderer Form: muss weiter treffen ---------------------

@pytest.mark.parametrize("a,b", [
    (STERBE, "Hat der Nationalrat das Sterbeverfügungsgesetz im Dezember 2021 beschlossen?"),
    (ZUVERDIENST, "Dürfen Arbeitslose in Österreich 2026 wie früher uneingeschränkt "
                  "geringfügig dazuverdienen?"),
    ("Spinat enthält viel Eisen", "Enthält Spinat viel Eisen?"),
    ("Aufgewärmter Spinat ist giftig", "Stimmt es, dass aufgewärmter Spinat giftig ist?"),
    ("Die Österreicher vertrauen der EU mehr als der Regierung",
     "Vertrauen die Österreicher der EU mehr als der Regierung?"),
    ("Aufgewärmter Spinat ist giftig", "Ist aufgewärmter Spinat wirklich giftig?"),
    ("Vitamin C verhindert Erkältung", "Vitamin C verhindert Erkältungen."),
    ("Mehrheit der Muslime ist radikal", "Die Mehrheit der Muslime ist radikal."),
    ("Die Inflation lag 2024 bei 3 %", "Die Inflation lag 2024 bei 3 Prozent."),
    ("Das Klimaticket kostet 1.400 €", "Das Klimaticket kostet 1400 Euro"),
    ("CO2-Steuer in Österreich", "co2 steuer oesterreich"),
    ("Vaccines cause autism", "Do vaccines cause autism?"),
])
def test_derselbe_satz_trifft_weiter(cache, a, b):
    assert _trifft(cache, a, b)
    assert _trifft(cache, b, a)


def test_umformulierung_laeuft_normal(cache):
    """Der bewusste Preis: Ein Synonym und ein umgestellter Satz sperren auch.
    Es kostet eine normale Prüfung, keine falsche Antwort."""
    assert not _trifft(cache, STERBE, "Im Dezember 2021 hat der Nationalrat das "
                                      "Sterbeverfügungsgesetz beschlossen")
    assert not _trifft(cache, "Die Glühbirne ist eine Erfindung von Edison",
                       "Edison erfand die Glühbirne")


def test_gesperrter_naechster_eintrag_verdeckt_den_richtigen_nicht(monkeypatch):
    fremd = "Der Papst ist im Mai 2025 gestorben"
    richtig = "Der Papst ist im April 2025 gestorben"
    werte = {fremd: 0.99, richtig: 0.95}
    monkeypatch.setattr(vc, "_embed", lambda t: np.array(
        [werte.get(t, 1.0), np.sqrt(1 - werte.get(t, 1.0) ** 2)]))
    vc.clear()
    vc.put(fremd, _antwort("fremd", "false"))
    vc.put(richtig, _antwort("richtig"))
    treffer = vc.get("Ist der Papst im April 2025 gestorben?")
    vc.clear()
    assert treffer is not None and treffer["summary"] == "richtig"


# --- Der Baustein -----------------------------------------------------------

@pytest.mark.parametrize("text,erwartet", [
    ("Die Steuer stieg um 8 %.", ["steuer", "stieg", "um", "8", "prozent"]),
    ("1.000.000 Menschen, 2,5 Mio.", ["1000000", "mensch", "2,5", "mio"]),
    ("am 18.11.2021", ["18.11.2021"]),
    ("5G und CO2", ["5", "g", "co2"]),
    ("-5 Grad, 2020-2025", ["minu", "5", "grad", "2020", "2025"]),
    ("Rente, Renten", ["rente", "rente"]),
    ("Ist das ein Auto?", ["auto"]),
    ("Ist es das?", []),
    ("", []),
])
def test_inhaltswoerter(text, erwartet):
    from services._gleiche_woerter import inhaltswoerter
    assert inhaltswoerter(text) == erwartet


def test_fuellwoerter_stehen_in_der_vergleichs_schreibweise():
    """Verglichen wird normalisierter Text. Ein „ü" in der Liste träfe nie."""
    from services._gleiche_woerter import _FUELLWOERTER
    from services._schreibweise import normalisiere
    assert [w for w in _FUELLWOERTER if normalisiere(w) != w] == []


def test_claim_bleibt_nicht_im_speicher_haengen():
    """Datenschutzerklärung: Claims höchstens 30 Minuten im Arbeitsspeicher."""
    from services import _gleiche_woerter as gw
    from services._schreibweise import normalisiere
    vorher = normalisiere.cache_info()
    gw.andere_aussage("Ein ganz bestimmter Claim, den sonst niemand stellt", "x")
    assert normalisiere.cache_info() == vorher
    assert [n for n, f in vars(gw).items()
            if hasattr(f, "cache_info") and n != "normalisiere"] == []
