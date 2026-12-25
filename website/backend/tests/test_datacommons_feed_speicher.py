"""Der DataCommons-Feed passt in den Speicher, egal wie gross er ist.

Anlass (25.12.2026, 22:47 UTC): Spam liess den ClaimReview-Feed an einem Tag
von 340 auf 950 MB wachsen. ``_download_and_filter`` hielt ihn mehrfach im
Speicher (Bytes, Text, Objekte), das Backend riss das 3-GB-Limit und hing in
einer Absturzschleife, weil jeder Start den Abruf wiederholte.

Geprueft wird ueber ``_download_and_filter`` mit einem falschen HTTP-Client,
damit dieselben Tests auch gegen den alten Code laufen.

Kein Netz, kein Modell.
"""

import asyncio
import json
import tracemalloc

import pytest

from services import datacommons as dc

KOPF = b'{\n  "@context" : "http://schema.org",\n  "dataFeedElement" : \n  [\n'
FUSS = b'\n  ],\n  "dateModified" : "2026-12-25",\n  "name" : ""\n}'


def _element(i, claim=None, **felder):
    item = {"@type": "ClaimReview", "author": {"name": "Correctiv", "url": "https://correctiv.org"},
            "claimReviewed": claim or f"Behauptung Nummer {i} über Österreich",
            "reviewRating": {"alternateName": "falsch"}, "url": f"https://correctiv.org/{i}", **felder}
    return json.dumps({"@type": "DataFeedItem", "item": [item]}, indent=2).encode()


SPAM = json.dumps({"@type": "DataFeedItem", "item": [
    {"@type": "ClaimReview", "author": {"url": "https://spam.example/"},
     "url": "https://spam.example/seite"}]}, indent=2).encode()


def _feed(*elemente):
    return KOPF + b",\n".join(elemente) + FUSS


@pytest.fixture
def lade(monkeypatch):
    """Laesst ``_download_and_filter`` einen erfundenen Feed laden."""
    def _lade(stuecke, laenge=None):
        gelesen = []

        class Antwort:
            headers = {} if laenge is None else {"content-length": str(laenge)}

            async def __aenter__(self):
                return self

            async def __aexit__(self, *a):
                return False

            def raise_for_status(self):
                pass

            async def aiter_bytes(self, chunk_size=None):
                for s in stuecke:
                    gelesen.append(len(s))
                    yield s

        class Client:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *a):
                return False

            def stream(self, methode, url):
                return Antwort()

        monkeypatch.setattr(dc, "polite_client", lambda **k: Client())
        return asyncio.run(dc._download_and_filter()), sum(gelesen)
    return _lade


def _in_stuecken(roh, n):
    return [roh[i:i + n] for i in range(0, len(roh), n)]


# --- Speicher ----------------------------------------------------------------

def test_der_speicherbedarf_haengt_nicht_an_der_feed_groesse(lade):
    """30 MB Spam mit drei echten Eintraegen. Der alte Code brauchte ein
    Mehrfaches der Feed-Groesse, erlaubt ist hier ein Drittel davon."""
    block = b",\n".join([SPAM] * 4000)
    n = 30_000_000 // len(block) + 1

    def stuecke():
        yield KOPF + _element(1) + b",\n"
        for i in range(n):
            yield block + b",\n"
            if i == n // 2:
                yield _element(2) + b",\n"
        yield _element(3) + FUSS

    tracemalloc.start()
    try:
        eintraege, gelesen = lade(stuecke())
        spitze = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    assert [e["url"][-1] for e in eintraege] == ["1", "2", "3"]
    assert gelesen > 30_000_000
    assert spitze < gelesen / 3, f"{spitze / 1e6:.0f} MB bei {gelesen / 1e6:.0f} MB Feed"


# --- Gleiches Ergebnis wie vorher --------------------------------------------

@pytest.mark.parametrize("groesse", [1, 7, 64, 1000, 10**9])
def test_stueckgrenzen_aendern_das_ergebnis_nicht(lade, groesse):
    """Auch mitten in Umlauten, Escapes und Klammern innerhalb von Texten."""
    texte = ['Der Satz „Ä}]{[“ steht über Wien', 'Zitat: \\"nicht\\" für alle \\\\', "Emoji 😀 und Größe"]
    roh = _feed(*[_element(i, claim=c) for i, c in enumerate(texte)], SPAM)
    eintraege, _ = lade(_in_stuecken(roh, groesse))
    assert [e["claim"] for e in eintraege] == texte


def test_doppelte_behauptungen_nur_einmal_und_die_erste_gewinnt(lade):
    eintraege, _ = lade([_feed(_element(1, claim="Gleiche Behauptung über Wien"),
                               _element(2, claim="GLEICHE Behauptung über Wien"))])
    assert [e["url"] for e in eintraege] == ["https://correctiv.org/1"]


# --- Defektes und Unvollstaendiges -------------------------------------------

@pytest.mark.parametrize("kaputt", [
    b'{"item": [{"@type": "ClaimReview", "claimReviewed": "x\\uZZZZ"}]}',   # ungueltiges Escape
    b'{"item": [{"@type": "ClaimReview",, "url": "a}b"}]}',                  # Komma zu viel
    b'{"item": [{"@type": "ClaimReview", "claimReviewed": null, "author": {"name": "dpa"}}]}',
    b'null',
], ids=["escape", "komma", "null-claim", "null-element"])
def test_ein_defektes_element_kostet_nicht_den_ganzen_feed(lade, kaputt):
    eintraege, _ = lade([_feed(_element(1), kaputt, _element(2))])
    assert [e["url"][-1] for e in eintraege] == ["1", "2"]


@pytest.mark.parametrize("roh", [
    _feed(_element(1), _element(2))[:-len(FUSS)],            # Liste nie geschlossen
    _feed(_element(1), _element(2))[:-len(FUSS) - 30],       # mitten im Element
    KOPF, b"", b"<html>Wartung</html>",
], ids=["ohne-ende", "im-element", "nur-kopf", "leer", "html"])
def test_ein_abgebrochener_feed_ersetzt_den_index_nicht(lade, roh):
    """``[]`` heisst fuer ``_neuaufbau``: alter Index bleibt. Ein halber Feed
    darf nicht als kurzer Index durchgehen."""
    assert lade([roh])[0] == []


# --- Obergrenze --------------------------------------------------------------

def test_ein_zu_grosser_feed_wird_gar_nicht_erst_geladen(lade):
    eintraege, gelesen = lade([_feed(_element(1))], laenge=50_000_000_000)
    assert eintraege == [] and gelesen == 0


def test_die_obergrenze_gilt_auch_ohne_laengenangabe(lade, monkeypatch):
    monkeypatch.setattr(dc, "MAX_FEED_BYTES", 5_000, raising=False)
    stuecke = [KOPF] + [SPAM + b",\n"] * 100 + [_element(1) + FUSS]
    eintraege, gelesen = lade(stuecke)
    assert eintraege == [] and gelesen < 6_000


def test_ein_element_ohne_ende_waechst_nicht_unbegrenzt(lade, monkeypatch):
    monkeypatch.setattr(dc, "MAX_ELEMENT_ZEICHEN", 10_000, raising=False)
    stuecke = [KOPF + b'{"item": "'] + [b"x" * 1000] * 100
    eintraege, gelesen = lade(stuecke)
    assert eintraege == [] and gelesen < 15_000


def test_die_obergrenze_laesst_den_groessten_bekannten_feed_durch():
    assert dc.MAX_FEED_BYTES > 2 * 949_652_461


# --- Der Aufrufer ------------------------------------------------------------

def test_nach_einem_gescheiterten_abruf_bleibt_der_alte_index(lade, monkeypatch, tmp_path):
    alt = [{"claim": "Alte Behauptung", "rating": "falsch", "url": "u", "source": "s", "date": ""}]
    datei = tmp_path / "claimreview_index.json"
    datei.write_text(json.dumps(alt), encoding="utf-8")
    for name, wert in {"LOCAL_INDEX": datei, "_index": alt, "_embeddings": None,
                       "_index_ts": 0, "_geteiltes_modell": lambda: None}.items():
        monkeypatch.setattr(dc, name, wert)
    lade([b""], laenge=50_000_000_000)                       # setzt den falschen Client
    asyncio.run(dc._neuaufbau(download=True))
    assert dc._index == alt and json.loads(datei.read_text(encoding="utf-8")) == alt
