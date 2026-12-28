"""Claims bleiben höchstens so lange im Arbeitsspeicher, wie zugesagt.

Anlass (26.12.2026): Die Datenschutzerklärung nannte 30 Minuten, tatsächlich
lagen Claims in 53 Speichern bis zum nächsten Neustart. Die
Regeln stehen in ``services/_claim_speicher.py``.

Kein Modell, kein Netz.
"""

import ast
import asyncio
import json
import re
import subprocess
import sys
import time
from pathlib import Path

import pytest

from services import _claim_speicher as CS
from services import _st_model, cache, verdict_cache

BACKEND = Path(__file__).resolve().parents[1]


# --------------------------------------------------------------------------
# Der Kanarien-Lauf: jeder Speicher in jedem Dienst
# --------------------------------------------------------------------------

@pytest.fixture(scope="module")
def kanarie():
    """Eigener Prozess: Der Lauf füllt die Speicher mit Attrappen-Antworten."""
    r = subprocess.run(
        [sys.executable, str(BACKEND / "tests" / "kanarie_claim_speicher.py")],
        capture_output=True, text=True, timeout=120, cwd=BACKEND)
    assert r.returncode == 0, r.stderr[-2000:]
    return json.loads(r.stdout.splitlines()[-1])


def test_der_kanarien_lauf_misst_etwas(kanarie):
    """Ein leeres ``nachher`` beweist nur etwas, wenn vorher etwas da war."""
    assert kanarie["trigger"] > 130 and kanarie["konnektoren"] > 180
    erwartet = {
        # Text-Helfer
        "_schreibweise.normalisiere", "_flexion.wortgrenzen_fassung",
        "_umlaut_plural.plural_woerter", "_englisch._fassung",
        # Abfrage-Speicher
        "cara._search_cache", "ahrq._search_cache", "nber._search_cache",
        "eric._QUERY_CACHE", "openfda._search_cache",
        # Modelle, Ergebnis, Log-Schwärzung, Python
        "_reranker_backup._claim_emb_cache", "_st_model._model",
        "verdict_cache._verdict_store", "cache._cache",
        "_log_redaktion._anfrage_woerter", "re", "urllib.parse.urlsplit",
    }
    assert erwartet <= set(kanarie["vorher"])


def test_nach_der_hoechstdauer_ist_nichts_mehr_da(kanarie):
    """Neuer Speicher vergessen? Siehe services/_claim_speicher.py, Regel 2."""
    assert kanarie["nachher"] == []


def test_trigger_merken_sich_keine_claims(kanarie):
    """Regel 1: Schon direkt nach der Prüfung steht dort nichts."""
    assert [n for n in kanarie["vorher"]
            if "claim_mentions" in n or "trigger_cache" in n.lower()] == []


# --------------------------------------------------------------------------
# Am Quelltext: Der Kanarien-Lauf erreicht nicht jeden Speicher (manche Dienste
# brauchen ein Konto oder eine brauchbare Antwort). Hier fällt JEDER auf.
# --------------------------------------------------------------------------

# Geprüft am 26.12.2026: Kein Eintrag enthält Text aus einem Claim.
OHNE_CLAIM_TEXT = {
    # Schlüssel sind feste Codes: Land, Indikator, Jahr, Datensatz, Art oder
    # Thema aus einer Liste im Code
    "_eurostat_live._cache", "bis._result_cache", "cepii._result_cache",
    "cites._cache", "constitute._CACHE", "defillama._result_cache",
    "eba._probe_cache", "eea._response_cache", "era5._catalogue_cache",
    "faostat._cache", "fred._result_cache", "geosphere._data_cache",
    "global_carbon_budget._repo_cache", "idmc._query_cache",
    "ilostat._result_cache", "imf._result_cache", "irena._cache",
    "itf_transport._result_cache", "iucn._cache", "noaa._catalogue_cache",
    "oeaw_epub._SET_CACHE", "oecd_sdmx._result_cache",
    "oenb_sdmx._result_cache", "spartacus._data_cache",
    "transparency._ISO3_TO_DE_NAME", "ucdp._query_cache", "unece._cache",
    "unece._year_cache", "unesco_uis._RESULT_CACHE", "uspstf._query_cache",
    "wgi._cache", "wits._cache", "wjp_rol._cache",
    # Eigene Daten und Vokabular aus dem Code
    "_static_cache._caches", "_reranker_backup._topic_embedding_cache",
    "_flexion._muster", "_laender._muster", "_wortformen._erweitert",
    "_zaehlweise._anfangs_muster",
    # Fremde Meldungen, Name des Dienstes, Funktionen
    "_factcheck_rss._ITEM_EMB_CACHE", "basg._feed_cache", "_ausfall._STAND",
    "_claim_speicher._raeumen",
    # Räumen sich selbst (@raeumt_abgelaufene)
    "cache._cache", "verdict_cache._verdict_store",
    "_log_redaktion._anfrage_woerter",
}


def _nicht_angemeldete_speicher():
    """Leer angelegte Behälter auf Modulebene und ``lru_cache`` mit Argumenten."""
    for p in sorted((BACKEND / "services").glob("*.py")):
        baum = ast.parse(p.read_text(encoding="utf-8"))
        for n in baum.body:
            if isinstance(n, (ast.Assign, ast.AnnAssign)) and n.value is not None:
                ziel = n.targets[0] if isinstance(n, ast.Assign) else n.target
                if ast.unparse(n.value) in {"{}", "[]", "dict()", "list()", "set()",
                                            "OrderedDict()"}:
                    yield f"{p.stem}.{ast.unparse(ziel)}"
        for n in ast.walk(baum):
            if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) and n.args.args:
                schmuck = [ast.unparse(d) for d in n.decorator_list]
                if any("cache" in d for d in schmuck) and "claim_speicher" not in schmuck:
                    yield f"{p.stem}.{n.name}"


def test_jeder_speicher_ist_angemeldet_oder_geprueft():
    """Neuer Speicher? Steht Text aus dem Claim darin (auch Suchbegriffe,
    Namen, Orte, Domains), gehört er in ``claim_speicher(...)``. Sind es nur
    feste Codes, gehört er in die Liste oben."""
    assert set(_nicht_angemeldete_speicher()) == OHNE_CLAIM_TEXT


# --------------------------------------------------------------------------
# Speicher mit Zeitstempel: Ablauf ohne neue Anfrage
# --------------------------------------------------------------------------

@pytest.fixture
def uhr(monkeypatch):
    """``uhr(s)`` stellt die Uhr um ``s`` Sekunden vor."""
    echt, vor = time.time, [0.0]
    monkeypatch.setattr(time, "time", lambda: echt() + vor[0])

    def stelle(sekunden):
        vor[0] += sekunden
    verdict_cache.clear()
    cache.clear()
    yield stelle
    verdict_cache.clear()
    cache.clear()


def _fuelle(monkeypatch):
    monkeypatch.setattr(verdict_cache, "_embed", lambda text: None)
    verdict_cache.put("Ein Claim über irgendwas", {"verdict": "true", "confidence": 0.9})
    cache.put("Quelle", {"claim": "Ein Claim über irgendwas"}, {"results": [1]})


def test_ergebnisse_laufen_ohne_neue_anfrage_ab(uhr, monkeypatch):
    _fuelle(monkeypatch)
    uhr(CS.ABLAUF_S - 5)
    CS.raeume_abgelaufene()
    assert len(verdict_cache._verdict_store) == 1 and len(cache._cache) == 1
    uhr(10)
    CS.raeume_abgelaufene()
    assert verdict_cache._verdict_store == {} and cache._cache == {}


def test_ablauf_plus_raeumabstand_bleibt_unter_der_zusage():
    assert CS.ABLAUF_S + CS.RAEUM_INTERVALL_S < CS.HOECHSTDAUER_S
    assert CS.LEER_INTERVALL_S + CS.RAEUM_INTERVALL_S < CS.HOECHSTDAUER_S
    assert verdict_cache.DEFAULT_TTL == cache.DEFAULT_TTL == CS.ABLAUF_S


# --------------------------------------------------------------------------
# Anmeldung und Schleife
# --------------------------------------------------------------------------

def test_anmelden_gibt_dasselbe_objekt_zurueck(monkeypatch):
    monkeypatch.setattr(CS, "_leeren", [])
    d = {"claim": 1}
    assert CS.claim_speicher(d) is d
    CS.leere()
    assert d == {}


def test_ein_fehler_verschont_die_uebrigen_speicher_nicht(monkeypatch):
    def kaputt():
        raise RuntimeError("x")
    d = {"claim": 1}
    monkeypatch.setattr(CS, "_leeren", [kaputt, d.clear])
    CS.leere()
    assert d == {}


def test_main_startet_die_schleife():
    """Ohne diesen Aufruf räumt niemand — am Text geprüft, main.py lädt Modelle."""
    q = (BACKEND / "main.py").read_text(encoding="utf-8")
    i = q.index("async def claim_speicher_raeumen_starten")
    assert '@app.on_event("startup")' in q[i - 40:i]
    assert "asyncio.create_task(_claim_speicher.raeume_regelmaessig())" in q[i:i + 250]


# --------------------------------------------------------------------------
# Modelle
# --------------------------------------------------------------------------

class _Tokenizer:
    def __init__(self):
        self.geleert = 0
        self.tokenizer = self.backend_tokenizer = self.model = self

    def _clear_cache(self):
        self.geleert += 1


def test_wort_cache_des_tokenizers_wird_geleert(monkeypatch):
    t = _Tokenizer()
    monkeypatch.setattr(_st_model, "_model", t)
    _st_model.leere_wort_cache()
    assert t.geleert == 1


def test_wort_cache_ohne_modell_ist_kein_fehler(monkeypatch):
    monkeypatch.setattr(_st_model, "_model", None)
    _st_model.leere_wort_cache()


def test_der_image_bau_prueft_das_leeren_am_echten_modell():
    """``_clear_cache`` ist keine offizielle Schnittstelle. Fällt sie bei einem
    Upgrade weg, soll der Bau scheitern, nicht die Räumung still ausfallen."""
    docker = (BACKEND / "Dockerfile").read_text(encoding="utf-8")
    (gate,) = re.findall(r"^RUN HF_HUB_OFFLINE=1 python -c .*$", docker, re.M)
    assert "leere_wort_cache()" in gate


def test_spacy_vergisst_die_woerter_nach_der_pruefung(monkeypatch):
    """Die Pipeline läuft innerhalb von ``memory_zone`` und ohne Lemmatizer
    (der merkt sich Grundformen, und niemand liest sie)."""
    from contextlib import contextmanager

    from services import ner
    ablauf = []

    class Doc:
        ents = ()
        noun_chunks = ()

    class Nlp:
        @contextmanager
        def memory_zone(self):
            ablauf.append("auf")
            yield
            ablauf.append("zu")

        def __call__(self, text, disable=()):
            ablauf.append(("text", tuple(disable)))
            return Doc()

    monkeypatch.setattr(ner, "_nlp_de", Nlp())
    monkeypatch.setattr(ner, "_nlp_en", Nlp())
    ner.enrich_entities("Der Nachbar ist nicht da", {"entities": []})
    assert ablauf == ["auf", ("text", ("lemmatizer",)), "zu"]


# --------------------------------------------------------------------------
# Ein Treffer im Zwischenspeicher verrät keine fremde Eingabe
# --------------------------------------------------------------------------

def test_treffer_enthaelt_nicht_den_wortlaut_der_frueheren_eingabe(uhr, monkeypatch):
    np = pytest.importorskip("numpy")
    monkeypatch.setattr(verdict_cache, "_embed", lambda text: np.array([1.0, 0.0]))
    verdict_cache.put("Mein Nachbar Hubert sagt, Spinat ist gesund",
                      {"verdict": "true", "confidence": 0.9})
    treffer = verdict_cache.get("Sagt mein Nachbar Hubert, Spinat ist gesund?")
    assert treffer["_cache_hit"]["type"] == "semantic"
    assert "hubert" not in json.dumps(treffer).lower()


def test_raeum_schleife_ruft_beides_auf(monkeypatch):
    """Alle 20 s räumen, alle 10 min leeren — an der echten Schleife gezählt."""
    gezaehlt = {"raeumen": 0, "leeren": 0, "tokenizer": 0}
    vor = [0.0]
    echt = time.monotonic
    echt_sleep = asyncio.sleep

    async def schnell(s):
        vor[0] += s
        if vor[0] > 1800:
            raise asyncio.CancelledError
        await echt_sleep(0)

    def zaehle(k):
        def f():
            gezaehlt[k] += 1
        return f
    monkeypatch.setattr(CS, "_raeumen", [zaehle("raeumen")])
    monkeypatch.setattr(CS, "_leeren", [zaehle("leeren")])
    monkeypatch.setattr(_st_model, "leere_wort_cache", zaehle("tokenizer"))
    monkeypatch.setattr(time, "monotonic", lambda: echt() + vor[0])
    monkeypatch.setattr(asyncio, "sleep", schnell)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(CS.raeume_regelmaessig())
    assert gezaehlt == {"raeumen": 90, "leeren": 3, "tokenizer": 3}
