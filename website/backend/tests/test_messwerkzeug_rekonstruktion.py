"""Der Nachbau der Modell-Nachricht (tools/messung/rekonstruktion.py) ist vollstaendig.

Anlass (26.12.2026, Messung zu PR 348): Die Belege in der Prod-Antwort sind fuer den
Export bereinigt, der ``kernsatz_fuer_synthesizer`` fehlt darin. Das Skript holte ihn
zurueck, indem es die Dienste lokal noch einmal laufen liess, fand dabei aber Fakten
nicht, die auf Prod nur ueber den Modell-Rueckfall (Cosine) gekommen waren. Ihr Kernsatz
fehlte still. Mit so einem Prompt ordnete das Modell in 6 von 9 Laeufen eine Zahl der
falschen Schulstufe zu, mit dem vollstaendigen in 0 von 9.

Kein Modell, kein Netz: Der Rueckfall wird durch eine feste Auswahl ersetzt.
"""

import asyncio
import copy
import glob
import json
import logging
import os
import sys

import pytest

BACKEND = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(BACKEND, "tools", "messung"))
sys.path.insert(0, BACKEND)

import rekonstruktion as R                                            # noqa: E402
import services._topic_match as TM                                    # noqa: E402
import services.synthesizer as S                                      # noqa: E402
from services import eurobarometer, iqs_bildung                       # noqa: E402
from services._export_sanitize import sanitize_sources_for_export     # noqa: E402

CLAIM = "Der Himmel ist an manchen Tagen gelb"          # trifft keinen Fakt exakt
KERN = "Kernsatz fuer synthesizer:"

# Kernsaetze, die der Nachbau nicht kennen muss. Wer hier etwas eintraegt, begruendet es.
OHNE_ZWEITEN_DURCHGANG = {
    # eigener Abgleich ohne Modell-Rueckfall: der erste Durchgang findet, was Prod fand
    "arda.json", "at_factbook.json", "climate_action_tracker.json",
    # der Dienst gibt den Kernsatz nie (medientransparenz: nur bei Regierungs-Claims) aus
    "education_dach.json", "eu_crime.json", "transport_at.json", "medientransparenz.json",
}


def _analyse(claim=CLAIM):
    return {"claim": claim, "original_claim": claim, "entities": [], "category": "x"}


def _wie_auf_prod(quellen, claim=CLAIM):
    """Das result-Objekt der SSE-Antwort: Belege bereinigt, wie in main.py."""
    return {"raw_sources": sanitize_sources_for_export(quellen), "analysis": _analyse(claim)}


def _soll(quellen, claim=CLAIM):
    """Der Prompt aus den Originaltexten, ohne das Werkzeug gebaut."""
    halt = {}

    async def fang(messages, **_):
        halt["m"] = messages
        raise RuntimeError("fertig")
    alt = S.rerank_results, S.chat_completion
    S.rerank_results, S.chat_completion = (lambda c, s: s), fang
    try:
        asyncio.run(S.synthesize_results(claim, _analyse(claim), copy.deepcopy(quellen), lang="de"))
    except RuntimeError:
        pass
    finally:
        S.rerank_results, S.chat_completion = alt
    return halt["m"]


def _ueber_den_rueckfall(monkeypatch, suche, wahl):
    """Ergebnis eines Dienstes, dessen Fakt NUR der Modell-Rueckfall liefert."""
    gerufen = []

    def rueckfall(claim, paare, **_):
        gerufen.append(claim)
        return [f for f, _ in paare if wahl(f)][:1]
    with monkeypatch.context() as m:
        m.setattr(TM, "_backup_best_matches", rueckfall)
        antwort = asyncio.run(suche(_analyse()))
    assert gerufen, "der Fakt kam nicht ueber den Rueckfall, der Test prueft nichts"
    assert len(antwort["results"]) == 1
    return antwort


# --- Der Fehler vom 26.12.2026 -------------------------------------------------

def test_ein_fakt_nur_ueber_den_rueckfall_behaelt_seinen_kernsatz(monkeypatch):
    antwort = _ueber_den_rueckfall(monkeypatch, iqs_bildung.search_iqs_bildung,
                                   lambda f: "SPF-Bestand" in f.get("headline", ""))
    assert KERN in antwort["results"][0]["display_value"]
    frame = _wie_auf_prod([antwort])
    assert KERN not in json.dumps(frame, ensure_ascii=False)

    messages, _ = asyncio.run(R.nachricht(frame, CLAIM))
    assert KERN in messages[1]["content"], "Kernsatz fehlt im nachgebauten Prompt"
    assert messages == _soll([antwort])


def test_auch_dienste_mit_allgemeiner_feldschleife_behalten_den_kernsatz():
    """Im Code von eurobarometer.py steht das Wort Kernsatz nicht. Die alte Dienstliste
    suchte danach und liess den Dienst aus, auch bei exakten Treffern."""
    claim = "Das Vertrauen in die EU ist laut Eurobarometer 2024 auf dem höchsten Stand seit 2007"
    antwort = asyncio.run(eurobarometer.search_eurobarometer(_analyse(claim)))
    assert any(KERN in r["display_value"] for r in antwort["results"])
    messages, _ = asyncio.run(R.nachricht(_wie_auf_prod([antwort], claim), claim))
    assert KERN in messages[1]["content"]
    assert messages == _soll([antwort], claim)


def _kernsaetze(knoten):
    if isinstance(knoten, dict):
        for k, v in knoten.items():
            if k == "kernsatz_fuer_synthesizer" and isinstance(v, str) and v.strip():
                yield v.strip()
            else:
                yield from _kernsaetze(v)
    elif isinstance(knoten, list):
        for v in knoten:
            yield from _kernsaetze(v)


def test_jeder_kernsatz_der_datendateien_ist_auffindbar():
    """Haelt das Werkzeug vollstaendig, wenn ein neuer Dienst dazukommt oder einer
    seine Ausgabe kappt (oeif_zara gab nur 5 von 21 Fakten her)."""
    bekannt = "\n".join(asyncio.run(R.zuordnung(_analyse())).originale.values())
    gesehen, fehlt = 0, {}
    for p in glob.glob(os.path.join(BACKEND, "data", "*.json")):
        name = os.path.basename(p)
        with open(p, encoding="utf-8") as f:
            saetze = list(_kernsaetze(json.load(f)))
        gesehen += len(saetze)
        offen = [s[:80] for s in saetze if s not in bekannt]
        if offen and name not in OHNE_ZWEITEN_DURCHGANG:
            fehlt[name] = offen
    assert gesehen > 500, "Die Suche nach Kernsaetzen findet zu wenig"
    assert not fehlt


# --- Laut statt still ------------------------------------------------------------

def _mit_fremdem_text():
    z = asyncio.run(R.zuordnung(_analyse()))
    quelle = next(q for q, feld, _ in z.originale if q.startswith("IQS") and feld == "display_value")
    return {"raw_sources": [{"source": quelle, "results": [
        {"indicator_name": "Fakt aus einem anderen Codestand", "display_value": "Diesen Text gibt es nicht."}]}],
        "analysis": _analyse()}


def test_ein_text_ohne_original_bricht_ab_und_nennt_die_stelle():
    with pytest.raises(R.NichtZugeordnet) as e:
        asyncio.run(R.nachricht(_mit_fremdem_text(), CLAIM))
    text = str(e.value)
    assert "Fakt aus einem anderen Codestand" in text and "display_value" in text
    assert CLAIM not in text, "Claim-Text gehoert in keine Meldung"


def test_trotzdem_bauen_meldet_auf_stderr(capsys):
    messages, info = asyncio.run(R.nachricht(_mit_fremdem_text(), CLAIM, streng=False))
    assert "Diesen Text gibt es nicht." in messages[1]["content"]
    assert [o["feld"] for o in info["nicht_zugeordnet"]] == ["display_value"]
    assert "WARNUNG" in capsys.readouterr().err


def test_live_quellen_und_originaltexte_loesen_keinen_alarm_aus(monkeypatch):
    original = _ueber_den_rueckfall(monkeypatch, iqs_bildung.search_iqs_bildung,
                                    lambda f: "SPF-Bestand" in f.get("headline", ""))
    frame = {"analysis": _analyse(), "raw_sources": [
        original,                                               # Ausgabe eines Branches, nicht bereinigt
        {"source": "Wikipedia", "results": [{"title": "T", "description": "live"}]},
        {"source": "Wikidata", "results": [{"title": "T", "description": "live"}]}]}
    _, info = asyncio.run(R.nachricht(frame, CLAIM))
    assert info["nicht_zugeordnet"] == []
    assert info["nicht_pruefbar"] == ["Wikidata"]               # kennt Direktiven, antwortet lokal nicht


# --- Keine Spuren, Aufruf von der Kommandozeile -------------------------------------

def test_nach_dem_lauf_ist_alles_wie_vorher():
    def stand():                    # socket nur ueber das Werkzeug: verglichen, nie benutzt
        return (iqs_bildung.find_matching_items, TM.find_matching_items, S.rerank_results, S.chat_completion,
                R.socket.socket.connect, R.socket.getaddrinfo, logging.root.manager.disable)
    vorher = stand()
    with pytest.raises(R.NichtZugeordnet):
        asyncio.run(R.nachricht(_mit_fremdem_text(), CLAIM))
    asyncio.run(R.nachricht({"raw_sources": [], "analysis": _analyse()}, CLAIM))
    assert stand() == vorher


def test_die_kommandozeile_schreibt_nur_vollstaendige_nachrichten(tmp_path, capsys):
    ein, aus = tmp_path / "erfassung.jsonl", tmp_path / "nachrichten.json"

    def lauf(frame, *mehr):
        ein.write_text(json.dumps({"id": "a", "claim": CLAIM, "frame": frame}) + "\n", encoding="utf-8")
        return asyncio.run(R._haupt(R._parser().parse_args([str(ein), str(aus), *mehr])))
    assert lauf(_mit_fremdem_text()) == 1 and not aus.exists()
    assert "ABGEBROCHEN" in capsys.readouterr().err
    assert lauf(_mit_fremdem_text(), "--trotzdem") == 0
    assert [x["id"] for x in json.loads(aus.read_text(encoding="utf-8"))] == ["a"]
