"""Messlaeufe erschoepfen das Mistral-Monatslimit nicht mehr unbemerkt.

Am 26.12.2026 lehnte Mistral ab 14:25 UTC alles ab (402, Code 2300). Prod und
Messlaeufe teilen sich den Schluessel, evidora.eu pruefte bis zur Anhebung
nichts mehr. Zwei Dinge fehlten:

1. Niemand hatte den Verbrauch zusammengerechnet -> ``verbrauch.py``. Es nennt
   auch, was es nicht zaehlen kann.
2. Das Laufskript machte nach der ersten Ablehnung weiter, 54 von 78 Aufrufen
   scheiterten nacheinander -> ``synthese_lauf.py`` und ``synthese_lauf.sh``.
   ``analyse_lauf.py`` tat dasselbe und versuchte jede Eingabe zweimal.

Modellfrei: Mistral ist ein ``httpx.MockTransport`` bzw. eine Attrappe, ssh, scp
und docker sind Attrappen im PATH. Kein Netz, kein Server.
"""

import asyncio
import datetime as dt
import json
import logging
import os
import re
import stat
import subprocess
import sys
from collections import Counter

import httpx
import pytest

TOOLS = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "tools", "messung")
sys.path.insert(0, TOOLS)

import analyse_lauf as al           # noqa: E402
import synthese_lauf as sl          # noqa: E402
import verbrauch as vb              # noqa: E402
from services import claim_analyzer, ollama   # noqa: E402

ECHTER_CLIENT = httpx.AsyncClient
LIMIT = "MISTRAL_CREDITS_EXHAUSTED"
USAGE = ("llm_usage kind=synthesis model=m attempt=1 streamed=yes prompt_tokens=1000 "
         "cached_tokens=900 reasoning_tokens=0 completion_tokens=50 total_tokens=1050")


def nachrichten(n):
    return [{"id": f"c_{i}", "messages": [{"role": "system", "content": "S" * 300},
                                          {"role": "user", "content": "U" * 10}]} for i in range(n)]


def zeilen(pfad):
    return [json.loads(z) for z in pfad.read_text(encoding="utf-8").splitlines()]


# --- synthese_lauf.py: Abbruch und Fortsetzen ---------------------------------

def test_nach_der_ersten_ablehnung_startet_kein_aufruf_mehr():
    """Der Vorfall: 78 Aufrufe, nach 24 ist das Limit erreicht."""
    gerufen, geschrieben = [], []

    async def rufe(messages):
        gerufen.append(1)
        nr = len(gerufen)
        await asyncio.sleep(0)
        if nr > 24:
            raise ValueError(LIMIT)
        return "{}"

    stand = asyncio.run(sl.lauf(sl.offene(nachrichten(78), 1, set()), rufe, geschrieben.append, parallel=2))
    assert stand["ok"] == 24
    assert stand["fehler"] <= 2, "nur was schon lief, darf noch scheitern"
    assert len(gerufen) == stand["ok"] + stand["fehler"] == len(geschrieben)
    assert stand["nicht_gestartet"] == 78 - len(gerufen)
    assert LIMIT in stand["abbruch"]


def test_was_schon_laeuft_wird_fertig_und_gespeichert():
    geschrieben = []

    async def rufe(messages):
        if messages[0]["content"] == "langsam":
            await asyncio.sleep(0.02)
            return "bezahlt"
        raise ValueError(LIMIT)

    auftraege = [({"id": i, "messages": [{"content": i}]}, 1) for i in ("langsam", "abgelehnt", "nie")]
    stand = asyncio.run(sl.lauf(auftraege, rufe, geschrieben.append, parallel=2))
    assert {z["id"]: z["content"] for z in geschrieben} == {"langsam": "bezahlt", "abgelehnt": None}
    assert stand["nicht_gestartet"] == 1


def test_ein_anderer_fehler_bricht_nicht_ab():
    async def rufe(messages):
        raise RuntimeError("502")

    stand = asyncio.run(sl.lauf(sl.offene(nachrichten(5), 1, set()), rufe, lambda z: None))
    assert (stand["fehler"], stand["nicht_gestartet"], stand["abbruch"]) == (5, 0, None)


def test_fertig_ist_nur_eine_zeile_mit_inhalt(tmp_path):
    p = tmp_path / "synthese.jsonl"
    p.write_text("\n".join([
        json.dumps({"id": "c_0", "lauf": 1, "content": "{}"}),
        json.dumps({"id": "c_1", "lauf": 1, "content": None, "fehler": LIMIT}),
        '{"id": "c_2", "lauf": 1, "content": "abgeschn',
    ]), encoding="utf-8")
    offen = sl.offene(nachrichten(3), 2, sl.fertige(str(p)))
    assert [(n["id"], lauf) for n, lauf in offen] == [
        ("c_1", 1), ("c_2", 1), ("c_0", 2), ("c_1", 2), ("c_2", 2)]


def test_doppelte_ids_werden_abgelehnt():
    """Sonst gaelte die zweite Nachricht nach der ersten als erledigt."""
    with pytest.raises(ValueError):
        sl.offene(nachrichten(2) + nachrichten(1), 1, set())


# --- synthese_lauf.py gegen den echten services/ollama.py ----------------------

def _mistral(monkeypatch, antworten):
    """Haengt ``httpx`` an eine Attrappe; ``antworten(nr)`` -> httpx.Response."""
    gerufen = []

    def antwort(request):
        gerufen.append(json.loads(request.content))
        return antworten(len(gerufen))

    monkeypatch.setattr(ollama.httpx, "AsyncClient",
                        lambda **kw: ECHTER_CLIENT(transport=httpx.MockTransport(antwort), **kw))
    monkeypatch.setattr(ollama, "MISTRAL_API_KEY", "attrappe")
    return gerufen


def _strom(_nr=None):
    teile = [{"choices": [{"delta": {"content": '{"verdict": "true"}'}}]},
             {"choices": [], "usage": {"prompt_tokens": 1000, "completion_tokens": 50, "total_tokens": 1050,
                                       "prompt_tokens_details": {"cached_tokens": 900}}}]
    return httpx.Response(200, text="".join(f"data: {json.dumps(t)}\n\n" for t in teile) + "data: [DONE]\n\n")


@pytest.mark.parametrize("status", [402, 429, 401])
def test_der_echte_client_loest_den_abbruch_aus_und_der_status_steht_dabei(tmp_path, monkeypatch, capsys, status):
    """Bindet ABBRUCH_BEI an die Fehlertexte in services/ollama.py. 402 und 429
    tragen dort denselben Text; nur http_status unterscheidet sie."""
    (tmp_path / "nachrichten.json").write_text(json.dumps(nachrichten(10)), encoding="utf-8")
    gerufen = _mistral(monkeypatch, lambda nr: _strom() if nr <= 3 else httpx.Response(status, json={}))

    assert sl.main([str(tmp_path), "--parallel", "1"]) == sl.ENDE_LIMIT
    assert len(gerufen) == 4
    z = zeilen(tmp_path / "synthese.jsonl")
    assert [x["http_status"] for x in z] == [200, 200, 200, status]
    assert [len(x["usage"]) for x in z] == [1, 1, 1, 0]
    assert vb.tokens(z[0]["usage"][0]) == ("synthesis", 1000, 900, 50)
    assert f"HTTP {status}" in capsys.readouterr().out

    # Zweiter Start: nur die sieben fehlenden, die Fehlerzeile bleibt stehen.
    gerufen = _mistral(monkeypatch, _strom)
    assert sl.main([str(tmp_path), "--parallel", "1"]) == sl.ENDE_OK
    assert len(gerufen) == 7
    z = zeilen(tmp_path / "synthese.jsonl")
    assert len(z) == 11 and len({x["id"] for x in z if x["content"]}) == 10
    assert all(len(x["usage"]) == 1 for x in z if x["content"])


# --- analyse_lauf.py -----------------------------------------------------------

def _eingaben(n):
    return [{"id": str(i), "claim": f"Behauptung {i}"} for i in range(n)]


def _ohne_warten(monkeypatch):
    """Ersetzt die Wartezeiten; die Liste sagt, worauf gewartet wurde."""
    gewartet, echt = [], asyncio.sleep

    async def sofort(sekunden):
        if sekunden:
            gewartet.append(sekunden)
        await echt(0)

    monkeypatch.setattr(asyncio, "sleep", sofort)
    return gewartet


def test_analyse_nach_der_ersten_ablehnung_startet_keine_eingabe_mehr(monkeypatch):
    """78 Eingaben, nach 24 Aufrufen ist das Limit erreicht. Der alte Stand rief
    132-mal: jede der 54 abgelehnten Eingaben zweimal."""
    gewartet = _ohne_warten(monkeypatch)
    gerufen, geschrieben = [], []

    async def analysiere(claim):
        gerufen.append(claim)
        nr = len(gerufen)
        await asyncio.sleep(0)
        if nr > 24:
            raise ValueError(LIMIT)
        return {"claim": claim}

    stand = asyncio.run(al.lauf(_eingaben(78), analysiere, geschrieben.append))
    assert len(gerufen) <= 24 + al.PARALLEL, "nur was schon lief, darf noch scheitern"
    assert gewartet == [], "eine Ablehnung wird nicht wiederholt"
    z = [json.loads(x) for x in geschrieben]
    assert sum(x["analysis"] is not None for x in z) == 24
    assert len(z) == len(gerufen) and stand["nicht_gestartet"] == 78 - len(z)
    assert LIMIT in stand["abbruch"]


def test_analyse_was_schon_laeuft_wird_fertig(monkeypatch):
    monkeypatch.setattr(al, "PARALLEL", 2)
    geschrieben = []

    async def analysiere(claim):
        if claim == "Behauptung 0":
            await asyncio.sleep(0.02)
            return {"bezahlt": True}
        raise ValueError(LIMIT)

    stand = asyncio.run(al.lauf(_eingaben(3), analysiere, geschrieben.append))
    assert {x["id"]: x["analysis"] for x in map(json.loads, geschrieben)} == {"0": {"bezahlt": True}, "1": None}
    assert stand["nicht_gestartet"] == 1


def test_analyse_nach_dem_abbruch_kein_zweiter_versuch(monkeypatch):
    """Wer wegen eines anderen Fehlers gerade wartet, ruft danach nicht mehr an."""
    monkeypatch.setattr(al, "PARALLEL", 2)
    _ohne_warten(monkeypatch)
    gerufen, geschrieben = [], []

    async def analysiere(claim):
        gerufen.append(claim)
        raise RuntimeError("502") if claim == "Behauptung 0" else ValueError(LIMIT)

    asyncio.run(al.lauf(_eingaben(2), analysiere, geschrieben.append))
    assert gerufen == ["Behauptung 0", "Behauptung 1"]
    assert "502" in {x["id"]: x["fehler"] for x in map(json.loads, geschrieben)}["0"]


def _analyse_main(tmp_path, monkeypatch, n):
    pfad = tmp_path / "eingaben.json"
    pfad.write_text(json.dumps(_eingaben(n)), encoding="utf-8")
    monkeypatch.setattr(sys, "argv", ["analyse_lauf.py", str(pfad)])
    monkeypatch.setattr(sys, "path", list(sys.path))
    monkeypatch.setattr(al, "PARALLEL", 1)
    # main() legt eine Huelle um den Filter; monkeypatch stellt das Original wieder her.
    monkeypatch.setattr(claim_analyzer, "jahre_nachfiltern", claim_analyzer.jahre_nachfiltern)
    return al.main()


def _analyse_antwort(inhalt='{"claim": "x", "entities": []}'):
    return httpx.Response(200, json={
        "choices": [{"message": {"content": inhalt}}],
        "usage": {"prompt_tokens": 1900, "completion_tokens": 200, "total_tokens": 2100}})


@pytest.mark.parametrize("status", [402, 429, 401])
def test_analyse_mit_dem_echten_dienst_bricht_ab_und_schreibt_tokens_mit(tmp_path, monkeypatch, capsys, status):
    gewartet = _ohne_warten(monkeypatch)
    gerufen = _mistral(monkeypatch, lambda nr: _analyse_antwort() if nr <= 3 else httpx.Response(status, json={}))
    assert _analyse_main(tmp_path, monkeypatch, 10) == 3
    assert len(gerufen) == 4 and gewartet == []

    aus = capsys.readouterr()
    z = [json.loads(x) for x in aus.out.splitlines()]      # stdout bleibt reines JSONL
    assert [x["http_status"] for x in z] == [200, 200, 200, status]
    assert [x["analysis"] is None for x in z] == [False, False, False, True]
    assert f"HTTP {status}" in aus.err and "6 von 10" in aus.err
    assert f"LLM API error: {status}" in aus.err, "Fehler des Dienstes bleiben auf stderr sichtbar"

    # verbrauch.py zaehlt die drei bezahlten Aufrufe und die eine Ablehnung.
    (tmp_path / "mess").mkdir()
    (tmp_path / "mess" / "analyse.jsonl").write_text(aus.out, encoding="utf-8")
    m = vb.messlaeufe_lesen(str(tmp_path / "mess"), z[0]["zeit_utc"][:7])
    assert m["summe"].arten == {"analysis": Counter(aufrufe=3, eingabe=5700, cache=0, ausgabe=600)}
    assert m["ohne"] == Counter({vb.MIT_FEHLER if status == 401 else vb.ABGELEHNT: 1})


def test_analyse_erkennt_die_ablehnung_hinter_der_notfall_antwort(tmp_path, monkeypatch, capsys):
    """Erste Antwort kein JSON, der zweite Modellaufruf wird abgelehnt: analyze_claim
    faengt das ab und liefert die Notfall-Antwort. Sie ist kein Ergebnis."""
    _ohne_warten(monkeypatch)
    gerufen = _mistral(monkeypatch, lambda nr: _analyse_antwort("kein JSON") if nr == 1
                       else httpx.Response(402, json={}))
    assert _analyse_main(tmp_path, monkeypatch, 5) == 3
    assert len(gerufen) == 2
    z = [json.loads(x) for x in capsys.readouterr().out.splitlines()]
    assert len(z) == 1 and z[0]["analysis"] is None and LIMIT in z[0]["fehler"]
    assert len(z[0]["usage"]) == 1, "der erste Aufruf ist bezahlt"


def test_analyse_ohne_ablehnung_laeuft_durch(tmp_path, monkeypatch, capsys):
    """Auch die Notfall-Antwort nach zwei unlesbaren Antworten bleibt ein Ergebnis."""
    gerufen = _mistral(monkeypatch, lambda nr: _analyse_antwort("kein JSON" if nr <= 2 else '{"claim": "x"}'))
    assert _analyse_main(tmp_path, monkeypatch, 3) == 0
    assert len(gerufen) == 4
    z = [json.loads(x) for x in capsys.readouterr().out.splitlines()]
    assert [bool(x["analysis"].get("_fallback")) for x in z] == [True, False, False]
    assert [x["fehler"] for x in z] == [None] * 3


def test_import_laedt_kein_backend():
    """Beide Werkzeuge laufen lokal mit Python 3.9 und ohne Backend-Pakete."""
    kopf = open(sl.__file__, encoding="utf-8").read().split("def main", 1)[0]
    assert "services.ollama as" not in kopf
    assert not re.search(r"^\s*(from|import) services", open(vb.__file__, encoding="utf-8").read(), re.M)


# --- verbrauch.py: Prod -------------------------------------------------------

HEUTE = dt.date(2026, 12, 5)


def _ssh(ausgabe, code=0, gesehen=None):
    def lauf(args, **kw):
        if gesehen is not None:
            gesehen.append(args)
        return subprocess.CompletedProcess(args, code, stdout=ausgabe, stderr="Permission denied" if code else "")
    return lauf


PROD = "\n".join([
    "backend.log", "backend.log.2026-11-30", "backend.log.2026-12-01", "backend.log.2026-12-03", "===",
    f"2026-11-30 10:00:00,000 INFO evidora: {USAGE}",
    f"2026-12-01 10:00:00,000 INFO evidora: {USAGE}",
    f"2026-12-04 23:59:00,000 INFO evidora: {USAGE}",
    "2026-12-05 08:00:00,000 INFO evidora: llm_usage kind=analysis model=m attempt=1 streamed=no tokens=unbekannt",
]) + "\n"


def test_prod_wird_je_art_summiert_und_luecken_werden_benannt():
    p = vb.prod_lesen("u@h", "2026-12", HEUTE, lauf=_ssh(PROD))
    assert p["summe"].gesamt() == Counter(aufrufe=2, eingabe=2000, cache=1800, ausgabe=100)
    assert p["ohne"] == 1
    # Der 4.12. steht noch im laufenden backend.log, der 2.12. fehlt wirklich.
    assert p["tage_ohne_log"] == ["2026-12-02"]


def test_nur_die_zaehlerzeilen_verlassen_den_server():
    gesehen = []
    vb.prod_lesen("u@h", "2026-12", HEUTE, lauf=_ssh(PROD, gesehen=gesehen))
    befehl = gesehen[0][-1]
    assert "grep -ah '^2026-12-.* llm_usage '" in befehl
    assert "cat " not in befehl and "docker" not in befehl


def test_das_echte_logformat_wird_gelesen(caplog):
    """Aendert jemand die Zeile in services/ollama.py, faellt es hier auf und nicht
    erst als zu kleine Summe."""
    with caplog.at_level(logging.INFO, logger="evidora"):
        ollama._log_usage("analysis", "m", {"prompt_tokens": 7, "completion_tokens": 3,
                                            "prompt_tokens_details": {"cached_tokens": 5}})
        ollama._log_usage("analysis", "m", None)
    mit, ohne = [r.getMessage() for r in caplog.records]
    assert vb.tokens(mit) == ("analysis", 7, 5, 3)
    assert vb.tokens(ohne) is None


# --- verbrauch.py: Messlaeufe -------------------------------------------------

def _schreibe(pfad, eintraege, monat="2026-12"):
    pfad.parent.mkdir(parents=True, exist_ok=True)
    pfad.write_text("".join((e if isinstance(e, str) else json.dumps(e)) + "\n" for e in eintraege),
                    encoding="utf-8")
    t = dt.datetime.fromisoformat(f"{monat}-15T12:00:00+00:00").timestamp()
    os.utime(pfad, (t, t))


def _syn(i, usage=(USAGE,), fehler=None, zeit="2026-12-26 10:00:00"):
    return {"id": str(i), "lauf": 1, "content": None if fehler else "{}", "fehler": fehler,
            "zeit_utc": zeit, "usage": list(usage)}


def test_messlaeufe_werden_am_feld_erkannt_nicht_am_dateinamen(tmp_path):
    """25,0 von 49,5 Mio Eingabe-Tokens im Dezember 2026 standen in Dateien, die nicht
    synthese*.jsonl heissen, im Feld ``aufrufe`` und ohne Uhrzeit."""
    _schreibe(tmp_path / "a" / "synthese.jsonl", [_syn(1), _syn(2, zeit="2026-11-30 23:59:59")])
    _schreibe(tmp_path / "a" / "r_synthese.jsonl", [_syn(3)])
    analyse = {"id": "x", "analysis": {}, "dauer_s": 1.0, "aufrufe": [
        {"kind": "analysis", "prompt_tokens": 2400, "completion_tokens": 240, "cached_tokens": 0}] * 2}
    _schreibe(tmp_path / "b" / "out_V3_L1.jsonl", [analyse])
    _schreibe(tmp_path / "b" / "out_alt.jsonl", [analyse], monat="2026-11")
    m = vb.messlaeufe_lesen(str(tmp_path), "2026-12")
    assert m["summe"].arten == {"synthesis": Counter(aufrufe=2, eingabe=2000, cache=1800, ausgabe=100),
                                "analysis": Counter(aufrufe=2, eingabe=4800, cache=0, ausgabe=480)}
    assert (m["dateien"], m["nach_dateidatum"], sum(m["ohne"].values())) == (3, 1, 0)


def test_zeilen_ohne_usage_werden_nach_grund_gezaehlt(tmp_path):
    _schreibe(tmp_path / "synthese.jsonl", [
        _syn(1), _syn(2, usage=(), fehler=f"ValueError('{LIMIT}')"), _syn(3, usage=(), fehler=f"ValueError('{LIMIT}')"),
        _syn(4, usage=(), fehler="ReadTimeout('')"), _syn(5, usage=()),
        _syn(6, usage=("llm_usage kind=synthesis model=m attempt=1 streamed=yes tokens=unbekannt",)),
        '{"id": "7", "lauf'])
    _schreibe(tmp_path / "analyse.jsonl", [{"id": "1", "analysis": {}, "fehler": None, "dauer_s": 2.0}])
    # Prod-Pruefung und Auswertung sind keine Messlaeufe: Prod steht im Prod-Log.
    _schreibe(tmp_path / "prod.jsonl", [{"id": "1", "verdict": "true", "dauer_s": 9.0, "zeit_utc": "2026-12-26 10:00:00"}])
    _schreibe(tmp_path / "qa_V3_L1.jsonl", [{"id": "1", "analysis": {}, "fehler": None}])
    m = vb.messlaeufe_lesen(str(tmp_path), "2026-12")
    assert m["summe"].gesamt()["aufrufe"] == 1
    assert m["ohne"] == Counter({vb.ABGELEHNT: 2, vb.MIT_FEHLER: 1, vb.OHNE_ANGABE: 3})
    assert m["unlesbar"] == 1
    text = vb.bericht("2026-12", None, m, None)
    for erwartet in ("2 Zeilen abgelehnt", "1 Zeilen mit anderem Fehler", "3 Zeilen ohne Tokenangabe", "1 Zeilen unlesbar"):
        assert erwartet in text


def test_eine_kopie_zaehlt_einmal(tmp_path):
    for ordner in ("a", "kopie"):
        _schreibe(tmp_path / ordner / "synthese.jsonl", [_syn(1)])
    m = vb.messlaeufe_lesen(str(tmp_path), "2026-12")
    assert m["summe"].gesamt()["aufrufe"] == 1 and m["doppelt"] == 1


# --- verbrauch.py: Plan und Aufruf ----------------------------------------------

def test_der_plan_zaehlt_nur_was_noch_fehlt(tmp_path):
    p = tmp_path / "nachrichten.json"
    p.write_text(json.dumps(nachrichten(4)), encoding="utf-8")
    _schreibe(tmp_path / "synthese.jsonl", [_syn("c_0"), _syn("c_1", usage=(), fehler=LIMIT)])
    plan = vb.plan_aus_nachrichten(str(p), 2)
    assert plan["aufrufe"] == 7
    assert plan["eingabe"] == round(7 * 310 / 3.1) == 700
    assert plan["ausgabe"] == 7 * vb.AUSGABE_JE_AUFRUF


def test_der_bericht_nennt_prod_messlaeufe_plan_und_summe(tmp_path, capsys):
    _schreibe(tmp_path / "synthese.jsonl", [_syn(1)])
    jetzt = dt.datetime(2026, 12, 5, 12, tzinfo=dt.timezone.utc)
    aufruf = ["--ordner", str(tmp_path), "--ssh", "u@h", "--aufrufe", "10", "--je-aufruf", "2400"]
    assert vb.main(aufruf, lauf=_ssh(PROD), jetzt=jetzt) == 0
    reihen = {z[:24].strip(): z[24:].split() for z in capsys.readouterr().out.splitlines()}
    assert reihen["Prod"] == ["2", "2.000", "1.800", "100"]
    assert reihen["Messläufe"] == ["1", "1.000", "900", "50"]
    assert reihen["Summe"] == ["3", "3.000", "2.700", "150"]
    assert reihen["Geplant (geschätzt)"] == ["10", "24.000", "?", "5.000"]
    assert reihen["Summe mit Plan"] == ["13", "27.000", "?", "5.150"]


def test_ohne_prod_logs_ist_die_summe_nicht_vollstaendig(tmp_path, capsys):
    assert vb.main(["--ordner", str(tmp_path), "--ssh", "u@h"], lauf=_ssh("", code=255)) == 3
    aus = capsys.readouterr()
    assert "NICHT LESBAR" in aus.out and "Permission denied" in aus.err
    assert "Stimmt der Ordner?" in aus.out


@pytest.mark.parametrize("argumente", [
    ["--monat", "12/2026"], ["--monat", "2026-12'; rm -r x"], ["--aufrufe", "5"], ["--ordner", "/gibt/es/nicht"]])
def test_falsche_aufrufe_enden_vor_dem_server(argumente, tmp_path):
    def nie(*a, **kw):
        raise AssertionError("ssh wurde gerufen")
    with pytest.raises(SystemExit) as ex:
        vb.main(["--ordner", str(tmp_path), "--ssh", "u@h"] + argumente, lauf=nie)
    assert ex.value.code == 2


# --- synthese_lauf.sh: das ganze Skript mit nachgestelltem Server ----------------

SSH = """while [ "$1" = -o ]; do shift 2; done
shift; befehl="$*"
case "$befehl" in *llm_usage*) [ -z "${SSH_LOG_KAPUTT:-}" ] || exit 255;; esac
exec bash -c "${befehl//\\/opt\\/Evidora\\/website/$SERVER}"
"""
SCP = """shift; args=(); for a in "$@"; do args+=("${a#u@h:}"); done
case "$1" in u@h:*) [ -z "${SCP_HOLEN_KAPUTT:-}" ] || exit 1;; esac
exec cp "${args[@]}"
"""
DOCKER = """if [ "$1" = inspect ]; then echo "Backend: healthy, Neustarts 0"; exit 0; fi
echo start >> "$SERVER/starts"
while [ "$1" != timeout ]; do shift; done
shift 2; PYTHONPATH="$SERVER/app" exec "$@"
"""
OLLAMA = '''import logging, os
MISTRAL_MODEL = "m"
STAND = os.path.join(os.environ["SERVER"], "aufrufe")
async def chat_completion_streaming(messages, on_chunk, timeout, json_mode, kind):
    n = os.path.getsize(STAND) if os.path.exists(STAND) else 0
    open(STAND, "a").write("x")
    if n >= int(os.environ["LIMIT_NACH"]):
        raise ValueError("MISTRAL_CREDITS_EXHAUSTED")
    logging.getLogger("evidora").info("%s")
    return "{}"
''' % USAGE


@pytest.fixture
def buehne(tmp_path):
    """Attrappen fuer ssh, scp, flock, docker, dazu ein Messordner mit zehn Nachrichten."""
    bin_, server = tmp_path / "bin", tmp_path / "server"
    mess = tmp_path / "Documents" / "Evidora Dokumente" / "probe"
    for d in (bin_, server / "logs", server / "app" / "services", mess):
        d.mkdir(parents=True)
    for name, text in (("ssh", SSH), ("scp", SCP), ("docker", DOCKER), ("flock", 'shift 5; exec "$@"\n'),
                       ("python3", f'exec "{sys.executable}" "$@"\n')):
        (bin_ / name).write_text("#!/bin/bash\n" + text, encoding="utf-8")
        (bin_ / name).chmod(0o755)
    (server / "logs" / "backend.log").write_text("", encoding="utf-8")
    (server / "app" / "services" / "__init__.py").write_text("", encoding="utf-8")
    (server / "app" / "services" / "ollama.py").write_text(OLLAMA, encoding="utf-8")
    (mess / "nachrichten.json").write_text(json.dumps(nachrichten(10)), encoding="utf-8")

    def start(limit_nach, **umgebung):
        env = {**os.environ, "PATH": f"{bin_}:{os.environ['PATH']}", "HOME": str(tmp_path), "SERVER": str(server),
               "EVIDORA_SSH": "u@h", "LIMIT_NACH": str(limit_nach), **umgebung}
        return subprocess.run([os.path.join(TOOLS, "synthese_lauf.sh"), str(mess), "1", "1"],
                              env=env, capture_output=True, text=True, timeout=60)

    start.mess, start.server = mess, server
    return start


def test_das_skript_bricht_ab_und_holt_beim_zweiten_start_nach(buehne):
    r = buehne(limit_nach=4)
    assert r.returncode == 3, r.stderr
    assert "Geplant (geschätzt)" in r.stdout and "402" in r.stdout
    z = zeilen(buehne.mess / "synthese.jsonl")
    assert [bool(x["content"]) for x in z] == [True] * 4 + [False]

    r = buehne(limit_nach=99)
    assert r.returncode == 0, r.stderr
    z = zeilen(buehne.mess / "synthese.jsonl")
    assert len(z) == 11 and len({x["id"] for x in z if x["content"]}) == 10
    assert (buehne.server / "aufrufe").stat().st_size == 5 + 6, "erledigte ids wurden noch einmal bezahlt"
    assert (buehne.mess / "synthese.zeitfenster").read_text(encoding="utf-8").count("Start") == 2


def test_ohne_bekannten_verbrauch_startet_nichts(buehne):
    r = buehne(limit_nach=99, SSH_LOG_KAPUTT="1")
    assert r.returncode == 2 and "kein Start" in r.stderr
    assert not (buehne.server / "starts").exists()


def test_scheitert_das_holen_bleibt_das_ergebnis_auf_dem_server(buehne):
    r = buehne(limit_nach=99, SCP_HOLEN_KAPUTT="1")
    assert r.returncode == 5
    fern = re.search(r"/tmp/synthese\.\w+", r.stderr).group(0)
    try:
        assert os.path.exists(f"{fern}/synthese.jsonl")
    finally:
        subprocess.run(["rm", "-r", fern], check=True)


def test_das_skript_ist_ausfuehrbar():
    assert os.stat(os.path.join(TOOLS, "synthese_lauf.sh")).st_mode & stat.S_IXUSR
