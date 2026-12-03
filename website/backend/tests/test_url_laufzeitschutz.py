"""Laufzeit-Schutz: bekannte tote Links erscheinen nicht als Link (Messung U, B1).

Gemessen am 1.12.2026 (`Evidora Dokumente/links_abrufbar_2026-12-01/`):
- Zwei geparkte tote Belege (Amnesty, BMF) standen 36 Tage lang als Link
  im Verdict; die Parkliste las kein Dienst.
- Die Quellenliste (`raw_sources`) prueft zur Laufzeit niemand: 382 von 422
  angezeigten Links in 20 Prod-Pruefungen.
- 2.914 ClaimReview-URLs auf toten Logically-Domains, eine live angezeigt.

Modellfrei, ohne Netz. `main.py` wird NICHT importiert (CLAUDE.md); die
Verdrahtung pruefen die Tests am Quelltext.
"""
import asyncio
import copy
import json
import sys
from pathlib import Path

import pytest

BACKEND = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BACKEND))

from services import _url_status as us  # noqa: E402

AMNESTY = "https://www.amnesty.org/en/documents/asa01/4030/2021/en/"
CDC = "https://www.cdc.gov/dotw/common-cold/index.html"
LOGICALLY = "https://www.logicallyfacts.com/en/fact-check/x"


def _status(tmp_path, tot=None, domains=None):
    p = tmp_path / "url_status.json"
    p.write_text(json.dumps({"tot": tot or {}, "tote_domains": domains or {}}))
    return str(p)


def _park(tmp_path, urls=()):
    p = tmp_path / "park.json"
    p.write_text(json.dumps({"tot": {u: {"grund": "x"} for u in urls}}))
    return str(p)


# --------------------------------------------------------------------------
# Was als tot gilt
# --------------------------------------------------------------------------

def test_nur_bestaetigte_befunde_werden_ausgeblendet(tmp_path):
    """Ein einzelner Waechter-Lauf kann ein Schluckauf sein."""
    s = _status(tmp_path, tot={CDC: {"bestaetigt": True},
                               "https://frisch.test/a": {"bestaetigt": False}})
    urls, hosts = us.lies(s, _park(tmp_path))
    assert urls == {CDC}


def test_geparkte_links_werden_immer_ausgeblendet(tmp_path):
    urls, _ = us.lies(_status(tmp_path), _park(tmp_path, [AMNESTY]))
    assert AMNESTY in urls


def test_die_echte_parkliste_wird_gelesen():
    """Die Datei, die bis heute kein Dienst las."""
    echt = json.loads((BACKEND / "tools" / "url_bekannt_tot.json").read_text())["tot"]
    urls, _ = us.lies(str(BACKEND / "data" / "_wartung" / "gibt-es-nicht.json"), us.PARK_PFAD)
    assert set(echt) <= urls and len(echt) >= 1


def test_tote_domain_nur_wenn_bestaetigt(tmp_path):
    s = _status(tmp_path, domains={"www.logicallyfacts.com": {"bestaetigt": True},
                                   "wackelt.test": {"bestaetigt": False}})
    _, hosts = us.lies(s, _park(tmp_path))
    assert hosts == {"www.logicallyfacts.com"}


@pytest.mark.parametrize("inhalt", ["", "kein json", "[]", '{"tot": []}'])
def test_kaputte_statusdatei_blendet_nichts_aus(tmp_path, inhalt):
    """Lieber ein toter Link als ein verschwundener lebender."""
    p = tmp_path / "s.json"
    p.write_text(inhalt)
    assert us.lies(str(p), str(tmp_path / "fehlt.json")) == (frozenset(), frozenset())


# --------------------------------------------------------------------------
# Was mit dem Ergebnis passiert
# --------------------------------------------------------------------------

def _ergebnis():
    return {"verdict": "false", "evidence": [
                {"source": "CDC", "finding": "Text bleibt", "url": CDC},
                {"source": "WHO", "url": "https://www.who.int/x"}],
            "raw_sources": [
                {"source": "ClaimReview", "results": [{"title": "L", "url": LOGICALLY},
                                                      {"title": "dpa", "url": "https://dpa.test/a"}]},
                {"source": "Pack", "results": [{"title": "A", "url": AMNESTY}]}]}


def test_tote_links_verlieren_nur_ihr_url_feld():
    e = _ergebnis()
    n = us.entlinke(e, frozenset({CDC, AMNESTY}), frozenset({"www.logicallyfacts.com"}))
    assert n == 3
    assert "url" not in e["evidence"][0] and e["evidence"][0]["url_tot"] == CDC
    assert e["evidence"][0]["finding"] == "Text bleibt"       # Beleg bleibt stehen
    assert e["evidence"][1]["url"] == "https://www.who.int/x"
    assert e["raw_sources"][0]["results"][0]["url_tot"] == LOGICALLY
    assert e["raw_sources"][0]["results"][1]["url"] == "https://dpa.test/a"
    assert e["raw_sources"][1]["results"][0]["url_tot"] == AMNESTY
    assert len(e["evidence"]) == 2                              # unbelegt-Cap greift nicht


def test_vorhandene_objekte_werden_nie_veraendert():
    """raw_sources kann im Fehlerfall das Original sein — Treffer aus dem
    Speicher-Cache eines Dienstes. Ein pop dort loeschte den Link fuer alle
    spaeteren Pruefungen."""
    e = _ergebnis()
    vorher = copy.deepcopy(e)
    geteilt_ev = e["evidence"][0]
    geteilt_treffer = e["raw_sources"][1]["results"][0]
    geteilt_gruppe = e["raw_sources"][1]
    us.entlinke(e, frozenset({CDC, AMNESTY}), frozenset())
    assert geteilt_ev == vorher["evidence"][0]
    assert geteilt_treffer == vorher["raw_sources"][1]["results"][0]
    assert geteilt_gruppe == vorher["raw_sources"][1]


def test_ohne_tote_links_bleibt_alles_wie_es_ist():
    e = _ergebnis()
    vorher = copy.deepcopy(e)
    assert us.entlinke(e, frozenset(), frozenset()) == 0
    assert us.entlinke(e, frozenset({"https://anders.test/"}), frozenset()) == 0
    assert e == vorher


def test_fehlende_oder_fremde_felder_stoeren_nicht():
    e = {"evidence": None, "raw_sources": [None, {"results": None}, {"results": ["x", {}]}]}
    assert us.entlinke(e, frozenset({CDC}), frozenset({"a.test"})) == 0


def test_schuetze_kostet_bei_einem_fehler_keine_pruefung(monkeypatch):
    async def kaputt():
        raise RuntimeError("Datei weg")
    monkeypatch.setattr(us, "aktuell", kaputt)
    e = _ergebnis()
    assert asyncio.run(us.schuetze(e)) is e and e["evidence"][0]["url"] == CDC


# --------------------------------------------------------------------------
# Kein HTTP, keine Dateiarbeit in der Event-Loop
# --------------------------------------------------------------------------

def test_neu_gelesen_wird_im_thread_und_nur_bei_neuer_mtime(monkeypatch, tmp_path):
    s = _status(tmp_path, tot={CDC: {"bestaetigt": True}})
    monkeypatch.setattr(us, "STATUS_PFAD", s)
    monkeypatch.setattr(us, "PARK_PFAD", _park(tmp_path))
    monkeypatch.setattr(us, "_stand", {"urls": frozenset(), "hosts": frozenset(),
                                       "mtimes": None, "geprueft": 0.0})
    monkeypatch.setattr(us, "PRUEF_INTERVALL", 0.0)
    gelesen, im_thread = [], []
    echt_lies, echt_thread = us.lies, asyncio.to_thread

    def zaehle(*a, **k):
        gelesen.append(1)
        return echt_lies(s, us.PARK_PFAD)

    async def thread(f, *a, **k):
        im_thread.append(f)
        return await echt_thread(f, *a, **k)
    monkeypatch.setattr(us, "lies", zaehle)
    monkeypatch.setattr(us.asyncio, "to_thread", thread)

    async def lauf():
        a = await us.aktuell()
        b = await us.aktuell()          # gleiche mtime -> nicht neu lesen
        return a, b
    (u1, _), (u2, _) = asyncio.run(lauf())
    assert u1 == u2 == {CDC}
    assert len(gelesen) == 1 and im_thread


def test_das_modul_kennt_kein_netz():
    quelle = (BACKEND / "services" / "_url_status.py").read_text()
    for verboten in ("httpx", "requests", "urllib.request", "aiohttp", "socket"):
        assert f"import {verboten}" not in quelle


# --------------------------------------------------------------------------
# Verdrahtung in main.py und Anzeige im Frontend (am Quelltext)
# --------------------------------------------------------------------------

MAIN = (BACKEND / "main.py").read_text(encoding="utf-8")


def test_main_schuetzt_vor_dem_cache_und_vor_dem_ausliefern():
    i = MAIN.index("await _url_schutz(synthesis)")
    assert i < MAIN.index("_vc.put(claim, synthesis, lang)")
    assert i < MAIN.index('yield {"event": "result", "data": json.dumps(synthesis')
    assert i > MAIN.index('synthesis["raw_sources"] = sanitize_sources_for_export')


def test_auch_ein_cache_treffer_wird_geschuetzt():
    treffer = MAIN.index("if cached_result is not None:")
    ausliefern = MAIN.index('yield {"event": "result",', treffer)
    assert "await _url_schutz(cached_result)" in MAIN[treffer:ausliefern]


FRONT = BACKEND.parent / "frontend"


def test_frontend_zeigt_einen_hinweis_statt_des_links():
    app = (FRONT / "app.js").read_text(encoding="utf-8")
    assert app.count('t("link_tot")') == 2          # Beleg und Quellenliste


def test_hinweis_gibt_es_in_allen_sprachen():
    i18n = (FRONT / "i18n.js").read_text(encoding="utf-8")
    assert i18n.count("link_tot:") == 4
