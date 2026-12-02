"""Die Laufzeit-Prüfung der Beleg-URLs entfernt nur noch, was über den LINK spricht.

Messung U (1.12.2026, „Links in den Verdicts immer abrufbar“) fand zwei
Schwächen von ``_validate_urls``:

1. **Gültige Belege fielen bei vorübergehenden Fehlern weg.** Jeder
   ``httpx.ConnectError`` galt als „Domain gibt es nicht“ — auch ein
   TLS-Fehler oder eine abgewiesene Verbindung. Im Backend-Log von 28 Tagen
   waren 3 von 4 Entfernungen gültige Belege: presseportal.de zweimal (das
   Zertifikat ist heute gültig) und rki.de.
2. **Fehlerseiten mit Status 200 und Weiterleitungen auf die Startseite**
   erkannte die Prüfung nie. Sie las nur den Status, der GET holte ein Byte.

Jetzt entfernt nur: 404/410, ein Name, der nicht auflöst, eine Fehlerseite
(am ``<title>``, nie am ``<h1>``: FTC hat ein verstecktes
``<h1>Page Not Found</h1>`` im Gerüst jeder Seite) und eine Weiterleitung von
einer Unterseite auf die Startseite.

Modellfrei, ohne Netz: echter ``httpx.AsyncClient`` mit ``MockTransport``,
damit Redirects, Streaming und Ausnahmen wie im Betrieb laufen.
"""

import asyncio
import logging
import sys
import warnings
from pathlib import Path

import httpx
import pytest

warnings.filterwarnings("ignore")
BACKEND = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BACKEND))

from services.synthesizer import _validate_urls  # noqa: E402


def _html(titel: str, rumpf: str = "<p>Inhalt</p>") -> bytes:
    return (f"<!doctype html><html><head><title>{titel}</title></head>"
            f"<body>{rumpf}</body></html>").encode("utf-8")


def _seite(titel: str, rumpf: str = "<p>Inhalt</p>", status: int = 200):
    return httpx.Response(status, headers={"content-type": "text/html; charset=utf-8"},
                          content=_html(titel, rumpf))


def _lauf(evidence, handler, monkeypatch, aufrufe=None):
    import services.synthesizer as syn

    def mitschreiben(request):
        if aufrufe is not None:
            aufrufe.append((request.method, str(request.url),
                            request.headers.get("range")))
        return handler(request)

    def klient(**kw):
        return httpx.AsyncClient(transport=httpx.MockTransport(mitschreiben),
                                 follow_redirects=kw.get("follow_redirects", False),
                                 timeout=kw.get("timeout", 8.0))

    monkeypatch.setattr(syn, "polite_client", klient)
    return asyncio.run(_validate_urls(evidence))


def _beleg(url):
    return [{"source": "X", "url": url}]


# --------------------------------------------------------------------------
# 1. Netzfehler: nur eine Domain, die nicht auflöst, ist tot
# --------------------------------------------------------------------------

@pytest.mark.parametrize("meldung", [
    "[SSL: CERTIFICATE_VERIFY_FAILED] certificate verify failed: "
    "unable to get local issuer certificate (_ssl.c:1006)",
    "[SSL: TLSV1_ALERT_INTERNAL_ERROR] tlsv1 alert internal error",
])
def test_tls_fehler_behaelt_den_beleg(monkeypatch, meldung):
    """presseportal.de, zweimal in 28 Tagen entfernt — das Zertifikat ist
    heute gültig. Ein TLS-Fehler sagt etwas über die Leitung, nicht über die
    Seite."""
    def handler(request):
        raise httpx.ConnectError(meldung, request=request)

    url = "https://www.presseportal.de/pm/12345/678901"
    assert len(_lauf(_beleg(url), handler, monkeypatch)) == 1


def test_abgewiesene_verbindung_behaelt_den_beleg(monkeypatch):
    def handler(request):
        raise httpx.ConnectError("[Errno 111] Connection refused", request=request)

    assert len(_lauf(_beleg("https://www.rki.de/DE/Content/x.html"),
                     handler, monkeypatch)) == 1


def test_zurueckgesetzte_verbindung_behaelt_den_beleg(monkeypatch):
    def handler(request):
        raise httpx.ReadError("[Errno 104] Connection reset by peer", request=request)

    assert len(_lauf(_beleg("https://www.rki.de/a"), handler, monkeypatch)) == 1


def test_resolver_schluckauf_behaelt_den_beleg(monkeypatch):
    """EAI_AGAIN heißt: der Resolver hat gerade nicht geantwortet. Die Domain
    kann es trotzdem geben."""
    def handler(request):
        raise httpx.ConnectError("[Errno -3] Temporary failure in name resolution",
                                 request=request)

    assert len(_lauf(_beleg("https://www.rki.de/b"), handler, monkeypatch)) == 1


@pytest.mark.parametrize("meldung", [
    "[Errno -2] Name or service not known",
    "[Errno 8] nodename nor servname provided, or not known",
    "[Errno -5] No address associated with hostname",
])
def test_domain_die_nicht_aufloest_fliegt_raus(monkeypatch, meldung):
    """Das Signal, für das der Filter gebaut wurde: eine erfundene Domain."""
    def handler(request):
        raise httpx.ConnectError(meldung, request=request)

    assert _lauf(_beleg("https://gibts-nicht.example/a"), handler, monkeypatch) == []


def test_dns_fehler_wird_auch_an_der_ursache_erkannt(monkeypatch):
    """httpx verpackt den gaierror; der errno in der Kette entscheidet auch
    dann, wenn der Text der äußeren Ausnahme nichts verrät."""
    # Über das geprüfte Modul, nicht per eigenem Import: die CI-Wache
    # (test_ci_liste_vollstaendig) verbietet Netzmodule in der Liste.
    import services.synthesizer as syn
    gaierror = syn._socket.gaierror
    eai_noname = next(iter(syn._DNS_ERRNOS))

    def handler(request):
        try:
            raise gaierror(eai_noname, "unbekannt")
        except gaierror as ursache:
            raise httpx.ConnectError("Verbindung fehlgeschlagen",
                                     request=request) from ursache

    assert _lauf(_beleg("https://gibts-nicht.example/b"), handler, monkeypatch) == []


def test_grund_steht_im_log(monkeypatch, caplog):
    def handler(request):
        raise httpx.ConnectError("[SSL: CERTIFICATE_VERIFY_FAILED] x", request=request)

    url = "https://www.presseportal.de/pm/1"
    with caplog.at_level(logging.INFO, logger="evidora"):
        _lauf(_beleg(url), handler, monkeypatch)
    zeilen = [r.getMessage() for r in caplog.records if "behalten trotz" in r.getMessage()]
    assert zeilen and "CERTIFICATE_VERIFY_FAILED" in zeilen[0], zeilen


# --------------------------------------------------------------------------
# 2. Fehlerseite mit Status 200: nur der <title> entscheidet
# --------------------------------------------------------------------------

@pytest.mark.parametrize("titel", [
    "Seite nicht gefunden | Bundesministerium",
    "Page Not Found – Example",
    "404 - Datei oder Verzeichnis nicht gefunden.",
    "Fehler 404",
    "Error",
    "Oops!",
    "Error 500 | Server",
    "Diese Seite existiert nicht",
    "Page introuvable",
])
def test_fehlerseite_mit_status_200_fliegt_raus(monkeypatch, titel):
    url = "https://www.beispiel.example/artikel/2024/weg"
    assert _lauf(_beleg(url), lambda r: _seite(titel), monkeypatch) == []


def test_verstecktes_h1_im_geruest_behaelt_den_beleg(monkeypatch):
    """FTC: jede gültige Seite trägt ein verstecktes <h1>Page Not Found</h1>
    im Gerüst. Wer am h1 prüft, wirft die ganze Domain weg."""
    rumpf = ('<div hidden><h1>Page Not Found</h1></div>'
             '<h1>FTC Sues Company over Deceptive Claims</h1>')
    url = "https://www.ftc.gov/news-events/news/press-releases/2024/01/x"
    r = _lauf(_beleg(url),
              lambda req: _seite("FTC Sues Company | Federal Trade Commission", rumpf),
              monkeypatch)
    assert len(r) == 1


def test_404_in_der_url_ist_kein_fehler(monkeypatch):
    """Parlamentsgegenstand 404 der XXVII. GP: die URL endet auf /404, der
    Titel ist ein gewöhnlicher. Der Titel entscheidet, nicht die URL."""
    url = "https://www.parlament.gv.at/gegenstand/XXVII/A/404"
    r = _lauf(_beleg(url),
              lambda req: _seite("Antrag betreffend Klimaschutz (404/A) | Parlament Österreich"),
              monkeypatch)
    assert len(r) == 1


def test_error_als_wort_im_titel_ist_kein_fehler(monkeypatch):
    """„error“ zählt nur als ganzer Titel oder mit einem 4xx/5xx-Code."""
    url = "https://www.nature.com/articles/s41586-023-0"
    r = _lauf(_beleg(url),
              lambda req: _seite("Quantum error correction below the surface code threshold"),
              monkeypatch)
    assert len(r) == 1


def test_fehlerseite_nach_head_405_wird_erkannt(monkeypatch):
    """Auch auf dem Weg HEAD verweigert → GET entscheidet der Titel."""
    def handler(request):
        if request.method == "HEAD":
            return httpx.Response(405)
        return _seite("Seite nicht gefunden")

    assert _lauf(_beleg("https://www.beispiel.example/x/y"), handler, monkeypatch) == []


def test_kein_html_kein_get(monkeypatch):
    """Ein PDF hat keinen Titel im Sinne einer Fehlerseite. HEAD 200 reicht,
    kein zweiter Abruf."""
    aufrufe = []

    def handler(request):
        return httpx.Response(200, headers={"content-type": "application/pdf"})

    url = "https://www.beispiel.example/bericht.pdf"
    assert len(_lauf(_beleg(url), handler, monkeypatch, aufrufe)) == 1
    assert [a[0] for a in aufrufe] == ["HEAD"]


def test_get_holt_nur_die_ersten_16_kb(monkeypatch):
    aufrufe = []
    _lauf(_beleg("https://www.beispiel.example/seite"),
          lambda r: _seite("Ein Artikel"), monkeypatch, aufrufe)
    gets = [a for a in aufrufe if a[0] == "GET"]
    assert gets and gets[0][2] == "bytes=0-16383", aufrufe


def test_titel_hinter_16_kb_zaehlt_nicht(monkeypatch):
    """Ignoriert ein Server den Range-Header, liest der Prüfer trotzdem nur
    16 KB. Ein Titel dahinter wird nicht gesehen."""
    polster = b"<!-- " + b"x" * 20000 + b" -->"
    inhalt = polster + _html("Seite nicht gefunden")
    r = _lauf(_beleg("https://www.beispiel.example/lang"),
              lambda req: httpx.Response(200, headers={"content-type": "text/html"},
                                         content=inhalt),
              monkeypatch)
    assert len(r) == 1


# --------------------------------------------------------------------------
# 3. Weiterleitung von einer Unterseite auf die Startseite
# --------------------------------------------------------------------------

@pytest.mark.parametrize("ziel", ["/", "/index.html", "/de", "/en/", "/de/home"])
def test_weiterleitung_auf_die_startseite_fliegt_raus(monkeypatch, ziel):
    def handler(request):
        if request.url.path == "/presse/2023/artikel-123":
            return httpx.Response(301, headers={"location": ziel})
        return _seite("Willkommen | Beispiel-Ministerium")

    url = "https://www.beispiel.example/presse/2023/artikel-123"
    assert _lauf(_beleg(url), handler, monkeypatch) == []


def test_weiterleitung_auf_andere_unterseite_behaelt(monkeypatch):
    """Umgezogene Artikel sind der Normalfall einer Weiterleitung."""
    def handler(request):
        if request.url.path == "/alt/artikel":
            return httpx.Response(301, headers={"location": "/neu/artikel"})
        return _seite("Der Artikel | Beispiel")

    assert len(_lauf(_beleg("https://www.beispiel.example/alt/artikel"),
                     handler, monkeypatch)) == 1


def test_startseite_als_beleg_bleibt(monkeypatch):
    """War der Beleg schon die Startseite, ist eine Ankunft dort kein Verlust."""
    def handler(request):
        if request.url.path == "/":
            return httpx.Response(301, headers={"location": "/de/"})
        return _seite("Startseite | Statistik Austria")

    assert len(_lauf(_beleg("https://www.statistik.at/"), handler, monkeypatch)) == 1


def test_startseite_mit_suchparameter_bleibt(monkeypatch):
    def handler(request):
        if request.url.path == "/suche/x":
            return httpx.Response(302, headers={"location": "/?q=inflation"})
        return _seite("Suche | Beispiel")

    assert len(_lauf(_beleg("https://www.beispiel.example/suche/x"),
                     handler, monkeypatch)) == 1


def test_grund_startseite_steht_im_log(monkeypatch, caplog):
    def handler(request):
        if request.url.path == "/a/b":
            return httpx.Response(301, headers={"location": "/"})
        return _seite("Start")

    with caplog.at_level(logging.INFO, logger="evidora"):
        _lauf(_beleg("https://www.beispiel.example/a/b"), handler, monkeypatch)
    zeilen = [r.getMessage() for r in caplog.records if "Removed broken" in r.getMessage()]
    assert zeilen and "Startseite" in zeilen[0], zeilen


# --------------------------------------------------------------------------
# 4. Was bleibt wie es war
# --------------------------------------------------------------------------

def test_403_behaelt_den_beleg(monkeypatch):
    assert len(_lauf(_beleg("https://www.transparency.org/en/cpi/2024"),
                     lambda r: _seite("Access Denied", status=403), monkeypatch)) == 1


@pytest.mark.parametrize("code", [404, 410])
def test_404_und_410_bleiben_tot(monkeypatch, code):
    assert _lauf(_beleg("https://www.beispiel.example/weg"),
                 lambda r: _seite("Not Found", status=code), monkeypatch) == []


def test_gueltige_seite_bleibt_ohne_logzeile(monkeypatch, caplog):
    with caplog.at_level(logging.INFO, logger="evidora"):
        r = _lauf(_beleg("https://www.beispiel.example/ok"),
                  lambda req: _seite("Ein ganz normaler Artikel"), monkeypatch)
    assert len(r) == 1
    assert not [m for m in caplog.records if "behalten trotz" in m.getMessage()]


@pytest.mark.parametrize("titel", ["404", "404 Not Found", "Beispiel-Ministerium | 404"])
def test_404_am_titelrand_ist_ein_fehler(monkeypatch, titel):
    assert _lauf(_beleg("https://www.beispiel.example/a/b"),
                 lambda r: _seite(titel), monkeypatch) == []
