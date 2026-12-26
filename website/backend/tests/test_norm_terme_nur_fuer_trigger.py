"""``norm_terme`` ist für Trigger-Wörter da, nicht für Codes.

``norm_terme("intrusion-set")`` gibt ``("intrusion set",)`` zurück. Für einen
Vergleich mit dem ebenso gefalteten Claim ist das richtig, für einen Code,
der als Daten gebraucht wird, zerstört es ihn. Seit #147 (6.9.2026) traf das
still, ohne Fehlermeldung und ohne roten Test:

    mitre_attack.KEEP_TYPES            0 Gruppen und 0 Techniken im Bestand
    imf._WEO_VINTAGE_CANDIDATES        DBnomics: HTTP 500
    wits._DEFAULT_INDICATORS           WITS: HTTP 307 auf eine Fehlerseite
    easie._DEFAULT_COUNTRIES_FOR_...   Länder-Default wirkungslos

Am Wort selbst ist ein Code nicht zu erkennen: „intrusion-set" sieht aus wie
der Trigger „spear-phishing". Zu erkennen ist er am GEBRAUCH. Der Zensus
unten geht über alle Dienste und meldet jede Konstante, die beides erfüllt:

  1. ``norm_terme`` verändert mindestens einen ihrer Texte, und
  2. mindestens eine Verwendung ist kein Trigger-Vergleich.

Erlaubt ist also nur, was als Trigger-Vergleich erkannt wird; eine neue,
unbekannte Verwendung fällt auf, statt durchzurutschen.

Modellfrei, ohne Netz.
"""
import ast
import asyncio
import os
import re
import sys
from pathlib import Path

import pytest

BACKEND = Path(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, str(BACKEND))

from services._schreibweise import normalisiere  # noqa: E402

#: Funktionen, die einen Trigger mit dem Claim vergleichen.
VERGLEICHER = re.compile(
    r"trifft|wortgrenze|enthaelt|^_has_(any|acronym)$|_match_keywords$"
    r"|^re\.escape$")

#: Bekannt und in einer eigenen Aufgabe in Arbeit: Der AT/DE/CH-Default in
#: EASIE. Ihn richtigzustellen ändert Antworten und ist eine Entscheidung
#: des Nutzers (Messordner easie_dach_default_2026-12-26). Eintrag streichen,
#: sobald sie gefallen ist.
IN_ARBEIT = {("easie", "_DEFAULT_COUNTRIES_FOR_DACH_CLAIMS")}


def _ist_norm_terme(knoten) -> bool:
    return (isinstance(knoten, ast.Call) and isinstance(knoten.func, ast.Name)
            and knoten.func.id in ("norm_terme", "_norm_terme"))


def _texte(aufruf) -> list[str]:
    return [k.value for a in aufruf.args for k in ast.walk(a)
            if isinstance(k, ast.Constant) and isinstance(k.value, str)]


class _Datei:
    def __init__(self, quelle: str):
        self.baum = ast.parse(quelle)
        self.eltern = {kind: k for k in ast.walk(self.baum)
                       for kind in ast.iter_child_nodes(k)}

    def lesestellen(self, name, wo=None):
        for wurzel in (wo or [self.baum]):
            for k in ast.walk(wurzel):
                if (isinstance(k, ast.Name) and k.id == name
                        and isinstance(k.ctx, ast.Load)):
                    yield k

    def _vergleich(self, k) -> bool:
        """Steht ``k`` als Trigger in einem Vergleich mit einem Text?"""
        e = self.eltern[k]
        if isinstance(e, ast.Compare):
            return e.left is k and isinstance(e.ops[0], (ast.In, ast.NotIn))
        return (isinstance(e, ast.Call) and k in e.args
                and bool(VERGLEICHER.search(ast.unparse(e.func))))

    def _schleife_vergleicht(self, ziel, rumpf) -> bool:
        namen = {n.id for n in ast.walk(ziel) if isinstance(n, ast.Name)}
        for k in [x for r in rumpf for x in ast.walk(r)]:
            # `key = tok.strip()` — derselbe Trigger unter anderem Namen
            if (isinstance(k, ast.Assign) and isinstance(k.value, ast.Call)
                    and isinstance(k.value.func, ast.Attribute)
                    and isinstance(k.value.func.value, ast.Name)
                    and k.value.func.value.id in namen):
                namen |= {t.id for t in k.targets if isinstance(t, ast.Name)}
        return any(self._vergleich(k) for n in namen
                   for k in self.lesestellen(n, rumpf))

    def verstoesse(self, k) -> list[int]:
        """Zeilen, in denen der Ausdruck ``k`` nicht als Trigger dient."""
        e = self.eltern[k]
        if isinstance(e, (ast.Assign, ast.AnnAssign)):
            ziele = e.targets if isinstance(e, ast.Assign) else [e.target]
            return [z for t in ziele if isinstance(t, ast.Name)
                    for stelle in self.lesestellen(t.id)
                    for z in self.verstoesse(stelle)]
        if isinstance(e, ast.BinOp):              # _A + _B
            return self.verstoesse(e)
        if isinstance(e, ast.comprehension) and e.iter is k:
            ok = self._schleife_vergleicht(e.target, [self.eltern[e]])
        elif isinstance(e, ast.For) and e.iter is k:
            ok = self._schleife_vergleicht(e.target, e.body)
        else:
            ok = self._vergleich(k)
        return [] if ok else [k.lineno]


def zensus(quelle: str) -> list[tuple[str, int, str]]:
    """(Konstante, Zeile der Verwendung, zerstörter Text)"""
    d = _Datei(quelle)
    befunde = []
    for aufruf in [k for k in ast.walk(d.baum) if _ist_norm_terme(k)]:
        kaputt = [t for t in _texte(aufruf) if normalisiere(t) != t]
        if not kaputt:
            continue
        e = d.eltern[aufruf]
        ziel = (e.targets[0] if isinstance(e, ast.Assign)
                else getattr(e, "target", None))
        name = ziel.id if isinstance(ziel, ast.Name) else "(ohne Namen)"
        befunde += [(name, z, kaputt[0]) for z in d.verstoesse(aufruf)]
    return befunde


def _dienste():
    for pfad in sorted((BACKEND / "services").glob("*.py")):
        quelle = pfad.read_text(encoding="utf-8")
        if "norm_terme(" in quelle and pfad.stem != "_schreibweise":
            yield pfad.stem, quelle


# --------------------------------------------------------------------------
# Der Zensus über alle Dienste
# --------------------------------------------------------------------------

def test_norm_terme_nur_fuer_trigger():
    befunde = [f"services/{dienst}.py:{zeile} {name}: {text!r} wird zu "
               f"{normalisiere(text)!r}"
               for dienst, quelle in _dienste()
               for name, zeile, text in zensus(quelle)
               if (dienst, name) not in IN_ARBEIT]
    assert not befunde, (
        "Diese Konstanten laufen durch norm_terme, werden aber als Daten "
        "benutzt. Als schlichtes Tupel schreiben:\n" + "\n".join(befunde))


def test_der_zensus_sieht_die_dienste():
    """Ein leerer Zensus wäre immer grün. Stand 26.12.2026: 267 Aufrufe."""
    aufrufe = sum(_ist_norm_terme(k) for _, q in _dienste()
                  for k in ast.walk(ast.parse(q)))
    assert aufrufe >= 200


def test_entpackte_listen_sind_trigger_listen():
    """``norm_terme(*liste)`` ohne Texte im Aufruf: Der Zensus sieht sie nicht.
    Dann muss wenigstens der Name sagen, dass es Trigger sind."""
    fremd = [f"{dienst}:{k.lineno} {ast.unparse(a.value)}"
             for dienst, q in _dienste() for k in ast.walk(ast.parse(q))
             if _ist_norm_terme(k) for a in k.args
             if isinstance(a, ast.Starred) and not _texte(k)
             and not re.search(r"keyword|trigger", ast.unparse(a.value), re.I)]
    assert not fremd, fremd


# --------------------------------------------------------------------------
# Findet der Zensus seinen eigenen Anlass, und nur den?
# --------------------------------------------------------------------------

@pytest.mark.parametrize("quelle", [
    # mitre_attack: Mitgliedschaft in einer Typenliste
    'T = norm_terme("intrusion-set", "tool")\n'
    'def f(o): return o.get("type") in T',
    # imf: Code geht als Argument in eine Abfrage
    'T = norm_terme("WEO:2025-04")\n'
    'def f():\n for v in T:\n  d = hole(dataset=v)\n  if not d: continue',
    # wits, easie: als Vorgabe-Liste zurückgegeben
    'T = norm_terme("MFN-SMPL-AVRG")\ndef f(): return list(T)',
    'T = norm_terme("AUT", "DEU")\ndef f(): return T',
    # über eine Summe und direkt, ohne Namen
    'A = norm_terme("AUT")\nB = ("x",) + A\ndef f(c): return c in B',
    'def f(o): return o in norm_terme("attack-pattern")',
])
def test_zensus_findet_codes(quelle):
    assert zensus(quelle)


@pytest.mark.parametrize("quelle", [
    'T = norm_terme("Österreich")\ndef f(c): return any(t in c for t in T)',
    'T = norm_terme("spear-phishing")\n'
    'def f(c): return any(_flexion_trifft(c, t) for t in T)',
    'T = norm_terme("GPT-4")\n'
    'def f(c):\n for t in T:\n  k = t.strip()\n  if k in c: return k',
    'A = norm_terme("b-vg")\nB = A + ("x",)\ndef f(c): return _has_any(c, B)',
    # unverändert durch norm_terme: kein Schaden (eba._INDICATOR_ORDER)
    'T = norm_terme("cet1", "npl")\ndef f(): return list(T)',
])
def test_zensus_laesst_trigger_in_ruhe(quelle):
    assert not zensus(quelle)


# --------------------------------------------------------------------------
# Die drei Dienste fragen mit dem richtigen Code
# --------------------------------------------------------------------------

class _Antwort:
    def __init__(self, daten):
        self.status_code, self._daten = 200, daten

    def json(self):
        return self._daten


class _Client:
    """Merkt sich die Adressen, antwortet mit festen Daten. Kein Netz."""

    def __init__(self, daten):
        self.daten, self.adressen = daten, []

    async def get(self, url, **_):
        self.adressen.append(url)
        return _Antwort(self.daten)


def test_mitre_behaelt_gruppen_und_techniken():
    from services import mitre_attack
    typen = ("intrusion-set", "attack-pattern", "malware", "tool", "campaign")
    client = _Client({"objects": [{"type": t} for t in typen]})
    behalten = asyncio.run(mitre_attack._download_and_filter(client))
    assert [o["type"] for o in behalten] == list(typen[:4])


def test_imf_fragt_dbnomics_mit_dem_echten_code():
    from services import imf
    client = _Client({})
    asyncio.run(imf._fetch_dbnomics_series(
        client, dataset=imf._WEO_VINTAGE_CANDIDATES[0],
        series_code="DEU.NGDP_RPCH"))
    assert re.search(r"/IMF/WEO%3A\d{4}-\d{2}/DEU\.NGDP_RPCH",
                     client.adressen[0]), client.adressen


def test_wits_vorgabe_sind_bekannte_indikatoren():
    from services import wits
    vorgabe = wits._find_indicators("zolltarif indien")
    assert len(vorgabe) == 2
    assert all(i in wits.WITS_INDICATORS for i in vorgabe), vorgabe
