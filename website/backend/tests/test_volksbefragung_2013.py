"""Die Volksbefragung vom 20.1.2013 folgt dem amtlichen Endergebnis.

Anlass (27.12.2026): Ein Fakt zählte die Volksbefragung zu den „verbindlichen
Volksabstimmungen“. Ein zweiter nannte zwei verschiedene Stimmenzahlen, die
falsche Regierung und Länderwerte, die nicht stimmten: Vorarlberg stand als
eines der Schlusslichter da und hatte in Wahrheit den höchsten Anteil für die
Wehrpflicht, Wien stand mit 53 % dafür statt mehrheitlich dagegen.

Quellen, gelesen am 27.12.2026:

  Ergebnis      BMI, endgültiges Ergebnis, festgestellt von der
                Bundeswahlbehörde am 1.2.2013
                (bmi.gv.at/416/volksbefragung_2013.html); dieselben
                Stimmenzahlen nennt der VfGH, W III 2/2013 vom 28.6.2013
  Rechtsnatur   Art. 43 und 49b B-VG; bmi.gv.at/416 und
                parlament.gv.at/beteiligen/wissenswertes/volksbefragung:
                nicht bindend, bundesweit bisher eine
  Abstimmungen  bmi.gv.at/410: 5.11.1978 (Zwentendorf) und 12.6.1994
                (EU-Beitritt); das Ergebnis ist bindend
  Regierung     Bundeskanzleramt, Regierungen seit 1945: Faymann I vom
                2.12.2008 bis 16.12.2013

Keine Netzabfrage, kein Modell.
"""

import asyncio
import json
import re
from pathlib import Path

import pytest

from services import demokratie_pack, sicherheitspolitik_pack, synthesizer

DATEN = Path(sicherheitspolitik_pack.STATIC_JSON_PATH).parent
WEHR = "wehrpflicht_reform_debatte_2026"
LAENDER = "wehrpflicht_volksbefragung_2013_laender"
DAUER = "wehrpflicht_grundwehrdienst_at_2026"
BEGEHREN = "volksbegehren_wirkung_empirie_2026"

# Land: (Stimmberechtigte, abgegeben, gültig, a) Berufsheer, b) Wehrpflicht)
BMI = {
    "Burgenland": (232310, 133306, 130968, 64685, 66283),
    "Kärnten": (444708, 223505, 219483, 80863, 138620),
    "Niederösterreich": (1275627, 793402, 774688, 303253, 471435),
    "Oberösterreich": (1096954, 614139, 591508, 221938, 369570),
    "Salzburg": (392972, 206881, 201681, 79030, 122651),
    "Steiermark": (974214, 479624, 471288, 161022, 310266),
    "Tirol": (535498, 253867, 249953, 93704, 156249),
    "Vorarlberg": (267466, 128542, 125172, 42353, 82819),
    "Wien": (1158879, 511354, 497653, 268430, 229223),
}
GESAMT = (6378628, 3344620, 3262394, 1315278, 1947116)


def _lade(datei):
    return json.loads((DATEN / datei).read_text(encoding="utf-8"))


FAKTEN = {f["id"]: f for datei in ("demokratie_pack.json",
                                   "sicherheitspolitik_pack.json")
          for f in _lade(datei)["facts"]}
ERGEBNIS = FAKTEN[WEHR]["data"]["volksbefragung_2013_ergebnis"]
KERN = FAKTEN[WEHR]["data"]["kernsatz_fuer_synthesizer"]
PUNKT_4 = re.search(
    r"\(4\).*?(?= \(5\))",
    FAKTEN[BEGEHREN]["data"]["kernsatz_fuer_synthesizer"]).group()


def _texte(fid):
    """Alles, was der Fakt behauptet; Trigger und Formulierungen sind Eingaben."""
    f = FAKTEN[fid]
    return [f["scope"], f["headline"], f["source_label"],
            *(v for v in f["data"].values() if isinstance(v, str)),
            *f["context_notes"]]


def _punkte(zahl):
    return f"{zahl:,}".replace(",", ".")


def _prozent(teil, ganzes):
    return f"{100 * teil / ganzes:.1f}".replace(".", ",") + " %"


def test_amtliche_zahlen_gehen_auf():
    """Prüft die Abschrift im Test: Länder ergeben das Gesamtergebnis."""
    assert tuple(map(sum, zip(*BMI.values()))) == GESAMT
    for _, _, gueltig, a, b in [*BMI.values(), GESAMT]:
        assert a + b == gueltig


@pytest.mark.parametrize("fid, alt", [
    (BEGEHREN, "3 verbindliche Volksabstimmungen"),
    (BEGEHREN, "geplante Wehrpflicht-Volksbefragung"),
    (WEHR, "3,2 Mio"),
    (WEHR, "3,3 Mio"),
    (WEHR, "1,99 Mio"),
    (WEHR, "1,34 Mio"),
    (WEHR, "Faymann II"),
    (WEHR, "(66 %)"),
    (WEHR, "(53 %)"),
    (WEHR, "Erdrutsch"),
])
def test_falsche_oder_unbelegte_angabe_ist_weg(fid, alt):
    assert alt not in " | ".join(_texte(fid))


@pytest.mark.parametrize("text", [KERN, ERGEBNIS], ids=["kernsatz", "ergebnis"])
def test_beide_felder_nennen_dieselben_stimmenzahlen(text):
    berechtigt, abgegeben, gueltig, a, b = GESAMT
    assert (f"{_punkte(abgegeben)} abgegebene Stimmen, davon "
            f"{_punkte(gueltig)} gültig") in text
    assert f"Beteiligung {_prozent(abgegeben, berechtigt)}" in text
    assert _prozent(b, gueltig) in text
    assert _prozent(a, gueltig) in text


def test_stimmen_je_antwort_stimmen():
    berechtigt, _, _, a, b = GESAMT
    assert f"{_punkte(berechtigt)} Stimmberechtigte" in ERGEBNIS
    assert f"für Wehrpflicht und Zivildienst ({_punkte(b)} Stimmen)" in ERGEBNIS
    assert f"für Berufsheer ({_punkte(a)} Stimmen)" in ERGEBNIS


def test_laenderwerte_folgen_aus_den_stimmenzahlen():
    text = FAKTEN[LAENDER]["data"]["ergebnis_je_bundesland"]
    liste = re.search(r"Die anderen acht Bundesländer stimmten mehrheitlich "
                      r"für die Wehrpflicht: (.+? %)\.", text)
    assert liste, text
    genannt = dict(re.findall(r"([A-ZÄÖÜ][a-zäöü]+) (\d+,\d %)", liste.group(1)))
    assert len(genannt) == 8
    assert genannt == {
        land: _prozent(b, gueltig)
        for land, (_, _, gueltig, a, b) in BMI.items() if b > a}
    # absteigend: so stimmt auch die Antwort auf „am höchsten“
    werte = [float(w[:-2].replace(",", ".")) for w in genannt.values()]
    assert werte == sorted(werte, reverse=True)


def test_nur_wien_hatte_eine_mehrheit_fuer_das_berufsheer():
    assert [land for land, (*_, a, b) in BMI.items() if a > b] == ["Wien"]
    _, _, gueltig, a, b = BMI["Wien"]
    fakt = FAKTEN[LAENDER]
    assert (f"Wien stimmte mehrheitlich für das Berufsheer "
            f"({_prozent(a, gueltig)})") in fakt["headline"]
    assert fakt["data"]["ergebnis_je_bundesland"].startswith(
        f"Wien: {_prozent(a, gueltig)} für das Berufsheer, "
        f"{_prozent(b, gueltig)} für die Wehrpflicht.")


def test_laenderwerte_stehen_nur_im_eigenen_beleg():
    """Ein Beleg, eine Bezugsgröße.

    Bis 27.12.2026 stand das Länderergebnis im Fakt zur Wehrpflicht
    insgesamt: Wien mit 46,1 % am Ende einer Liste „Anteil für die
    Wehrpflicht“, die eigene Mehrheit erst danach. Das Modell legt sein
    Urteil vor der Begründung fest und gab bei „Wien stimmte mehrheitlich
    für das Berufsheer“ in 9 von 12 Läufen ``false``, mit den richtigen
    53,9 % in der Begründung. Den Satz nur umzustellen half nicht (6 von 12
    falsch), ein eigener Beleg schon (0 von 12).
    """
    assert not re.search(r"Vorarlberg|Burgenland|46,1 %|53,9 %",
                         " | ".join(_texte(WEHR)))


def test_regierung_passt_zum_datum_und_zu_parlgov():
    kabinette = sorted(set(re.findall(
        r'"cabinet": "(Faymann I+) \([^"]*", "cabinet_start": "([\d-]+)"',
        (DATEN / "parlgov.json").read_text(encoding="utf-8"))),
        key=lambda k: k[1])
    assert len(kabinette) == 2
    im_amt = [name for name, beginn in kabinette if beginn <= "2013-01-20"][-1]
    assert set(re.findall(r"Faymann I+", " | ".join(_texte(WEHR)))) == {im_amt}


def test_volksabstimmung_und_volksbefragung_sind_getrennt():
    assert "zwei Volksabstimmungen, beide bindend" in PUNKT_4
    assert "Zwentendorf 1978, EU-Beitritt 1994)" in PUNKT_4
    assert re.search(r"einzige bundesweite Volksbefragung \(Wehrpflicht, "
                     r"20\.1\.2013\) war rechtlich nicht bindend", PUNKT_4)
    assert "bundesweite Volksbefragung, rechtlich nicht bindend" in KERN


@pytest.mark.parametrize("datei", sorted(p.name for p in DATEN.glob("*_pack.json")))
def test_kein_pack_zaehlt_die_befragung_als_abstimmung(datei):
    text = (DATEN / datei).read_text(encoding="utf-8")
    assert not re.search(
        r"(?:3|drei) (?:verbindliche |bindende |bundesweite )?Volksabstimmungen",
        text, re.I)
    assert not re.search(r"Wehrpflicht-(?:Volks)?abstimmung", text, re.I)


def test_zweiter_wehrpflicht_fakt_widerspricht_nicht():
    werte = FAKTEN[DAUER]["data"]["volksbefragung_2013"]
    _, _, gueltig, a, b = GESAMT
    assert werte == {"datum": "2013-01-20",
                     "beibehaltung_pct": round(100 * b / gueltig, 1),
                     "berufsheer_pct": round(100 * a / gueltig, 1)}


SICHERHEIT = sicherheitspolitik_pack.search_sicherheitspolitik
DEMOKRATIE = demokratie_pack.search_demokratie


@pytest.mark.parametrize("suche, claim, noetig", [
    (SICHERHEIT, "Wien hat 2013 für das Berufsheer gestimmt",
     ["Wien stimmte mehrheitlich für das Berufsheer (53,9 %)",
      "46,1 % für die Wehrpflicht"]),
    (SICHERHEIT, "Die Wiener wollten 2013 die Wehrpflicht mehrheitlich abschaffen",
     ["Wien stimmte mehrheitlich für das Berufsheer (53,9 %)"]),
    (SICHERHEIT, "Die Steirer haben für die Wehrpflicht gestimmt",
     ["Steiermark 65,8 %"]),
    (SICHERHEIT,
     "In allen Bundesländern gab es 2013 eine Mehrheit für die Wehrpflicht",
     ["Wien stimmte mehrheitlich für das Berufsheer (53,9 %)",
      "Burgenland 50,6 %"]),
    (SICHERHEIT, "Im Burgenland war die Zustimmung zur Wehrpflicht 2013 am höchsten",
     ["Vorarlberg 66,2 %", "Burgenland 50,6 %"]),
    (SICHERHEIT, "Vorarlberg war 2013 gegen die Wehrpflicht",
     ["Vorarlberg 66,2 %"]),
    (SICHERHEIT,
     "Wie viele Leute haben 2013 bei der Volksbefragung zum Bundesheer abgestimmt?",
     ["3.344.620 abgegebene Stimmen"]),
    (SICHERHEIT, "Unter Faymann wurde 2013 die Wehrpflicht bestätigt",
     ["SPÖ-ÖVP-Regierung Faymann I "]),
    (SICHERHEIT, "War die Volksbefragung 2013 zur Wehrpflicht bindend?",
     ["rechtlich nicht bindend"]),
    (DEMOKRATIE, "Die Volksbefragung zur Wehrpflicht war verbindlich",
     ["(Wehrpflicht, 20.1.2013) war rechtlich nicht bindend"]),
    (DEMOKRATIE, "In Österreich gab es drei verbindliche Volksabstimmungen",
     ["zwei Volksabstimmungen, beide bindend"]),
])
def test_prompt_fenster_enthaelt_die_antwort(suche, claim, noetig):
    """Das Modell sieht nur einen Ausschnitt, gewählt nach Claim-Wörtern."""
    ergebnisse = asyncio.run(suche({"original_claim": claim}))["results"]
    terme = synthesizer._prompt_claim_terms({}, claim)
    erstes = synthesizer.nach_claim_abdeckung(ergebnisse, terme)[0]
    prompt = " ".join(
        synthesizer._claim_centered_truncate(
            erstes[feld], terme, synthesizer.prompt_budget(feld, 0))
        for feld in ("display_value", "description"))
    for stelle in noetig:
        assert stelle in prompt, prompt


def _themen(claim):
    treffer = asyncio.run(SICHERHEIT({"original_claim": claim}))["results"]
    terme = synthesizer._prompt_claim_terms({}, claim)
    return [r["topic"] for r in synthesizer.nach_claim_abdeckung(treffer, terme)]


@pytest.mark.parametrize("claim", FAKTEN[LAENDER]["claim_phrasings_handled"])
def test_laenderbeleg_steht_vorne(claim):
    """Nur das erste Ergebnis bekommt das große Zeichenbudget."""
    assert _themen(claim)[0] == LAENDER


@pytest.mark.parametrize("claim", [
    "Österreich hat 2013 für die Wehrpflicht gestimmt",
    "Die Mehrheit in Österreich will die Wehrpflicht behalten",
    "Die Mehrheit der Wiener lehnt die FPÖ ab",
    "Im Burgenland gab es 2013 eine Landtagswahl mit SPÖ-Mehrheit",
    "In Tirol fehlen Grundwehrdiener",
    "Das Bundesheer hat in Niederösterreich die meisten Kasernen",
    "Wien hat die meisten Zivildiener",
])
def test_laenderbeleg_zieht_keine_fremden_claims_an(claim):
    assert LAENDER not in _themen(claim)
