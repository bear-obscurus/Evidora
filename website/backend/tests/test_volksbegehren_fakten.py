"""Volksbegehren: Jahre, Zahlen und Folgen kommen aus den amtlichen Quellen.

Anlass (27.12.2026): Ein Fakt sagte, das Rauchverbot in der Gastronomie sei
nicht umgesetzt worden; es gilt seit 1.11.2019. Drei Volksbegehren standen im
falschen Jahr, das größte fehlte in der Rangliste, und eine Erfolgsquote von
50 % hatte keine Quelle. Ein zweiter Fakt nannte erfundene Online-Anteile, ein
dritter ein Volksbegehren, das es nie gab.

Quellen, gelesen am 27.12.2026:

  Zahlen        BMI, Alle Volksbegehren der Zweiten Republik
                (bmi.gv.at/411/alle_volksbegehren_der_zweiten_republik.html)
  Bilanz        parlament.gv.at/beteiligen/wissenswertes/volksbegehren: 109 zur
                Eintragung aufgelegt, 81 dem Nationalrat vorgelegt (Stand
                1.1.2026); Schwelle vor dem 1.8.1981: 200.000
  Seit 2018     Parlament, Fachdossier „Wie hat sich die Nutzung von
                Volksbegehren seit 2018 verändert?“ (Daten bis März 2024)
  Recht         Art. 41 Abs. 2 B-VG; Volksbegehrengesetz 2018, BGBl. I
                Nr. 106/2016, in Kraft seit 1.1.2018
  Rauchverbot   BGBl. I Nr. 66/2019 (Antrag 859/A, XXVI. GP, Nationalrat
                2.7.2019); davor BGBl. I Nr. 13/2018 (107/A, 22.3.2018) und
                BGBl. I Nr. 101/2015. Das Verkaufsverbot unter 18 steht in
                BGBl. I Nr. 13/2018, das Werbeverbot gilt seit 31.7.2005
                (BGBl. I Nr. 167/2004)
  Frauen 1997   1114 d.B., XX. GP; BGBl. I Nr. 68/1998 (Art. 7 Abs. 2 B-VG)
  Frauen 2018   433 d.B., XXVI. GP, Nationalrat 24.4.2019
  CETA          1608 d.B., XXV. GP (12.10.2017); 152 d.B., XXVI. GP (13.6.2018)

Keine Netzabfrage, kein Modell.
"""

import asyncio
import json
import re
from pathlib import Path

import pytest

from services import demokratie_pack, synthesizer
from services._struct_marker import has_false_verdict_override
from services._topic_match import substring_or_composite_match

DATEN = Path(demokratie_pack.STATIC_JSON_PATH).parent
BEGEHREN = "volksbegehren_wirkung_empirie_2026"
ONLINE = "epartizipation_wirkung_2026"
GVO = "gvo_gentechnik_risiko_2026"

FAKTEN = {f["id"]: f
          for datei in ("demokratie_pack.json", "landwirtschaft_pack.json")
          for f in json.loads((DATEN / datei).read_text(encoding="utf-8"))["facts"]}
# Die BMI-Liste, wie sie der Dienst „BMI Volksbegehren“ ausliefert
BMI = json.loads((DATEN / "volksbegehren.json").read_text(encoding="utf-8"))["entries"]


def _texte(fid):
    """Alles, was der Fakt behauptet; Trigger und Formulierungen sind Eingaben."""
    f = FAKTEN[fid]
    return [f["scope"], f["headline"], f["source_label"],
            *(v for v in f["data"].values() if isinstance(v, str)),
            *f["context_notes"]]


def _alles(fid):
    return " | ".join(_texte(fid))


def _feld(name):
    return FAKTEN[BEGEHREN]["data"].get(name, "")


def _zahl(text):
    return int(text.replace(".", ""))


@pytest.mark.parametrize("fid, alt", [
    (BEGEHREN, "wurde NICHT umgesetzt"),
    (BEGEHREN, "Kompromiss"),
    (BEGEHREN, "Werbeverbot"),
    (BEGEHREN, "1964 Konferenz"),
    (BEGEHREN, "1969 Rundfunk"),
    (BEGEHREN, "2002 Frauen"),
    (BEGEHREN, "13.5 %"),
    (BEGEHREN, "~52"),
    (BEGEHREN, "~26"),
    (BEGEHREN, "50 %"),
    (BEGEHREN, "ÖBB"),
    (BEGEHREN, "korreliert"),
    (BEGEHREN, "Volksbegehrengesetz 1973"),
    (BEGEHREN, "Behandlungsausschuss"),
    (BEGEHREN, "Hopp"),
    (ONLINE, "seit 2017 möglich"),
    (ONLINE, "70/30"),
    (ONLINE, "600k"),
    (GVO, "Stop-GVO"),
])
def test_falsche_oder_unbelegte_angabe_ist_weg(fid, alt):
    assert alt not in _alles(fid)


def test_rangliste_ist_die_des_bmi():
    """Name, Jahr und Zahl je Rang; der Platz in der Liste ist der Rang."""
    genannt = re.findall(r"([^,:()]+) (\d{4}) \((\d[\d.]+)", _feld("historische_bilanz"))
    amtlich = sorted(BMI, key=lambda e: -e["anzahl"])[:9]
    assert [(int(j), _zahl(z)) for _, j, z in genannt] == [
        (e["jahr"], e["anzahl"]) for e in amtlich]
    for (name, _, _), eintrag in zip(genannt, amtlich):
        wort = re.findall(r"[\wäöüß]{5,}", name.lower())[0]
        assert wort in eintrag["betreff"].lower().replace("- ", "-"), (name, eintrag)


def test_jede_unterschriftenzahl_steht_beim_bmi():
    """Volle Zahlen ab 200.001 sind Unterschriften und müssen amtlich sein."""
    amtlich = {e["anzahl"] for e in BMI}
    genannt = {_zahl(z) for fid in (BEGEHREN, GVO)
               for z in re.findall(r"\b\d{1,3}(?:\.\d{3})+\b", _alles(fid))
               if _zahl(z) > 200_000}
    assert len(genannt) >= 11
    assert genannt <= amtlich


@pytest.mark.parametrize("feld, jahr, anzahl", [
    ("klassiker_2018_dont_smoke", 2018, 881692),
    ("frauen_volksbegehren_1997_und_2018", 2018, 481959),
    ("ceta_volksbegehren_2017", 2017, 562379),
])
def test_stimmbeteiligung_folgt_der_liste(feld, jahr, anzahl):
    eintrag, = [e for e in BMI if (e["jahr"], e["anzahl"]) == (jahr, anzahl)]
    prozent = f"{eintrag['beteiligung']:.2f}".replace(".", ",") + " %"
    assert prozent in _feld(feld)


def test_bilanz_laesst_sich_aus_der_liste_nachrechnen():
    """Vor dem 1.8.1981 brauchte es 200.000 Unterschriften, danach 100.000."""
    bis_2025 = [e for e in BMI if e["jahr"] <= 2025]
    vorgelegt = [e for e in bis_2025
                 if e["anzahl"] >= (200_000 if e["jahr"] < 1981 else 100_000)]
    assert not [e for e in bis_2025 if e["jahr"] == 1981]
    assert f"Von {len(bis_2025)} Volksbegehren seit 1964 erreichten " \
           f"{len(vorgelegt)} die nötige Zahl" in _feld("kernsatz_fuer_synthesizer")
    assert f"{len(vorgelegt)} von {len(bis_2025)}" in FAKTEN[BEGEHREN]["headline"]


def test_seit_2018_stimmt_die_zahl_des_fachdossiers():
    seit_2018 = [e for e in BMI
                 if 2018 <= e["jahr"] <= 2024 and e["anzahl"] >= 100_000]
    assert (f"Von {len(seit_2018)} Volksbegehren mit mehr als 100.000 "
            "Unterschriften wurden 36") in _feld("kernsatz_fuer_synthesizer")


@pytest.mark.parametrize("stelle", [
    "beschloss es am 2.7.2019 (BGBl. I Nr. 66/2019)",
    "es gilt seit 1.11.2019",
    "Nicht umgesetzt ist die Forderung von 'Don't smoke' nach einer Regelung "
    "im Verfassungsrang",
    "im März 2018 ließ er",
    "(BGBl. I Nr. 13/2018)",
])
def test_rauchverbot_steht_mit_datum_und_fundstelle(stelle):
    assert stelle in _feld("klassiker_2018_dont_smoke")


def test_rauchverbot_behauptet_keine_ursache():
    """Belegt ist der Verweis im Antrag, nicht die Wirkung."""
    text = _feld("klassiker_2018_dont_smoke")
    assert "dass das Volksbegehren die Ursache war, ist damit nicht belegt" in text
    assert not re.search(r"führte zu|bewirkte|wegen des Volksbegehrens|dank ",
                         _alles(BEGEHREN), re.I)


def test_verkaufsverbot_liegt_vor_der_eintragungswoche():
    satz, = [s for s in re.split(r"(?<=\.) (?=[A-ZÄÖÜ])",
                                 _feld("klassiker_2018_dont_smoke"))
             if "unter 18" in s]
    assert "Gesetz vom März 2018" in satz
    assert "vor der Eintragungswoche (1. bis 8.10.2018)" in satz


@pytest.mark.parametrize("feld, stelle", [
    ("verfassungs_grundlage", "Volksbegehrengesetz 2018 (BGBl. I Nr. 106/2016, "
                              "in Kraft seit 1.1.2018"),
    ("verfassungs_grundlage", "je einem Sechstel der Stimmberechtigten dreier "
                              "Bundesländer"),
    ("verfassungs_grundlage", "laut Verfassungsgerichtshof verfassungswidrig"),
    ("frauen_volksbegehren_1997_und_2018", "(BGBl. I Nr. 68/1998)"),
    ("frauen_volksbegehren_1997_und_2018", "am 24.4.2019 einstimmig zur Kenntnis"),
    ("ceta_volksbegehren_2017", "am 12.10.2017 einstimmig zur Kenntnis"),
    ("ceta_volksbegehren_2017", "genehmigte er am 13.6.2018"),
    ("kernsatz_fuer_synthesizer", "insgesamt umgesetzt wurden, weisen Parlament "
                                  "und BMI dort nicht aus"),
])
def test_belegte_angabe_steht_da(feld, stelle):
    assert stelle in _feld(feld)


def test_online_anteile_trennen_die_beiden_phasen():
    """76,9 % gelten vor der Eintragungswoche, 38,6 % in ihr."""
    kern = FAKTEN[ONLINE]["data"]["kernsatz_fuer_synthesizer"]
    assert "seit 1.1.2018 auch online" in kern
    assert re.search(r"76,9 % der Unterstützungserklärungen [^.]*vor der "
                     r"Eintragungswoche\) online, in der Eintragungswoche selbst "
                     r"im Schnitt 38,6 %", kern)


def test_gentechnik_volksbegehren_ist_das_von_1997():
    jahre = {j for t in _texte(GVO)
             for j in re.findall(r"Volksbegehren (\d{4})", t)}
    assert jahre == {"1997"}


@pytest.mark.parametrize("datei", sorted(p.name for p in DATEN.glob("*_pack.json")))
def test_kein_pack_nennt_ein_volksbegehren_im_falschen_jahr(datei):
    """„…-Volksbegehren JJJJ“: In diesem Jahr muss es eines gegeben haben."""
    jahre = {e["jahr"] for e in BMI}
    text = (DATEN / datei).read_text(encoding="utf-8")
    for jahr in re.findall(r"[Vv]olksbegehren (?:von |vom Jahr )?((?:19|20)\d{2})\b", text):
        assert int(jahr) in jahre, jahr


def test_kernsatz_erzwingt_kein_urteil():
    """Der Fakt soll einordnen, nicht das Urteil per Marker festlegen."""
    assert not has_false_verdict_override(_feld("kernsatz_fuer_synthesizer"))


@pytest.mark.parametrize("claim", [
    *FAKTEN[BEGEHREN]["claim_phrasings_handled"],
    "Das Rauchverbot wurde trotz Volksbegehren nie umgesetzt",
    "Bringt ein Volksbegehren überhaupt was im Parlament?",
])
def test_claim_erreicht_den_fakt(claim):
    assert substring_or_composite_match(FAKTEN[BEGEHREN], claim.lower())


@pytest.mark.parametrize("claim, noetig", [
    ("Don't Smoke-Volksbegehren wurde umgesetzt",
     ["gilt seit 1.11.2019", "von 'Don't smoke' nach einer Regelung im Verfassungsrang"]),
    ("Das Rauchverbot wurde trotz Volksbegehren nie umgesetzt",
     ["beschloss es am 2.7.2019", "es gilt seit 1.11.2019"]),
    ("Volksbegehren werden in Österreich ignoriert",
     ["erreichten 81 die nötige Zahl", "viele wurden aber bloß zur Kenntnis genommen"]),
    ("Volksbegehren sind nicht bindend", ["bindend sind sie nicht"]),
    ("Die Hälfte aller Volksbegehren wurde umgesetzt",
     ["Wie viele Volksbegehren insgesamt umgesetzt wurden, weisen"]),
    ("Frauen-Volksbegehren hat nichts gebracht",
     ["(BGBl. I Nr. 68/1998)", "Frauenvolksbegehren 2018 (481.959"]),
    ("Das Rundfunk-Volksbegehren 1969 war erfolgreich", ["Rundfunk 1964 (832.353"]),
    ("Das Konferenzzentrum-Volksbegehren war das erfolgreichste",
     ["Konferenzzentrum-Einsparungsgesetz 1982 (1.361.562)"]),
    ("Das CETA-Volksbegehren wurde ignoriert",
     ["562.379 Unterschriften", "am 12.10.2017 einstimmig zur Kenntnis"]),
    ("Online-Volksbegehren sind wirkungslos",
     ["seit 1.1.2018 auch online", "76,9 %", "38,6 %"]),
])
def test_prompt_fenster_enthaelt_die_antwort(claim, noetig):
    """Das Modell sieht nur einen Ausschnitt, gewählt nach Claim-Wörtern."""
    ergebnisse = asyncio.run(demokratie_pack.search_demokratie(
        {"original_claim": claim}))["results"]
    terme = synthesizer._prompt_claim_terms({}, claim)
    erstes = synthesizer.nach_claim_abdeckung(ergebnisse, terme)[0]
    prompt = " ".join(
        synthesizer._claim_centered_truncate(
            erstes[feld], terme, synthesizer.prompt_budget(feld, 0))
        for feld in ("display_value", "description"))
    for stelle in noetig:
        assert stelle in prompt, prompt
