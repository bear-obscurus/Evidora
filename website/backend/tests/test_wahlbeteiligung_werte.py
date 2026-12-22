"""Die Werte in ``wahlbeteiligung_at_trends_2026`` stimmen mit dem BMI ueberein.

Live-Probe zu #332 (22.12.2026, w1): Prod nannte 2014 (45,4 %) als Rekordtief
der oesterreichischen EU-Wahl-Beteiligung. Das Tief war 2004 (42,4 %). Der
Wert stand im Datenfeld, aber der Kernsatz sprang von 1996 auf 2014.

Beim Gegenlesen (BMI, Seiten der einzelnen Wahlen, 22.12.2026) fielen zwei
Werte fuer 2024 auf: EU-Wahl 56,3 % (Fakt: 56,5 und „~57"), Nationalratswahl
77,7 % (Fakt: 77,5). Die NR-Werte vor 2002 sind hier NICHT geprueft.

Keine Netzabfrage, kein Modell.
"""

import asyncio
import json
import re
from pathlib import Path

import pytest

from services.demokratie_pack import search_demokratie

BACKEND = Path(__file__).resolve().parents[1]
ROH = (BACKEND / "data" / "demokratie_pack.json").read_text(encoding="utf-8")
FAKT = next(f for f in json.loads(ROH)["facts"]
            if f["id"] == "wahlbeteiligung_at_trends_2026")
DATEN = FAKT["data"]
KERNSATZ = DATEN["kernsatz_fuer_synthesizer"]

# https://www.bmi.gv.at/412/Europawahlen/ und …/Nationalratswahlen/, je Wahl
EU = {1996: 67.7, 1999: 49.4, 2004: 42.4, 2009: 46.0, 2014: 45.4,
      2019: 59.8, 2024: 56.3}
NR = {2002: 84.3, 2008: 78.8, 2013: 74.9, 2017: 80.0, 2019: 75.6, 2024: 77.7}


def _reihe(text: str) -> dict[int, float]:
    return {int(j): float(w) for j, w in
            re.findall(r"\b((?:19|20)\d\d)(?: \([^)]*\))? (\d\d\.\d) %", text)}


def _abschnitt(nr: int) -> str:
    """Punkt ``(nr)`` des Kernsatzes, bis zum naechsten Punkt."""
    return KERNSATZ.split(f"({nr}) ")[1].split(f"({nr + 1}) ")[0]


@pytest.mark.parametrize("text", [DATEN["eu_wahl_at"], _abschnitt(2)],
                         ids=["datenfeld", "kernsatz"])
def test_eu_reihe_vollstaendig_und_tief_benannt(text):
    assert _reihe(text) == EU
    assert min(EU, key=EU.get) == 2004
    assert "2004 42.4 % (niedrigster Wert)" in text


def test_nr_werte_ab_2002():
    feld = _reihe(DATEN["at_nr_wahl_zeitreihe"])
    assert {j: feld[j] for j in NR} == NR
    kern = _reihe(_abschnitt(1))
    assert {j: w for j, w in kern.items() if j in NR} == {j: NR[j] for j in kern if j in NR}
    assert kern[2024] == 77.7


def test_alte_werte_sind_weg():
    text = json.dumps({k: v for k, v in FAKT.items()
                       if not k.startswith("trigger")}, ensure_ascii=False)
    for alt in ("56.5 %", "57 %", "77.5 %"):
        assert alt not in text, alt


def test_tief_kommt_beim_synthesizer_an():
    """Was der Dienst fuer den Claim aus der Live-Probe ausliefert."""
    claim = "Bei der Europawahl war die Beteiligung so niedrig wie nie"
    r = asyncio.run(search_demokratie({"original_claim": claim}))
    assert "2004 42.4 % (niedrigster Wert)" in json.dumps(r, ensure_ascii=False)
