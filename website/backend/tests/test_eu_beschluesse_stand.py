"""EU-Schlüsselbeschlüsse: AI Act, Renaturierung und Plastik-Eigenmittel.

Nebenfunde der Berichtigung zum Lieferkettengesetz. Bis 2.1.2027 stand dort:

  AI Act         Hochrisiko-Systeme (Recruiting, Justiz) seien ab 2026 reguliert
  Renaturierung  „AT hat dagegen gestimmt (ÖVP-Position)“
  Plastik        Österreich 2024: ca. 220 Mio. Euro; „EuGH-Urteil C-373/20 hat
                 die Kompetenz bestätigt“

Quellen, gelesen am 2.1.2027:

  VO (EU) 2026/1744, in Kraft 27.7.2026, Art. 1 Nr. 40 (neuer Art. 113 Abs. 3 der
    VO 2024/1689): Hochrisiko nach Anhang III ab 2.12.2027, nach Anhang I ab
    2.8.2028; neue Verbote (Art. 5 Abs. 1 lit. ba und bb) ab 2.12.2026.
    Anhang III Nr. 4 Bewerberauswahl, Nr. 8 Rechtspflege
  Rat, 17.6.2024: Dokument 11308/24, 20 Ja (darunter Österreich), 6 Nein,
    1 Enthaltung. VO (EU) 2024/1991 Art. 1 Abs. 2: mindestens 20 % der Land- und
    mindestens 20 % der Meeresfläche
  Beschluss 2020/2053 Art. 2 Abs. 1 lit. c und Art. 12: 0,80 Euro je Kilogramm,
    in Kraft 1.6.2021, gilt ab 1.1.2021
  EU-Haushaltsplan 2026 (ABl. L 2026/72), Artikel 1 7 0, Spalte „Ausführung
    2024“: Österreich 176.251.760 Euro
  EuGH C-373/20 vom 14.10.2021 betrifft Dauergrünland in Polen

Geprüft werden die Daten und die fertigen Prompt-Felder. Ob das Modell sie
richtig verwendet, prüft diese Datei nicht. Keine Netzabfrage, kein Modell.
"""

import asyncio
import json
from pathlib import Path

import pytest

from services import dach_factbook as D
from services import synthesizer as S

ROH = (Path(__file__).resolve().parents[1] / "data" / "dach_factbook.json"
       ).read_text(encoding="utf-8")
FAKT = next(f for f in json.loads(ROH)["facts"]
            if f["id"] == "eu_schluessel_beschluesse_2024_2026")


def _erster_treffer(claim):
    """Der erste Treffer im Prompt, nach Reihung und Kürzung."""
    analyse = {"claim": claim, "original_claim": claim, "entities": []}
    terme = S._prompt_claim_terms(analyse, claim)
    treffer = S.nach_claim_abdeckung(
        asyncio.run(D.search_dach_factbook(analyse))["results"], terme)
    assert treffer, "Fakt nicht gefunden"
    text = S._claim_centered_truncate(
        treffer[0]["display_value"], terme, S.prompt_budget("display_value", 0))
    return text, treffer[0]["url"]


AI_ACT = ("Hochrisiko-Systeme wurden im Juli 2026 verschoben",
          "ab 2. Dezember 2027 für Einsatzbereiche wie Bewerberauswahl und Justiz",
          "ab 2. August 2028 für KI in Produkten", "KI ist nicht allgemein verboten",
          "2026/1744")
NATUR = ("Österreich hat im Rat am 17. Juni 2024 dafür gestimmt", "11308/24",
         "mindestens 20 % der Landfläche und mindestens 20 % der Meeresfläche")
PLASTIK = ("2024 rund 176 Mio. EUR", "0,80 EUR pro kg", "In Kraft: 2021-06-01",
           "rückwirkend ab 1. Jänner 2021")


@pytest.mark.parametrize("claim, soll, celex", [
    ("Der AI Act reguliert Hochrisiko-Systeme seit August 2026", AI_ACT, "02024R1689-20260727"),
    ("Die KI-Verordnung gilt seit 2026 für die Bewerberauswahl", AI_ACT, "02024R1689-20260727"),
    ("Das KI-Gesetz der EU ist voll in Kraft", AI_ACT, "02024R1689-20260727"),
    ("EU KI-Verordnung", AI_ACT, "02024R1689-20260727"),
    ("Österreich hat gegen das Renaturierungsgesetz gestimmt", NATUR, "32024R1991"),
    ("Österreich war gegen die EU-Renaturierungsverordnung", NATUR, "32024R1991"),
    ("Die EU-Plastiksteuer kostet Österreich 220 Millionen Euro", PLASTIK, "32020D2053"),
])
def test_richtige_angabe_steht_ungekuerzt_im_prompt(claim, soll, celex):
    text, url = _erster_treffer(claim)
    for angabe in soll:
        assert angabe in text, angabe
    assert "[…]" not in text
    assert url.endswith("CELEX:" + celex)


@pytest.mark.parametrize("alt", [
    "ab 2026 reguliert", "volle Anwendung ab August 2026",
    "AT hat dagegen gestimmt", "ca. 220 Mio", "C-373/20",
])
def test_alte_angabe_ist_weg(alt):
    assert alt not in ROH


@pytest.mark.parametrize("claim", [
    "Der AI Act reguliert Hochrisiko-Systeme seit August 2026",
    "Die KI-Verordnung gilt seit 2026 für die Bewerberauswahl",
    "Das KI-Gesetz der EU ist voll in Kraft",
])
def test_notiz_zum_ai_act_kommt_mit_den_neuen_terminen_an(claim):
    analyse = {"claim": claim, "original_claim": claim, "entities": []}
    terme = S._prompt_claim_terms(analyse, claim)
    treffer = S.nach_claim_abdeckung(
        asyncio.run(D.search_dach_factbook(analyse))["results"], terme)
    notiz = S._claim_centered_truncate(
        treffer[0]["description"], terme, S.prompt_budget("description", 0))
    assert "ab 2. Dezember 2027 und 2. August 2028" in notiz
