"""Pattern A prueft, WEM die Begruendung den Superlativ zuschreibt.

Live an evidora.eu, 27.12.2026: "Im Burgenland war die Zustimmung zur
Wehrpflicht 2013 am hoechsten". Das Modell gab richtig ``false``, die
Begruendung nannte Vorarlberg mit 66,2 % als hoechsten Wert — und die
Nachbearbeitung machte ``true`` daraus.

Der vorhandene Schutz sah den Traeger nur HINTER dem Superlativ ("die
hoechste Quote hat X") oder wenn er ein Staat war. Die haeufigste Stellung
im Deutschen ist "X hat die hoechste Quote". Ausserdem galt der gegenteilige
Superlativ ("die niedrigste") als Bestaetigung fuer "die hoechste".

Jeder Satz wird mit zwei Claims geprueft: Der richtige Traeger muss weiter
auf ``true`` korrigiert werden, der fremde darf es nicht. Ohne die erste
Haelfte waere der Test schon gruen, wenn man das Muster loescht.
"""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from services.verdict_postprocess import (  # noqa: E402
    _SATZ_GRENZE,
    _superlativ_gehoert_anderem,
    apply_verdict_postprocessing,
)


def _urteil(claim, summary, modell="false"):
    return apply_verdict_postprocessing(
        {"verdict": modell, "confidence": 0.8, "summary": summary,
         "nuance": "", "evidence": [{"url": "x"}]}, [], claim)["verdict"]


# (Begruendung, Claim mit richtigem Traeger, Claim mit fremdem Traeger)
PAARE = [
    # Der Live-Fall, Wortlaut der Begruendung von evidora.eu
    ("Die Volksbefragung 2013 zur Wehrpflicht ergab im Burgenland eine "
     "Zustimmung von 50,6 %, während Vorarlberg mit 66,2 % die höchste "
     "Zustimmung aller Bundesländer hatte.",
     "In Vorarlberg war die Zustimmung zur Wehrpflicht 2013 am höchsten",
     "Im Burgenland war die Zustimmung zur Wehrpflicht 2013 am höchsten"),
    ("Nicht das Burgenland, sondern Vorarlberg hatte mit 66,2 % die höchste "
     "Zustimmung.",
     "In Vorarlberg war die Zustimmung am höchsten",
     "Im Burgenland war die Zustimmung am höchsten"),
    # Bundeslaender
    ("In Tirol liegt die Arbeitslosigkeit bei 4,1 %, während Wien mit 11,4 % "
     "die höchste Arbeitslosigkeit aller Bundesländer hat.",
     "In Wien ist die Arbeitslosigkeit am höchsten",
     "In Tirol ist die Arbeitslosigkeit am höchsten"),
    ("Die Arbeitslosenquote war 2024 in Wien mit 11,4 % die höchste, im "
     "Burgenland lag sie bei 6 %.",
     "Wien hat die höchste Arbeitslosenquote",
     "Burgenland hat die höchste Arbeitslosenquote"),
    ("Oberösterreich verzeichnete 2023 mit 2.870 Unfällen die meisten "
     "Wildunfälle, Tirol lag bei 1.100.",
     "Oberösterreich hat die meisten Wildunfälle",
     "Tirol hat die meisten Wildunfälle"),
    # Traeger, die in keiner Laenderliste stehen
    ("Unter den Landeshauptstädten hatte Klagenfurt laut Umweltbundesamt die "
     "höchste Feinstaubbelastung.",
     "Klagenfurt hat die höchste Feinstaubbelastung",
     "Graz hat die höchste Feinstaubbelastung"),
    ("Mit rund 315 km² ist der Neusiedler See der größte See Österreichs.",
     "Der Neusiedler See ist der größte See Österreichs",
     "Der Traunsee ist der größte See Österreichs"),
    ("Laut Studie haben Pflegekräfte die höchste Burnout-Rate aller "
     "Berufsgruppen.",
     "Pflegekräfte haben die höchste Burnout-Rate",
     "Lehrer haben die höchste Burnout-Rate"),
    ("Die Volkspartei lag bei 26,3 %, die FPÖ hingegen erhielt die meisten "
     "Stimmen.",
     "Die FPÖ bekam 2024 die meisten Stimmen",
     "Die Volkspartei bekam 2024 die meisten Stimmen"),
    ("Bei Jugendlichen ist TikTok mit 62 % täglicher Nutzung Spitzenreiter, "
     "Instagram folgt mit 58 %.",
     "TikTok ist Spitzenreiter bei Jugendlichen",
     "Instagram ist Spitzenreiter bei Jugendlichen"),
    # Name mit Bindestrich
    ("Mit 1,9 Millionen Fahrgästen täglich befördert die U-Bahn die meisten "
     "Menschen, die Straßenbahn deutlich weniger.",
     "Die U-Bahn befördert die meisten Menschen",
     "Die Straßenbahn befördert die meisten Menschen"),
    # Der Traeger steht im Satz davor
    ("Klagenfurt kam auf 24 Mikrogramm. Das ist die höchste Belastung aller "
     "Landeshauptstädte.",
     "Klagenfurt hat die höchste Belastung",
     "Graz hat die höchste Belastung"),
    # Der Traeger folgt dem Verb
    ("Der Verkehr verursacht rund 28 % der Emissionen. An erster Stelle liegt "
     "die Industrie mit 34 %.",
     "Die Industrie ist Spitzenreiter bei den Emissionen",
     "Der Verkehr ist Spitzenreiter bei den Emissionen"),
    ("Die meisten Asylanträge stellten 2024 Syrer, gefolgt von Afghanen.",
     "Syrer stellen die meisten Asylanträge",
     "Afghanen stellen die meisten Asylanträge"),
    ("Hühnerfleisch hat eine deutlich bessere Bilanz. Die höchsten Emissionen "
     "verursacht Rindfleisch.",
     "Rindfleisch verursacht die höchsten Emissionen",
     "Hühnerfleisch verursacht die höchsten Emissionen"),
    ("2024 suchten Hilfsarbeiter lange; die höchste Arbeitslosenquote hatten "
     "Personen mit Pflichtschulabschluss.",
     "Personen mit Pflichtschulabschluss haben die höchste Arbeitslosenquote",
     "Akademiker haben die höchste Arbeitslosenquote"),
    # Zwei Superlative zu verschiedenen Groessen
    ("Der Sektor Verkehr weist den größten Anstieg seit 1990 auf, während die "
     "Industrie die meisten Emissionen verursacht.",
     "Die Industrie verursacht die meisten Emissionen",
     "Die Landwirtschaft verursacht die meisten Emissionen"),
    # Thema geteilt, Land fremd
    ("Norwegen führt den RSF Pressefreiheits-Index 2026 mit 92,7/100 Punkten "
     "an (Rang 1/180) und war auch 2024 mit 91,89 Punkten Spitzenreiter.",
     "Norwegen ist Spitzenreiter bei der Pressefreiheit",
     "Finnland ist Spitzenreiter bei der Pressefreiheit"),
    # Geteiltes Gattungswort, anderer Name
    ("Die Zeitung Krone erhielt 2024 mit 22,4 Mio. € die meisten Inserate.",
     "Die Zeitung Krone bekommt die meisten Inserate",
     "Die Zeitung Österreich bekommt die meisten Inserate"),
    ("Die Universität Wien hat mit rund 85.000 die meisten Studierenden, die "
     "Universität Graz kommt auf 30.000.",
     "Die Universität Wien hat die meisten Studierenden",
     "Die Universität Graz hat die meisten Studierenden"),
    ("Die Partei FPÖ stellt seit 2024 mit 57 Sitzen die meisten Abgeordneten.",
     "Die FPÖ stellt die meisten Abgeordneten",
     "Die Partei ÖVP stellt die meisten Abgeordneten"),
    ("Der Sender Ö3 erreicht mit 32 % die meisten Hörer, Kronehit folgt.",
     "Ö3 hat die meisten Hörer",
     "Der Sender Kronehit hat die meisten Hörer"),
    ("Im Index zur Pressefreiheit führt Norwegen; Norwegen hat damit die "
     "höchste Punktzahl.",
     "norwegen hat die höchste punktzahl bei der pressefreiheit",
     "schweden hat die höchste punktzahl bei der pressefreiheit"),
    # Der Traeger ist ein Jahr
    ("2022 war die Inflation in Österreich mit 8,6 % die höchste seit den "
     "1970er-Jahren, 2023 lag sie bei 7,8 %.",
     "2022 war die Inflation am höchsten",
     "2023 war die Inflation am höchsten"),
]


@pytest.mark.parametrize("summary,_eigen,fremd", PAARE,
                         ids=[p[2][:45] for p in PAARE])
@pytest.mark.parametrize("modell", ["false", "mostly_false"])
def test_fremder_traeger_dreht_das_urteil_nicht(summary, _eigen, fremd, modell):
    assert _urteil(fremd, summary, modell) == modell


@pytest.mark.parametrize("summary,eigen,_fremd", PAARE,
                         ids=[p[1][:45] for p in PAARE])
def test_eigener_traeger_wird_weiter_korrigiert(summary, eigen, _fremd):
    assert _urteil(eigen, summary) == "true"


@pytest.mark.parametrize("claim,summary", [
    ("Graz hat die höchste Feinstaubbelastung",
     "Graz hat die niedrigste Feinstaubbelastung aller Landeshauptstädte."),
    ("Das Burgenland hatte die höchste Zustimmung",
     "Das Burgenland hatte neben Wien die niedrigste Zustimmung."),
    ("Tirol hat die niedrigste Quote",
     "Tirol hat mit 9 % die höchste Quote."),
    ("Oberösterreich hat die höchste Quote",
     "Oberösterreich hat die niedrigste Quote, Wien die höchste."),
])
def test_gegenteiliger_superlativ_bestaetigt_nicht(claim, summary):
    assert _urteil(claim, summary) == "false"


def test_verneinter_superlativ_ohne_land_bestaetigt_nicht():
    assert _urteil(
        "Die Krone erhält die meisten Inserate",
        "Die Krone erhält nicht die meisten Inserate, sondern liegt auf Rang "
        "drei.") == "false"


# Live an evidora.eu nach dem ersten Fix (#373), Wortlaut der Begruendung:
# Modell ``false``, geliefert ``true``.
_KRONE_VOR_HEUTE = (
    "Die Zeitung Krone (Mediaprint) erhielt 2024 mit 22,4 Mio. € die meisten "
    "Inserate der öffentlichen Hand, gefolgt von Heute mit 17,9 Mio. € (Rang "
    "#2). Heute ist damit nicht der Spitzenreiter.")


def test_live_fall_zeitung_heute():
    assert _urteil("Die Zeitung Heute bekommt die meisten Inserate der "
                   "öffentlichen Hand", _KRONE_VOR_HEUTE) == "false"


def test_verneinung_fuer_andere_nimmt_dem_traeger_nichts():
    """"Heute ist nicht der Spitzenreiter" spricht nicht gegen die Krone."""
    assert _urteil("Die Krone bekommt die meisten Inserate der öffentlichen "
                   "Hand", _KRONE_VOR_HEUTE) == "true"


@pytest.mark.parametrize("claim,summary", [
    ("Graz ist Spitzenreiter beim Feinstaub",
     "Graz ist nicht mehr Spitzenreiter beim Feinstaub."),
    ("Graz ist Spitzenreiter beim Feinstaub",
     "Graz ist beim Feinstaub nicht der Spitzenreiter."),
    ("Graz ist Spitzenreiter beim Feinstaub",
     "Graz ist kein Spitzenreiter beim Feinstaub."),
    # Nur eine Verneinung fuer jemand anderen: bestaetigt nichts
    ("Graz ist Spitzenreiter beim Feinstaub",
     "Klagenfurt ist nicht der Spitzenreiter beim Feinstaub."),
])
def test_verneinung_mit_artikel_oder_mehr(claim, summary):
    assert _urteil(claim, summary) == "false"


def test_gleichbedeutende_adjektive_gelten_als_dieselbe_richtung():
    """"geringste" im Claim, "niedrigste" in der Begruendung."""
    assert not _superlativ_gehoert_anderem(
        "malta hat die geringste geburtenrate",
        "Malta hat mit 1,06 Kindern pro Frau die niedrigste Geburtenrate.")


@pytest.mark.parametrize("text,teile", [
    ("Gute Bilanz. Die", 2),            # endet auf z, ist nicht "z."
    ("Rund 22 Mio. Euro. Das", 2),
    ("Viele, z. B. Wien. Dann", 2),
    ("im Jahr 2024. Die", 2),
    ("bei 22.400 Fällen", 1),
])
def test_satzgrenze_kennt_abkuerzungen_nur_als_ganzes_wort(text, teile):
    assert len(_SATZ_GRENZE.split(text)) == teile
