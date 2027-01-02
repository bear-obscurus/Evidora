"""Die Muster E, G, G2, H und P geben jedem Namen seine eigene Zahl (2.1.2027).

Live (Prod 02f442d): Das Modell urteilte richtig false, G2 machte true. Die
Zahlensuche nahm immer die erste Zahl HINTER dem Namen. In "61 % dem eigenen
Parlament und 59 % der eigenen Regierung" bekam so das Parlament die 59 %.
Steht die Zahl vor dem Namen, schweigen die Muster jetzt. E und P gaben die
Zahl dem zuletzt davor genannten Namen und machten denselben Fehler. Modellfrei.
"""
import pytest

from services.verdict_postprocess import (
    _entity_percent_from_summary, _generic_comparison_pair,
    apply_verdict_postprocessing)

EU_CLAIM = "Die Österreicher vertrauen der EU mehr als dem eigenen Parlament"
# Echte Prod-Antwort vom 2.1.2027, 08:22 UTC
LIVE = ("Laut Standard-Eurobarometer 106 (Herbst 2026) vertrauen 55 % der "
        "Österreicher der EU, aber 61 % dem eigenen Parlament und 59 % der "
        "eigenen Regierung. Die Behauptung, die Österreicher vertrauten der EU "
        "mehr als dem Parlament, ist damit falsch.")


def _urteil(claim, label, summary):
    r = {"verdict": label, "confidence": 0.85, "summary": summary,
         "nuance": "", "evidence": []}
    neu = apply_verdict_postprocessing(r, [], claim)
    return (neu if isinstance(neu, dict) else r)["verdict"]


def test_live_fall_bleibt_false():
    assert _urteil(EU_CLAIM, "false", LIVE) == "false"


@pytest.mark.parametrize("claim,label,summary", [
    # G2: Photovoltaik bekam die 59 % der Wasserkraft
    ("Windkraft liefert in Österreich mehr Strom als Photovoltaik", "false",
     "55 % entfallen auf Windkraft, aber 61 % auf Photovoltaik und 59 % auf "
     "Wasserkraft."),
    # G: Kärnten bekam die Zahl Tirols, Tirol die Salzburgs. Schwieg G allein,
    # sprang P ein und drehte ebenso.
    ("In Kärnten ist der Ausländeranteil höher als in Tirol", "false",
     "12,6 % sind es in Kärnten, 13,9 % in Tirol und 11,1 % in Salzburg."),
    # H: Kärnten bekam die Zahl Tirols
    ("In Kärnten liegt der Ausländeranteil über 13 Prozent", "true",
     "13,9 % sind es in Kärnten, 12,6 % in Tirol."),
    # E: die 13,9 % Tirols bestätigten den Claim über Kärnten
    ("In Kärnten liegt der Ausländeranteil über 13 Prozent", "false",
     "12,6 % sind es in Kärnten, 13,9 % in Tirol."),
    ("In Kärnten liegt der Ausländeranteil über 13 Prozent", "false",
     "13,9 % sind es in Tirol, aber 12,6 % in Kärnten."),
    ("In Kärnten liegt der Ausländeranteil über 13 Prozent", "false",
     "12,6 % bzw. 13,9 % sind es in Kärnten bzw. Tirol."),
    ("In Tirol liegt der Ausländeranteil über 13 Prozent", "false",
     "13,9 % bzw. 12,6 % sind es in Kärnten bzw. Tirol."),
    # H: Tirol bekam die Zahl Kärntens, weil "und" davor trennt
    ("In Tirol liegt der Ausländeranteil über 13 Prozent", "true",
     "18,1 % und 13,9 % entfallen auf Salzburg und Tirol, 12,6 % auf "
     "Kärnten."),
    ("In Tirol liegt der Ausländeranteil über 13 Prozent", "true",
     "Bei Salzburg und Tirol sind es 12,6 % und 13,9 %."),
    # P: die Zahl Salzburgs ging an Tirol
    ("In Kärnten ist der Ausländeranteil höher als in Tirol", "true",
     "Während 13,9 % Kärnten nennen, sind es 12,6 % bei Tirol und 18,1 % bei "
     "Salzburg."),
])
def test_zahl_vor_dem_namen_dreht_nichts(claim, label, summary):
    assert _urteil(claim, label, summary) == label


@pytest.mark.parametrize("claim,label,soll,summary", [
    ("Windkraft liefert in Österreich mehr Strom als Photovoltaik", "false",
     "true", "Auf Windkraft entfallen 13,8 %, auf Photovoltaik 7,5 %."),
    ("In Kärnten ist der Ausländeranteil höher als in Tirol", "true", "false",
     "In Kärnten sind es 12,6 %, in Tirol 13,9 % und in Salzburg 11,1 %."),
    ("In Kärnten ist der Ausländeranteil höher als in Tirol", "true", "false",
     "Kärnten liegt mit 12,6 % hinter Tirol mit 13,9 %."),
    ("In Kärnten liegt der Ausländeranteil über 13 Prozent", "true", "false",
     "In Kärnten sind es 12,6 %, in Tirol 13,9 %."),
    # Klammer, Doppelpunkt und Schuljahr trennen Name und Zahl nicht
    ("Festgeld bringt in Österreich mehr Zinsen als ein Sparbuch", "false",
     "true", "Täglich fällige Einlagen (Sparbuch) bringen 0,45 %, gebundene "
     "Einlagen (Festgeld) 2,14 %."),
    ("In Kärnten ist der Ausländeranteil höher als in Tirol", "true", "false",
     "Kärnten (Stand 2026): 12,6 %, Tirol: 13,9 %."),
    ("In Kärnten ist der Ausländeranteil höher als in Tirol", "true", "false",
     "Kärnten (12,6 %) liegt hinter Tirol (13,9 %)."),
    ("In Kärnten ist der Ausländeranteil höher als in Tirol", "true", "false",
     "In Kärnten waren es 2025/2026 12,6 %, in Tirol 13,9 %."),
    ("In Kärnten ist der Ausländeranteil höher als in Tirol", "true", "false",
     "In Kärnten sind es nach dem Register 12,6 %, in Tirol 13,9 %."),
])
def test_name_vor_der_zahl_korrigiert_weiter(claim, label, soll, summary):
    """Gegenrichtung: Die Muster dürfen dort nicht verstummen."""
    assert _urteil(claim, label, summary) == soll


def _wert(name, text, andere=()):
    return _entity_percent_from_summary(name, text, word_boundary=True,
                                        others=andere, window_len=90)


def test_zahl_davor_ist_nur_gegenprobe():
    # gleicher Wert davor: die Zahl bleibt eindeutig
    assert _wert("kärnten", "in kärnten sind es 13,9 %. die 13,9 % in kärnten "
                 "sind viel.") == 13.9
    # anderer Wert davor: mehrdeutig
    assert _wert("kärnten", "in kärnten sind es 13,9 %. früher waren 9,1 % in "
                 "kärnten üblich.") is None
    # nur davor: kein Wert
    assert _wert("kärnten", "13,9 % sind es in kärnten.") is None


def test_zahl_des_vorigen_satzteils_stoert_nicht():
    """Das Komma der Dezimalzahl trennt nicht, das Komma im Satz schon."""
    text = "in kärnten 13,94 %, in niederösterreich 12,57 %"
    assert _wert("niederösterreich", text, ("kärnten",)) == 12.57
    assert _wert("kärnten", text, ("niederösterreich",)) == 13.94


def test_kuerzel_wird_nicht_durch_anderes_hauptwort_ersetzt():
    """"EU" fiel als zu kurz weg, verglichen wurde "Österreicher"."""
    summary = ("Die Österreicher vertrauen der eigenen Regierung zu 65 %, dem "
               "eigenen Parlament zu 61 % und der EU zu 55 %.")
    assert _urteil(EU_CLAIM, "false", summary) == "false"


def test_kuerzel_als_zweite_seite_ergibt_kein_paar():
    assert _generic_comparison_pair(
        "Die Österreicher vertrauen dem eigenen Parlament mehr als der EU in "
        "Brüssel") is None


def test_kuerzel_als_ort_verhindert_keine_korrektur():
    assert _urteil("Windkraft liefert in der EU mehr Strom als Photovoltaik",
                   "false", "In der EU kommt Windkraft auf 19 %, Photovoltaik "
                   "auf 11 %.") == "true"
