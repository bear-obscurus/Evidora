"""„Die meisten X tun Y" ist nur bestätigt, wenn die Begründung das bejaht.

Gefunden am 27.12.2026 beim Nachspiel aller archivierten Antworten: Das Modell
gab richtig ``false``, die Begründung schloss mit „Die meisten Kinder mit
Förderbedarf besuchen also nicht die AHS-Unterstufe", und Pattern A machte
``true`` daraus. Es genügte, dass „die meisten" in beiden Texten steht.

Jede Richtung hat ihre Tests: Die falsche Drehung muss aufhören, die gewollte
Korrektur bleiben. Ohne die zweite Hälfte wäre der Test schon grün, wenn man
das Muster löscht.
"""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from services._meisten_satz import _gleich, meisten_satz_offen  # noqa: E402
from services.verdict_postprocess import apply_verdict_postprocessing  # noqa: E402


def _urteil(claim, summary, modell="false"):
    return apply_verdict_postprocessing(
        {"verdict": modell, "confidence": 0.8, "summary": summary,
         "nuance": "", "evidence": [{"url": "x"}]}, [], claim)["verdict"]


MIETE = "Die meisten Österreicher wohnen zur Miete"
EIGENTUM = "Die meisten Österreicher wohnen im Eigentum"
AHS = ("Die meisten Kinder mit Förderbedarf besuchen in Österreich die "
       "AHS-Unterstufe")

NICHT_BEJAHT = [
    # Die drei Texte aus dem Archiv, Wortlaut des Modells
    (AHS, "Nur etwa 4 von 1.000 Kindern an der AHS-Unterstufe haben einen "
          "SPF-Bescheid (2022/23), während in der gesamten Sekundarstufe I 43 "
          "von 1.000 Kinder mit Förderbedarf sind. Die meisten Kinder mit "
          "Förderbedarf besuchen also nicht die AHS-Unterstufe."),
    (AHS, "Nur etwa 4 von 1.000 Kindern an der AHS-Unterstufe haben einen "
          "SPF-Bescheid (2022/23), während in der gesamten Sekundarstufe I 43 "
          "von 1.000 betroffen sind. Die meisten Kinder mit Förderbedarf "
          "besuchen daher nicht die AHS-Unterstufe."),
    (AHS, "Nur etwa 4 von 1.000 Kindern an der AHS-Unterstufe haben einen "
          "SPF-Bescheid (2022/23), während in der gesamten Sekundarstufe I 43 "
          "von 1.000 Kinder mit Förderbedarf gezählt werden. Die meisten "
          "Kinder mit Förderbedarf besuchen also nicht die AHS-Unterstufe."),
    # Verneint
    ("Die meisten Kinder besuchen nach der Volksschule die AHS-Unterstufe",
     "Nach der Volksschule besuchten 2022/23 rund 62 % der Kinder eine "
     "Mittelschule. Die meisten Kinder besuchen also nicht die "
     "AHS-Unterstufe, sondern eine Mittelschule."),
    ("Die meisten E-Autos brennen bei Unfällen",
     "Studien zeigen, dass die meisten E-Autos bei Unfällen nicht brennen; "
     "das Risiko ist geringer als bei Verbrennern."),
    ("Die meisten Schüler schaffen die Matura nicht",
     "2024 bestanden 95 % im Haupttermin. Die meisten Schüler schaffen die "
     "Matura."),
    # Anderer Inhalt, ganz ohne „nicht"
    (MIETE, "Die meisten Österreicher wohnen im Eigentum, nur 43 % wohnen zur "
            "Miete."),
    (MIETE, "Die meisten Österreicher wohnen im Eigentum und nur 43 % zur "
            "Miete."),
    (MIETE, "Die meisten Österreicher wohnen lieber im Eigentum als zur "
            "Miete."),
    ("Die meisten Österreicher sind gegen die Neutralität",
     "Laut Umfragen (Gallup 2024) sind die meisten Österreicher für die "
     "Neutralität (rund 78 %)."),
    ("Die meisten Kinder unter drei besuchen einen Kindergarten",
     "Die meisten Kinder unter drei werden zu Hause betreut, 34 % besuchen "
     "eine Einrichtung."),
    ("Die meisten Waldbrände entstehen durch Menschen",
     "Die meisten Waldbrände entstehen durch Blitze, durch Menschen ein "
     "Drittel."),
    # Andere Gruppe
    (MIETE, "Die meisten Österreicher unter 30 wohnen zur Miete, insgesamt "
            "überwiegt das Eigentum."),
    (MIETE, "Die meisten Österreicher, die zur Miete wohnen, leben in Wien."),
    ("Die meisten Pfleger in Österreich kommen aus dem Ausland",
     "Die meisten Pfleger in der 24-Stunden-Betreuung kommen aus dem Ausland; "
     "in Spitälern und Heimen sind es rund 17 %."),
    # Anderer Ort
    (MIETE, "Nur in Wien wohnen die meisten Menschen zur Miete, "
            "österreichweit sind es 43 %."),
    ("Die meisten Wiener wohnen im Eigentum",
     "In Wien liegt die Eigentumsquote bei rund 19 %. Österreichweit wohnen "
     "die meisten Menschen im Eigentum."),
    ("Die meisten syrischen Flüchtlinge leben in Österreich",
     "Die meisten syrischen Flüchtlinge leben in Nachbarstaaten ihrer "
     "Heimat."),
    # Eingeschränkt, gewünscht, vergangen
    (EIGENTUM, "Die meisten Österreicher (57 %) wollen im Eigentum wohnen, "
               "48 % tun es."),
    (MIETE, "Früher wohnten die meisten Österreicher zur Miete, heute "
            "überwiegt das Eigentum."),
    # Wiedergegeben, nicht bejaht
    ("Die meisten Menschen in Österreich heizen mit Gas",
     "Die Behauptung, dass die meisten Menschen in Österreich mit Gas heizen, "
     "lässt sich nicht belegen: 2023 waren es 22 % der Haushalte."),
    (MIETE, "Es gibt keine Daten, die zeigen, dass die meisten Österreicher "
            "zur Miete wohnen."),
    (MIETE, "Oft heißt es, die meisten Österreicher wohnen zur Miete. Das ist "
            "falsch, die Eigentumsquote liegt bei 48 %."),
    # Andere Schreibweisen derselben Behauptung
    ("die meisten österreicher wohnen zur miete", EIGENTUM + "."),
    ("Stimmt es, dass die meisten Österreicher zur Miete wohnen?",
     EIGENTUM + "."),
    ("In Österreich wohnen die meisten Menschen zur Miete", EIGENTUM + "."),
    ("Weltweit leben die meisten Menschen in Demokratien",
     "Laut V-Dem leben weltweit 28 % in Demokratien; die meisten Menschen "
     "leben in Autokratien."),
    ("In Tirol leben die meisten Menschen vom Tourismus",
     "In Tirol hängen rund 25 % der Arbeitsplätze am Tourismus; die meisten "
     "Menschen leben von Industrie, Handel und Dienstleistungen."),
    ("Österreicher wohnen meistens zur Miete", EIGENTUM + "."),
    ("Der größte Teil der Österreicher wohnt zur Miete",
     "Der größte Teil der Österreicher wohnt im Eigentum."),
]

BEJAHT = [
    (EIGENTUM, "Die meisten Österreicher wohnen im Eigentum (rund 52 %)."),
    (EIGENTUM, "Die meisten Österreicher – rund 52 % – wohnen im Eigentum."),
    (EIGENTUM, "Die meisten Österreicher wohnen im Eigentum, nur 43 % wohnen "
               "zur Miete."),
    (EIGENTUM, "Von den Österreichern wohnen 43 % zur Miete, die meisten "
               "wohnen im Eigentum."),
    ("die meisten österreicher wohnen im eigentum", EIGENTUM + "."),
    ("Österreicher wohnen meistens im Eigentum", EIGENTUM + "."),
    ("Der größte Teil der Österreicher wohnt im Eigentum", EIGENTUM + "."),
    # „in Österreich" darf in der Begründung fehlen
    ("Die meisten Kinder mit Förderbedarf besuchen in Österreich eine "
     "Mittelschule",
     "Die meisten Kinder mit Förderbedarf besuchen also eine Mittelschule, "
     "nicht die AHS-Unterstufe."),
    # Eine verneinte Behauptung, verneint bestätigt
    ("Die meisten Pensionisten in Österreich leben nicht in Armut",
     "Laut Statistik Austria (2024) sind rund 16 % der Pensionist:innen "
     "armutsgefährdet. Die meisten Pensionisten leben demnach nicht in "
     "Armut."),
    ("Die meisten Österreicher sind für die Neutralität",
     "Laut Umfragen (Gallup 2024) sind die meisten Österreicher für die "
     "Neutralität (rund 78 %)."),
    ("Stimmt es, dass die meisten Arbeitslosen arbeiten wollen?",
     "Laut AMS-Erhebungen wollen die meisten Arbeitslosen arbeiten."),
    ("Die meisten Deutschen wohnen zur Miete",
     "In Deutschland wohnten 2023 rund 52 % zur Miete, die meisten Deutschen "
     "wohnen also zur Miete."),
    ("Die meisten Gewalttaten gegen Frauen passieren zu Hause",
     "Die meisten Gewalttaten gegen Frauen geschehen zu Hause, meist durch "
     "Partner oder Ex-Partner."),
    ("Der größte Teil des Stroms in Österreich kommt aus Wasserkraft",
     "Der größte Teil des Stroms kommt aus Wasserkraft (rund 60 %)."),
]


@pytest.mark.parametrize("modell", ["false", "mostly_false"])
@pytest.mark.parametrize("claim,summary", NICHT_BEJAHT,
                         ids=[f"{i}-{c[:40]}"
                              for i, (c, _) in enumerate(NICHT_BEJAHT)])
def test_nicht_bejahter_satz_dreht_das_urteil_nicht(claim, summary, modell):
    assert _urteil(claim, summary, modell) == modell


@pytest.mark.parametrize("claim,summary", BEJAHT,
                         ids=[f"{i}-{c[:40]}"
                              for i, (c, _) in enumerate(BEJAHT)])
def test_bejahter_satz_wird_weiter_korrigiert(claim, summary):
    assert _urteil(claim, summary) == "true"


def test_jede_behauptung_nur_mit_ihrer_eigenen_begruendung():
    """Behauptungen über Verschiedenes bestätigen einander nicht.

    Dieser Kreuztest fand beim Bau „Weltweit leben die meisten Menschen in
    Demokratien", das jede Begründung mit „die meisten" bestätigte.
    """
    ohne_wohnen = [p for p in BEJAHT if "wohn" not in p[0].lower()]
    falsch = [(c, s) for i, (c, _) in enumerate(ohne_wohnen)
              for j, (_, s) in enumerate(ohne_wohnen)
              if i != j and _urteil(c, s) != "false"]
    assert falsch == []


@pytest.mark.parametrize("claim", [
    "Die Krone bekommt die meisten Inserate der öffentlichen Hand",
    "Oberösterreich hat die meisten Wildunfälle",
    "In Graz leben die meisten Studenten",
    "Norwegen ist Spitzenreiter bei der Pressefreiheit",
    "Der Neusiedler See ist der größte See Österreichs",
    "Krone bekommt am meisten Inserate",
    "",
])
def test_behauptungen_anderer_form_bleiben_bei_der_traegerpruefung(claim):
    assert not meisten_satz_offen(claim, "Etwas ganz anderes.")


@pytest.mark.parametrize("a,b,gleich", [
    ("wohnen", "wohnt", True), ("besuchten", "besuchen", True),
    ("haus", "haeuser", True), ("kinder", "kindern", True),
    ("schueler", "schuelerinnen", True), ("faehrt", "fahren", True),
    ("miete", "mieter", False), ("schule", "schueler", False),
    ("kinder", "kindergarten", False), ("ahs", "ahs", True),
    ("mittelschule", "mittelmeer", False),
])
def test_wortvergleich(a, b, gleich):
    assert _gleich(a, b) is gleich
