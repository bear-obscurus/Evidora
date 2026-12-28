"""RIS: „Der Nationalrat hat <Jahr> beschlossen, das <Gesetz> zu ändern“.

Anlass (28.12.2026): Sechs wahre Sätze dieser Art, je drei Läufe: neunmal `false`,
dreimal `unverifiable`. Die Titelsuche brachte die Novellen anderer Jahre, das BGBl
des genannten Jahres stand dahinter oder fehlte, weil Sammelgesetze anders heißen.

Seither liest der Dienst die amtliche Änderungsliste des Gesetzes (konsolidiertes
Recht, § 0) und den Beschlusstag aus dem BGBl. Ein Eintrag steht an erster Stelle.

Die Antworten in `fixtures/ris_beschluss_jahr.json` sind echte RIS-Antworten vom
28.12.2026, gekürzt: nur gelesene Felder, Änderungen ab 2018, bei großen Listen nur
die zutreffenden Dokumente. Gegenprobe der Tage: Parlamentsseiten (dritte Lesung).

Keine Netzabfrage, kein Modell.
"""

import asyncio
import json
from pathlib import Path

import pytest

from services import ris
from services.reranker import _AUTHORITATIVE_INDICATORS
from services.synthesizer import _prompt_claim_terms, nach_claim_abdeckung

ANTWORTEN = json.loads((Path(__file__).parent / "fixtures" / "ris_beschluss_jahr.json")
                       .read_text(encoding="utf-8"))
NEU = "ris_beschluss_jahr"


def _schluessel(params):
    felder = {k: v for k, v in params.items()
              if k in ("Applikation", "Bgblnummer", "Suchworte", "Titel")}
    if "Fassung.FassungVom" in params:
        felder["Fassung.FassungVom"] = None
    return " | ".join("geltend" if felder[k] is None else f"{k}={felder[k]}"
                      for k in sorted(felder))


@pytest.fixture
def abfragen(monkeypatch):
    """Ersetzt das Netz; gibt die Liste der gestellten Abfragen zurück.

    Eine Abfrage ohne aufgezeichnete Antwort lässt den Test am Ende scheitern:
    `search_ris` fängt Fehler der Änderungsliste ab, ein KeyError fiele nicht auf.
    """
    gestellt = []

    async def _query_ris(_client, params):
        gestellt.append(_schluessel(params))
        return [{"Data": {"Metadaten": {"Bundesrecht": r}}}
                for r in ANTWORTEN.get(_schluessel(params), [])]

    monkeypatch.setattr(ris, "_query_ris", _query_ris)
    monkeypatch.setattr(ris, "_query_cache", {})
    yield gestellt
    assert [a for a in gestellt if a not in ANTWORTEN] == []


def _suche(claim):
    analyse = {"claim": claim, "original_claim": claim, "entities": ["Nationalrat"]}
    ergebnis = asyncio.run(ris.search_ris(analyse))["results"]
    return nach_claim_abdeckung(ergebnis, _prompt_claim_terms(analyse, claim))


def _beschluesse(claim):
    return [r for r in _suche(claim) if r["indicator"] == NEU]


# --------------------------------------------------------------------------
# Der Beleg ist da, steht vorne und nennt den Tag
# --------------------------------------------------------------------------

# (Behauptung, Beschluss, BGBl, kundgemacht)
WAHR = [
    # Sammelgesetz „Budgetbegleitgesetz 2025“
    ("Der Nationalrat hat 2025 beschlossen, das Klimabonusgesetz zu ändern",
     "16. Juni 2025", "BGBl. I Nr. 25/2025", "30. Juni 2025"),
    # Genitiv: „Klimabonusgesetzes“ findet im konsolidierten Recht nichts
    ("2025 beschloss der Nationalrat eine Novelle des Klimabonusgesetzes",
     "16. Juni 2025", "BGBl. I Nr. 25/2025", "30. Juni 2025"),
    # Auch der Langtitel nennt das Gesetz nicht: „über die Auszeichnung von Preisen“
    ("Der Nationalrat hat 2022 beschlossen, das Preisauszeichnungsgesetz zu ändern",
     "6. Juli 2022", "BGBl. I Nr. 110/2022", "19. Juli 2022"),
    # Beschluss im Dezember, Kundmachung im Jänner
    ("Der Nationalrat hat 2018 beschlossen, das Studentenheimgesetz zu ändern",
     "12. Dezember 2018", "BGBl. I Nr. 15/2019", "15. Jänner 2019"),
    # Kürzel statt Name
    ("2024 hat der Nationalrat das B-VG geändert",
     "3. Juli 2024", "BGBl. I Nr. 88/2024", None),
]


@pytest.mark.parametrize("claim,beschluss,bgbl,kundgemacht", WAHR)
def test_beschluss_steht_an_erster_stelle(abfragen, claim, beschluss, bgbl, kundgemacht):
    erster = _suche(claim)[0]
    assert erster["indicator"] == NEU
    assert beschluss in erster["indicator_name"] and bgbl in erster["indicator_name"]
    assert erster["display_value"].startswith(f"Der Nationalrat hat am {beschluss} ")
    assert bgbl in erster["display_value"]
    if kundgemacht:
        assert f"kundgemacht am {kundgemacht}." in erster["display_value"]
    assert erster["url"].startswith("https://www.ris.bka.gv.at/eli/bgbl/")


def test_wortlaut(abfragen):
    assert _suche(WAHR[0][0])[0]["display_value"] == (
        "Der Nationalrat hat am 16. Juni 2025 beschlossen, das Klimabonusgesetz zu ändern. "
        "Der Beschluss steht in BGBl. I Nr. 25/2025 (Budgetbegleitgesetz 2025), "
        "kundgemacht am 30. Juni 2025.")


def test_nur_kundgemacht_im_genannten_jahr(abfragen):
    """2019 kundgemacht, 2018 beschlossen: Der Eintrag nennt beide Tage."""
    e, = _beschluesse("Der Nationalrat hat 2019 beschlossen, das Studentenheimgesetz zu ändern")
    assert "am 12. Dezember 2018 beschlossen" in e["display_value"]
    assert "kundgemacht am 15. Jänner 2019" in e["display_value"]
    assert e["year"] == "2018"


def test_mehrere_aenderungen_im_jahr(abfragen):
    e, = _beschluesse("Der Nationalrat hat 2022 das Epidemiegesetz geändert")
    assert "am 18. November 2022" in e["display_value"]
    assert "Weitere Beschlüsse zu diesem Gesetz, unter anderem: 7. Juli 2022" in e["display_value"]


def test_nicht_mehr_geltendes_gesetz(abfragen):
    """Heute außer Kraft: Die Liste kommt aus der Abfrage ohne Stichtag."""
    e, = _beschluesse("Der Nationalrat hat 2022 das COVID-19-Maßnahmengesetz geändert")
    assert "am 7. Juli 2022 beschlossen, das COVID-19-Maßnahmengesetz zu ändern" in e["display_value"]
    assert "Applikation=BrKons | geltend | Titel=COVID-19-Maßnahmengesetz" in abfragen


def test_zwei_gesetze_bleiben_getrennt(abfragen):
    texte = [e["display_value"] for e in _beschluesse(
        "Der Nationalrat hat 2018 das Studentenheimgesetz und das Arbeitsruhegesetz geändert")]
    assert len(texte) == 2
    heim, = [t for t in texte if "Studentenheimgesetz" in t]
    ruhe, = [t for t in texte if "das Arbeitsruhegesetz" in t]
    assert "12. Dezember 2018" in heim and "12. Dezember 2018" not in ruhe
    assert "5. Juli 2018" in ruhe and "5. Juli 2018" not in heim


def test_erlassen_wenn_das_jahr_zweimal_dasteht(abfragen):
    """Einmal gehört 2019 zum Namen, einmal ist es das Jahr des Beschlusses."""
    e, = _beschluesse("Der Nationalrat hat 2019 das Ziviltechnikergesetz 2019 beschlossen")
    assert e["display_value"].startswith(
        "Der Nationalrat hat am 28. März 2019 das Ziviltechnikergesetz 2019 beschlossen.")


def test_ueberlebt_den_filter_des_rerankers():
    """Sonst entscheidet die Ähnlichkeit, ob der Beleg in den Prompt kommt."""
    assert NEU in _AUTHORITATIVE_INDICATORS


# --------------------------------------------------------------------------
# Gegenrichtung: kein Eintrag, der etwas Falsches stützt
# --------------------------------------------------------------------------

OHNE_EINTRAG = [
    # In diesem Jahr keine Änderung. „Nicht geändert“ behauptet der Dienst nicht.
    "Der Nationalrat hat 2021 beschlossen, das Preisauszeichnungsgesetz zu ändern",
    # PrAG ist auch das Preisauszeichnungsgesetz, und das wurde 2022 geändert.
    "Der Nationalrat hat 2022 das Progressionsabgeltungsgesetz 2025 – PrAG beschlossen",
    # 2019 gehört zum Namen, ein Jahr des Beschlusses nennt der Satz nicht.
    "Der Nationalrat hat das Ziviltechnikergesetz 2019 beschlossen",
    # Allgemeines, Gewerbliches oder Bauern-? Der ganze Name fehlt.
    "Der Nationalrat hat 2024 das Sozialversicherungsgesetz geändert",
]


@pytest.mark.parametrize("claim", OHNE_EINTRAG)
def test_kein_eintrag(abfragen, claim):
    ergebnis = _suche(claim)
    assert ergebnis and not [r for r in ergebnis if r["indicator"] == NEU]


def test_ohne_jahr_bleibt_alles_wie_bisher(abfragen):
    ergebnis = _suche("Der Nationalrat hat das Klimabonusgesetz geändert")
    assert {r["indicator"] for r in ergebnis} == {"ris_bgbl", "context"}
    assert not [a for a in abfragen if "Applikation=" in a]


def test_bisherige_belege_bleiben(abfragen):
    ergebnis = _suche(WAHR[0][0])
    namen = " ".join(r["indicator_name"] for r in ergebnis if r["indicator"] == "ris_bgbl")
    assert "BGBl. I Nr. 58/2024" in namen and "BGBl. I Nr. 204/2023" in namen
    assert len({r["url"] for r in ergebnis}) == len(ergebnis)


def test_fehler_in_der_liste_kostet_nicht_das_ris(abfragen, monkeypatch):
    def kaputt(*_):
        raise ValueError("unerwartetes Datum")
    monkeypatch.setattr(ris, "_format_beschluss_entry", kaputt)
    assert {r["indicator"] for r in _suche(WAHR[0][0])} == {"ris_bgbl", "context"}


def test_zweite_suche_ohne_neue_abfragen_und_ohne_claim_im_speicher(abfragen):
    claim = WAHR[0][0]
    _suche(claim)
    n = len(abfragen)
    _suche(claim)
    assert len(abfragen) == n
    assert not [k for k in ris._query_cache if "beschlossen" in k]
