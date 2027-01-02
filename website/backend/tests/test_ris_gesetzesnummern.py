"""RIS-Direktlinks: Jede Gesetzesnummer gehört zu dem Gesetz, das danebensteht.

Anlass (28.12.2026): Zwei Nummern in `LAW_REGISTRY` führten auf fremde Gesetze.
Der Link zum ORF-Beitrag öffnete eine Vereinbarung über Visa in Nikosia und
Skopje (20008302), der zum Hochschulgesetz das 2. COVID-19-Hochschulgesetz
(20011522). Beide Seiten laden fehlerfrei, deshalb fiel es keiner Link-Prüfung
auf; falsch war nur, welches Gesetz dort steht.

`GEPRUEFT` ist am 2.1.2027 am RIS abgelesen, alle 27 Nummern, Feld „Kurztitel“:

  https://data.bka.gv.at/ris/api/v2.6/Bundesrecht?Applikation=BrKons
    &Gesetzesnummer=<Nr>&Abschnitt.Von=0&Abschnitt.Bis=0
    &Abschnitt.Typ=Paragraph&Fassung.FassungVom=<heute>

Wer ein Gesetz ergänzt, fragt dort nach und trägt ein, was das RIS antwortet,
nicht, was im Code steht. Sonst prüft der Test nur sich selbst.

Keine Netzabfrage, kein Modell.
"""

import pytest

from services.ris import (
    _TOPIC_TO_LAW,
    LAW_REGISTRY,
    _extract_law_paragraph_refs,
    _extract_topic_law_refs,
    _format_law_section_entry,
    _format_topic_law_entry,
)

# Gesetzesnummer -> (Kurztitel im RIS, Kürzel in LAW_REGISTRY)
GEPRUEFT = {
    "10000138": ("Bundes-Verfassungsgesetz", ("b-vg",)),
    "10000245": ("Verfassungsgerichtshofgesetz 1953", ("vfgg",)),
    "10001622": ("Allgemeines bürgerliches Gesetzbuch", ("abgb",)),
    "10001848": ("Urheberrechtsgesetz", ("urhg",)),
    "10002296": ("Strafgesetzbuch", ("stgb",)),
    "10002326": ("Strafprozeßordnung 1975", ("stpo",)),
    "10002531": ("Mietrechtsgesetz", ("mrg",)),
    "10004570": ("Einkommensteuergesetz 1988", ("estg",)),
    "10004873": ("Umsatzsteuergesetz 1994", ("ustg",)),
    "10005768": ("Allgemeines Verwaltungsverfahrensgesetz 1991", ("avg",)),
    "10007517": ("Gewerbeordnung 1994", ("gewo",)),
    "10008115": ("Vertragsbedienstetengesetz 1948", ("vbg",)),
    "10008147": ("Allgemeines Sozialversicherungsgesetz", ("asvg",)),
    "10008163": ("Gehaltsgesetz 1956", ("gehg",)),
    "10008210": ("Pensionsgesetz 1965", ("pg", "pg1965")),
    "10008235": (
        "Land- und forstwirtschaftliches Landesvertragslehrpersonengesetz",
        ("llvg",)),
    "10008470": ("Beamten-Dienstrechtsgesetz 1979", ("bdg",)),
    "10008549": ("Landeslehrer-Dienstrechtsgesetz", ("ldg",)),
    "10009265": ("Schulorganisationsgesetz", ("schog",)),
    "10009575": ("Schulzeitgesetz 1985", ("schzg",)),
    "10009576": ("Schulpflichtgesetz 1985", ("schpflg",)),
    "10009600": ("Schulunterrichtsgesetz", ("schug",)),
    "20004240": ("Asylgesetz 2005", ("asylg",)),
    "20004241": ("Fremdenpolizeigesetz 2005", ("fpg",)),
    "20004626": ("Hochschulgesetz 2005", ("hg", "hochschulg")),
    "20009982": ("Bildungsdirektionen-Einrichtungsgesetz", ("bd-eg", "bdeg")),
    "20012352": ("ORF-Beitrags-Gesetz 2024", ("orfbeitrg", "orf-beitrg")),
}
JE_KUERZEL = {k: (nr, titel)
              for nr, (titel, kuerzel) in GEPRUEFT.items() for k in kuerzel}


def _name(anzeige):
    """„Strafgesetzbuch (StGB)“ -> „Strafgesetzbuch“"""
    return anzeige.rsplit(" (", 1)[0]


def test_jeder_eintrag_steht_in_der_geprueften_liste():
    """Ein neues Gesetz ohne Nachfrage beim RIS fällt hier auf."""
    assert set(LAW_REGISTRY) == set(JE_KUERZEL)


@pytest.mark.parametrize("kuerzel", sorted(JE_KUERZEL))
def test_nummer_gehoert_zum_gesetz(kuerzel):
    assert LAW_REGISTRY[kuerzel][0] == JE_KUERZEL[kuerzel][0]


@pytest.mark.parametrize("kuerzel", sorted(JE_KUERZEL))
def test_anzeigename_ist_der_kurztitel_im_ris(kuerzel):
    assert _name(LAW_REGISTRY[kuerzel][1]) == JE_KUERZEL[kuerzel][1]


@pytest.mark.parametrize("claim, nummer", [
    ("Die ORF-Haushaltsabgabe ist eine Zwangssteuer", "20012352"),
    ("Der ORF-Beitrag muss auch ohne Fernseher bezahlt werden", "20012352"),
    ("Pädagogische Hochschulen bilden in Österreich Lehrer aus", "20004626"),
])
def test_link_aus_dem_thema(claim, nummer):
    eintraege = [_format_topic_law_entry(k, b)
                 for k, b in _extract_topic_law_refs(claim)]
    assert [e["url"].rsplit("=", 1)[1] for e in eintraege] == [nummer]
    assert GEPRUEFT[nummer][0] in eintraege[0]["indicator_name"]


@pytest.mark.parametrize("claim, nummer", [
    ("§ 3 ORF-BeitrG verpflichtet jeden Haushalt zur Zahlung", "20012352"),
    ("§ 8 HG regelt die Pädagogischen Hochschulen", "20004626"),
])
def test_link_aus_dem_paragraphen(claim, nummer):
    eintraege = [_format_law_section_entry(*ref)
                 for ref in _extract_law_paragraph_refs(claim)]
    assert [e["url"].rsplit("=", 1)[1] for e in eintraege] == [nummer]
    assert GEPRUEFT[nummer][0] in eintraege[0]["indicator_name"]


@pytest.mark.parametrize(
    "kuerzel, beschreibung",
    [(k, b) for _, k, b in _TOPIC_TO_LAW if " — " in b],
    ids=[k for _, k, b in _TOPIC_TO_LAW if " — " in b])
def test_beschreibung_nennt_dasselbe_gesetz(kuerzel, beschreibung):
    """Name und Beschreibung stehen im selben Beleg untereinander."""
    assert _name(beschreibung.split(" — ")[0]) == JE_KUERZEL[kuerzel][1]
