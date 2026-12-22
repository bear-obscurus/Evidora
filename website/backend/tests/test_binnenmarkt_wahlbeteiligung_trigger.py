"""Zwei Trigger-Fehler aus #327 (T, 24.11.2026), behoben in einem Zug.

1. ``eu_binnenmarkt_wirkung_2026`` (Welthandel-Pack) kannte das Alltagswort
   „gemeinsamer Markt" nicht. Seit #327 den fremden IMF-Fakt von diesem
   Claim nimmt, blieb „Der gemeinsame Markt in Europa hat die Wirtschaft um
   5 Prozent wachsen lassen" ganz ohne Beleg (Varianten-Batterie A93-4,
   Live-Probe f2 vom 24.11.). Dieselbe Batterie zeigte mehr: Die zweite
   Gruppe kannte „brachte", aber nicht „gebracht", „wachsen", „kleiner",
   „Wohlstand", „Nutzen" — „Der Binnenmarkt hat 5 Prozent mehr gebracht"
   oder „Ohne Binnenmarkt wäre die Wirtschaft 5 Prozent kleiner" trafen
   nicht, obwohl „Binnenmarkt" im Satz steht.

2. ``wahlbeteiligung_at_trends_2026`` (Demokratie-Pack) hatte Wahlnamen
   („Europawahl", „Nationalratswahl", „NRW") und bloßes „wählen",
   „Stimmabgabe", „Wahllokal" als Anker, und in der zweiten Gruppe
   „Europa", „2024", „Österreich". „Europawahl" enthält „europa" und
   erfüllte damit beide Gruppen allein — jede Europawahl zog die
   Wahlbeteiligung, auch Wahlplakate, Wahlbetrug, eine Stimmfälschung.

Gemessen vor dem Fix, exakter Pass, Katalogmenge nachgebaut (Evidora
Dokumente + ClaimReview-Index, 73.077 Texte, 4.487 Katalog-Claims, 4.570
PDF-Zeilen):

    Binnenmarkt     Katalogtexte  110 Treffer, davon 3 fremd
                    (EU-Beitritt 1995 / Neutralität, nur über „1995")
                    Katalog-Claims 8; die A93-Familie (19 Claims im Scope)
                    traf nicht
    Wahlbeteiligung Katalogtexte  136 Treffer, davon 19 fremd
                    (10 Europawahl ohne Beteiligung, 9 Nationalratswahl,
                    Parteienförderung, Wahlprognose …), PDF-Zeilen 6, alle
                    fremd

DAS NEUE MUSTER
===============
Binnenmarkt: Anker sind Binnenmarkt, single market, Cecchini und jetzt
„gemeinsamer Markt" in seinen Formen (die Mehrwort-Flexion fängt
„gemeinsamer → gemeinsame" nicht ab, darum stehen sie ausgeschrieben).
Diese Anker bekommen eine breite Wirkungsgruppe (gebracht, bracht, wachsen,
kleiner, Wohlstand, Nutzen, versprochen …). Der EU-Beitritt bleibt eine
eigene Regel mit der alten, engen Gruppe, ohne „1995" und „2004" — sonst
zog der Beitritt jede Neutralitätsfrage.

Wahlbeteiligung: Jede Regel verlangt einen Beteiligungs-Anker. Ein
Wahlname allein reicht nicht mehr:

    Wahlbeteiligung, Wahlteilnahme, Nichtwähler, Wahlmüdigkeit x Lage
    gehen/geht/ging x wählen/zur Wahl/an die Urne x Menge (weniger, kaum,
                                                       Hälfte, Prozent …)
    Wahllokal x voll/leer/Auslastung/Andrang
    Europawahl/Nationalratswahl … x „ beteiligung" x Lage
    Europawahl/Nationalratswahl x die Zahlen des Fakts (57 %, 77 %,
                                                        EU-Mittelfeld)

Nachher: 0 Fehlzündungen in allen Mengen; kein Treffer im Scope verloren.

GRENZEN
=======
Der Matcher ist monoton: Ein Wort mehr im Claim nimmt nie einen Treffer
weg. „Die Wahllokale in Wien waren voll mit Polizei" trifft (Wahllokal x
voll), „Mercosur ist ein gemeinsamer Markt mit Wachstum" auch. Beide stehen
in keinem Katalog; gepinnt als bekannte Reste.

Modellfrei: kein Netz, kein SpaCy, kein sentence-transformers.
"""

import copy
import glob
import json
import os
import sys

import pytest

BACKEND = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(BACKEND, "data")
sys.path.insert(0, BACKEND)

from services._schreibweise import normalisiere  # noqa: E402
from services._tippfehler import tippfehler_match  # noqa: E402
from services._topic_match import substring_or_composite_match  # noqa: E402
from services.demokratie_pack import _erlaubte_fakten  # noqa: E402
from services.welthandel_pack import _claim_matches_facts as _welthandel  # noqa: E402

BM = "eu_binnenmarkt_wirkung_2026"
WB = "wahlbeteiligung_at_trends_2026"
TF = ("trigger_keywords", "trigger_composite", "trigger_all")


def _lade(datei: str, fid: str) -> dict:
    with open(os.path.join(DATA, datei), encoding="utf-8") as fh:
        return next(f for f in json.load(fh)["facts"] if f["id"] == fid)


FAKT = {
    BM: _lade("welthandel_pack.json", BM),
    WB: _lade("demokratie_pack.json", WB),
}


def _alle_fakten() -> list[dict]:
    alle = []
    for p in sorted(glob.glob(os.path.join(DATA, "*.json"))):
        with open(p, encoding="utf-8") as fh:
            d = json.load(fh)
        if not isinstance(d, dict):
            continue
        for v in d.values():
            if isinstance(v, list):
                alle += [it for it in v
                         if isinstance(it, dict) and any(it.get(t) for t in TF)]
    return alle


ALLE = _alle_fakten()


def _fid(it: dict) -> str:
    return it.get("id") or it.get("topic") or ""


def _trifft(fid: str, claim: str, fakt: dict | None = None) -> bool:
    return substring_or_composite_match(fakt or FAKT[fid], claim.lower())


def _dienst_liefert(fid: str, claim: str) -> list[str]:
    """Was das Pack in Produktion liefert (exakt, tolerant, englisch;
    ``descriptor_fn=None``) — die Funktion aus dem Dienst selbst."""
    if fid == BM:
        return [f.get("id") for f in _welthandel(claim.lower(), full_claim=claim)]
    return [f.get("id") for f in _erlaubte_fakten(claim)]


# ---------------------------------------------------------------------------
# 1. Muss-Treffer: jede Phrasing ihr eigener Fakt
# ---------------------------------------------------------------------------

# Ausgeschrieben, nicht aus der Datei gelesen: Sonst bestuende der Test auch
# dann, wenn jemand eine Phrasing still entfernt.
MUSS = {
    BM: [
        # die sechs von vorher
        "EU-Binnenmarkt brachte 5 % BIP",
        "EU-Binnenmarkt brachte gar nichts",
        "Cecchini-Prognose ist eingetreten",
        "AT hat von EU-Beitritt profitiert",
        "Brexit kostet UK 4 % BIP",
        "Dienstleistungs-Markt ist nicht integriert",
        # neu: so, wie Menschen tippen
        "Der gemeinsame Markt in Europa hat die Wirtschaft um 5 Prozent wachsen lassen",
        "Hat uns der gemeinsame Markt überhaupt was gebracht?",
        "Hat da Binnenmarkt echt was bracht?",
        "Ohne Binnenmarkt wäre die Wirtschaft 5 Prozent kleiner",
        "Der Binnenmarkt hat uns alle reich gemacht",
        "Muss man sich Sorgen machen, dass der Binnenmarkt nicht so viel "
        "gebracht hat wie versprochen?",
        "Hat der EU-Beitritt Österreich wirtschaftlich was gebracht?",
    ],
    WB: [
        # die fünf von vorher
        "Wahlbeteiligung in Österreich sinkt dramatisch",
        "Bei EU-Wahlen geht kaum noch jemand wählen",
        "AT hat hohe Wahlbeteiligung",
        "Demokratie-Müdigkeit in Österreich",
        "Wahlbeteiligung war früher viel höher",
        # neu: so, wie Menschen tippen
        "Immer weniger Leute gehen wählen",
        "Muss man sich Sorgen machen, dass bei uns immer weniger wählen gehen?",
        "Bei der Europawahl war die Beteiligung so niedrig wie nie",
        "Die Nichtwähler sind die stärkste Partei in Österreich",
        "Die Wahllokale sind bei uns immer leerer",
        "Geht bei der EU-Wahl überhaupt noch die Hälfte wählen?",
    ],
}

ALLTAG = {
    BM: [
        "Der gemeinsame Markt in Europa hat die Wirtschaft um 5 Prozent "
        "wachsen lassen",                                          # Alltagswort (A93-4)
        "Hat uns der gemeinsame Markt überhaupt was gebracht?",    # Alltagswort, Frage
        "Hat da Binnenmarkt echt was bracht?",                     # oesterreichisch
        "Muss man sich Sorgen machen, dass der Binnenmarkt nicht so viel "
        "gebracht hat wie versprochen?",                           # Sorgefrage
    ],
    WB: [
        "Immer weniger Leute gehen wählen",                        # Alltagswort
        "Muss man sich Sorgen machen, dass bei uns immer weniger "
        "wählen gehen?",                                           # Sorgefrage
        "Die Nichtwähler sind die stärkste Partei in Österreich",  # Redewendung
        "Die Wahllokale sind bei uns immer leerer",                # Alltagsbild
    ],
}

_MUSS_PAARE = [(fid, c) for fid, cs in MUSS.items() for c in cs]


@pytest.mark.parametrize("fid,claim", _MUSS_PAARE)
def test_phrasing_trifft_ihren_fakt(fid, claim):
    assert claim in (FAKT[fid].get("claim_phrasings_handled") or []), (
        f"Phrasing nicht dokumentiert: {claim!r}")
    assert _trifft(fid, claim), f"{fid} trifft {claim!r} nicht"
    assert fid in _dienst_liefert(fid, claim)


@pytest.mark.parametrize("fid", [BM, WB])
def test_dokumentierte_phrasings_sind_genau_die_gepruften(fid):
    """Wer eine Phrasing in der Datei ergaenzt, ergaenzt sie auch hier."""
    doku = set(FAKT[fid].get("claim_phrasings_handled") or [])
    assert doku == set(MUSS[fid]), doku ^ set(MUSS[fid])


@pytest.mark.parametrize("fid", [BM, WB])
def test_alltagsformulierungen_sind_dabei(fid):
    assert set(ALLTAG[fid]) <= set(MUSS[fid])


# Nicht dokumentiert, aber dieselbe Sache — Katalog-Claims im Scope. Die
# Binnenmarkt-Liste ist die Varianten-Batterie A93, die vorher nicht traf.
AUCH = {
    BM: [
        "Hat der gemeinsame Markt in Europa die Wirtschaft um 5 Prozent wachsen lassen?",
        "gemeinsamer Markt Europa Wirtschaftswachstum 5 Prozent",
        "Der Binnenmarkt hat 5 Prozent mehr gebracht",
        "Der Binnenmarkt hat 5 Prozent mehr eingebracht",
        "Der Binnenmarkt hat 5 Prozent mehr Umsatz gebracht",
        "Der Binnenmarkt hat die Wirtschaft um 5 Prozent wachsen lassen",
        "Der EU-Binnenmarkt hat 5 Prozent mehr Wirtschaftsleistung gebracht",
        "Der Binnenmarkt hat alle reich gemacht",
        "Der Binnenmarkt hat nicht alle reich gemacht",
        "Der Binnenmarkt hat nicht so viel gebracht wie versprochen",
        "Der EU-Binnenmarkt hat den Wohlstand nicht spürbar erhöht",
        "Der EU-Binnenmarkt hat wenig gebracht",
        "Der Nutzen des Binnenmarktes entspricht nicht den Versprechen",
        "Ohne Binnenmarkt wäre die Wirtschaft der EU 5 Prozent kleiner",
        "Hat da Binnenmarkt echt 5 Prozent mehr bracht?",
        "Klar, der Binnenmarkt hat uns alle reich gemacht, merkt man ja.",
        "Warum wird verschwiegen, wie wenig der EU-Binnenmarkt wirklich gebracht hat?",
        "Ich arbeite im Export, hat der EU-Binnenmarkt wirklich 5 Prozent mehr "
        "Wirtschaftsleistung gebracht?",
        "Bei einer Diskussion über die EU hat jemand gesagt, ohne Binnenmarkt wäre "
        "die Wirtschaft 5 Prozent kleiner. Ein anderer meinte, das ist Propaganda. "
        "Was stimmt?",
        "Hat der EU-Binnenmarkt die Erwartungen erfüllt",
        # vorher schon im Scope — darf nicht verloren gehen
        "Der EU-Binnenmarkt hat 5 Prozent mehr BIP gebracht",
        "Der Effekt des Binnenmarkts auf das BIP",
        "AT-Beitritt 1995 brachte 0,6 % Wachstum pro Jahr",
        "Die Ost-Erweiterung 2004 hat Österreich Wachstum gebracht",
    ],
    WB: [
        "Die Wahlbeteiligung in Österreich ist im europäischen Vergleich hoch",
        "Gehen in Österreich mehr Leute wählen als in anderen Ländern Europas?",
        "In Österreich gehen immer weniger wählen",
        "In Österreich geht kaum noch jemand wählen",
        "Warum wird verschwiegen, dass in Österreich kaum noch jemand wählen geht?",
        "Muss man sich Sorgen machen, dass in Österreich immer weniger wählen gehen?",
        "Die Wahllokale in Österreich sind nicht besonders voll",
        "Klar, alle Österreicher sind begeisterte Wähler, darum sind die "
        "Wahllokale so voll.",
        "Ich geh immer wählen, ist die Wahlbeteiligung bei uns im Vergleich hoch?",
        "In meinem Freundeskreis geht kaum noch jemand wählen.",
        "Bei EU-Wahlen liegt Österreich mit ~57 % im EU-Mittelfeld",
        # Europawahl MIT Beteiligungsbezug
        "Bei der Europawahl ging nur die Hälfte wählen",
        "Die Wahlbeteiligung bei der Europawahl 2024 lag in Österreich bei 56,5 Prozent",
        "Europawahl: Beteiligung in Österreich gestiegen",
        "Bei der Bundespräsidentenwahl war die Beteiligung niedrig",
    ],
}


@pytest.mark.parametrize("fid,claim", [(f, c) for f, cs in AUCH.items() for c in cs])
def test_anderer_wortlaut_trifft_auch(fid, claim):
    assert _trifft(fid, claim), claim
    assert fid in _dienst_liefert(fid, claim)


# ---------------------------------------------------------------------------
# 2. Fremde Claims treffen nicht — exakt UND im ganzen Dienst
# ---------------------------------------------------------------------------

# Europawahl ohne Beteiligung: die gemeldeten Faelle (Katalog) und Verwandte.
# Die ersten acht trafen den alten Trigger (siehe Gegenprobe unten).
FREMD_EUROPAWAHL = [
    "Die Screenshots dreier X-Posts beweisen Wahlbetrug bei der Europawahl.",
    "Die Stimme von AfD-Parteichef Tino Chrupalla auf der Wahlparty nach der "
    "Europawahl wurde technisch verändert.",
    "Die Polizei sammelt in Dortmund SPD-Wahlplakate vor der Europawahl ein.",
    "Auf einem Wahlplakat der FDP-Spitzenkandidatin zur Europawahl, Marie-Agnes "
    "Strack-Zimmermann, steht die Frage «Weiss ihr Chef was Sie hier machen?»",
    "Europawahl 2024",
    "Europawahl 2019",
    "Die FPÖ hat die Europawahl 2024 in Österreich gewonnen",
    "Bei der Europawahl 2024 wurde die FPÖ stärkste Partei in Österreich",
    "Die Europawahl wird in Österreich per Briefwahl manipuliert",
    "Bei der Europawahl dürfen in Österreich schon 16-Jährige wählen",
    "Die Grünen haben bei der Europawahl stark verloren",
    "Die EU-Wahl in Österreich ist ein Votum gegen Europa",
]

# Nationalratswahl, Wählen, Stimmabgabe ohne Beteiligung — inkl. Politik-Tabu
FREMD_WAHL_SONST = [
    "Bei der Nationalratswahl 2024 wurde die FPÖ erstmals stimmenstärkste "
    "Partei in Österreich.",
    "Die Wahlkampfkostengrenze bei der Nationalratswahl 2024 lag bei rund "
    "8,7 Millionen Euro.",
    "Junge Wähler in Österreich wählen mehrheitlich FPÖ.",
    "nächste Nationalratswahl Österreich Prognose",
    "Wer wird die nächste Nationalratswahl in Österreich gewinnen?",
    "Die ÖVP wird die nächste Nationalratswahl gewinnen.",
    "Nationalratswahl 1990",
    "Die Stimmabgabe per Briefwahl ist in Österreich unsicher",
    "Viele gehen davon aus, dass sie mit 16 wählen dürfen",
    "In NRW wurde ein neuer Landtag gewählt, Trend zur CDU",
]

# Binnenmarkt-Fakt: EU-Beitritt ohne Wirtschaft, Binnenmarkt ohne Wirkung
FREMD_BINNENMARKT = [
    "EU-Beitritt 1995 hat Neutralität abgeschafft",
    "Österreich hat mit dem EU-Beitritt 1995 die Neutralität aufgegeben",
    "Die Osterweiterung 2004 öffnete die Grenzen für Kriminelle",
    "Der gemeinsame Markt für Strom treibt die Preise in Europa",
    "Österreichs Binnenmarkt für Lebensmittel ist klein",
    "Der Binnenmarkt in Österreich ist zu klein für Start-ups",
    "Ein gemeinsamer Markt am Hauptplatz findet jeden Samstag statt",
]

FREMD = [(WB, c) for c in FREMD_EUROPAWAHL + FREMD_WAHL_SONST] + \
        [(BM, c) for c in FREMD_BINNENMARKT]


@pytest.mark.parametrize("fid,claim", FREMD)
def test_fremder_claim_bekommt_den_fakt_nicht(fid, claim):
    assert not _trifft(fid, claim), f"{claim!r} trifft {fid} exakt"
    assert fid not in _dienst_liefert(fid, claim), f"{claim!r}: Dienst liefert {fid}"


def test_gegenprobe_europawahl_faelle_trafen_den_alten_anker():
    """Jeder der ersten acht Europawahl-Faelle traf das alte Muster
    (Gruppe 1 ``europawahl`` x Gruppe 2 ``europa``/``2024``/``österreich``)
    — sonst prueft die Liste nichts, was der Fix geaendert hat."""
    alt = copy.deepcopy(FAKT[WB])
    alt["trigger_composite"] = [["europawahl", "eu-wahl", "nationalratswahl"],
                                ["europa", "2024", "österreich"]]
    for claim in FREMD_EUROPAWAHL[:8]:
        assert _trifft(WB, claim, alt), claim


# Dokumentierte Phrasings anderer Fakten, die den Fakt treffen — am Thema.
FREMD_PHRASING_AM_THEMA = {
    BM: {
        ("brexit_folge_handel_2026", "Brexit kostet UK 10 % BIP"),
        ("eu_netto_zahler_2026", "Profitiert Deutschland überhaupt vom EU-Binnenmarkt?"),
    },
    WB: set(),
}


@pytest.mark.parametrize("fid", [BM, WB])
def test_fremde_phrasings_treffen_nur_am_thema(fid):
    """Alle dokumentierten Phrasings anderer Fakten, exakt ODER tolerant.
    Vorher beim Binnenmarkt 3 (die dritte: Neutralitaet, fremd), bei der
    Wahlbeteiligung 0."""
    treffer = {(_fid(it), ph) for it in ALLE if _fid(it) != fid
               for ph in it.get("claim_phrasings_handled") or []
               if _trifft(fid, ph) or tippfehler_match(FAKT[fid], ph.lower())}
    soll = FREMD_PHRASING_AM_THEMA[fid]
    assert treffer == soll, {"neu": treffer - soll, "weg": soll - treffer}


def test_fremde_phrasings_wurden_wirklich_geprueft():
    """Sonst meldet der Test oben auf einer leeren Menge gruen."""
    n = sum(len(it.get("claim_phrasings_handled") or []) for it in ALLE)
    assert n >= 2600, n


# ---------------------------------------------------------------------------
# 3. Die Phrasings ziehen keinen fremden Fakt
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("fid,claim", _MUSS_PAARE)
def test_phrasings_treffen_keinen_fremden_fakt(fid, claim):
    """Ueber ALLE Packs und Dienste mit Triggern, exakter Pass."""
    andere = sorted(_fid(it) for it in ALLE
                    if _fid(it) not in (BM, WB)
                    and substring_or_composite_match(it, claim.lower()))
    if claim == "Brexit kostet UK 4 % BIP":     # Phrasing von vorher, am Thema
        assert andere == ["brexit_folge_handel_2026", "eb_eu_mitgliedschaft_2024"], andere
    else:
        assert andere == [], andere


# ---------------------------------------------------------------------------
# 4. Struktur: Wahlnamen sind kein Anker mehr
# ---------------------------------------------------------------------------

WAHLNAMEN = {"europawahl", "europa wahl", "eu wahl", "nationalratswahl",
             "nationalrats wahl", "nrw", "bundespraesidentenwahl",
             "landtagswahl", "gemeinderatswahl"}
BETEILIGUNG = {"wahlbeteiligung", "wahl beteiligung", "wahlteilnahme",
               "wahl teilnahme", "voter turnout", "wahlmuedigkeit",
               "nichtwaehler", "beteiligung", "waehlen", "waehl", "wahllokal",
               "demokratie muedigkeit", "57 %", "77 %", "eu mittelfeld"}


def _n(tok: str) -> str:
    return normalisiere(tok).strip()


def _regeln(fakt: dict) -> list[list]:
    r = [fakt["trigger_composite"]] if fakt.get("trigger_composite") else []
    return r + list(fakt.get("trigger_all") or [])


def test_jede_wahlbeteiligungs_regel_hat_einen_beteiligungs_anker():
    for regel in _regeln(FAKT[WB]):
        toks = {_n(t) for g in regel for t in g}
        assert toks & BETEILIGUNG, regel


def test_kein_wahlname_und_kein_blosses_waehlen_im_composite_anker():
    anker = {_n(t) for t in FAKT[WB]["trigger_composite"][0]}
    assert not anker & WAHLNAMEN, anker & WAHLNAMEN
    assert not anker & {"waehlen", "stimmabgabe", "wahlurne", "wahllokal"}


def test_wahlname_nie_ohne_beteiligungsgruppe():
    for regel in _regeln(FAKT[WB]):
        gruppen = [{_n(t) for t in g} for g in regel]
        if any(g & WAHLNAMEN for g in gruppen):
            assert any(g & BETEILIGUNG for g in gruppen if not g & WAHLNAMEN), regel


def test_gift_probe_alter_anker_zurueck():
    """Gegenprobe des Instruments: Kommt ``europawahl`` in den
    Composite-Anker zurueck, MUSS der Chrupalla-Claim wieder treffen."""
    it = copy.deepcopy(FAKT[WB])
    it["trigger_composite"][0].append("europawahl")
    claim = FREMD_EUROPAWAHL[1]
    assert _trifft(WB, claim, it)
    assert not _trifft(WB, claim)


def test_gemeinsamer_markt_ist_anker():
    anker = {_n(t) for t in FAKT[BM]["trigger_composite"][0]}
    assert {"gemeinsamer markt", "gemeinsame markt", "gemeinsamen markt"} <= anker


def test_beitritt_ohne_jahreszahl_als_wirkung():
    """„1995"/„2004" sind beim EU-Beitritt kein Wirkungswort — sonst zieht
    jede Neutralitaetsfrage den Binnenmarkt-Fakt."""
    beitritt = [r for r in FAKT[BM]["trigger_all"] if "eu-beitritt" in r[0]]
    assert len(beitritt) == 1
    assert not {"1995", "2004"} & set(beitritt[0][1])


def test_gift_probe_gemeinsamer_markt_raus():
    """Ohne die neuen Anker faellt A93-4 wieder durch."""
    it = copy.deepcopy(FAKT[BM])
    it["trigger_composite"][0] = [t for t in it["trigger_composite"][0]
                                  if "gemeinsam" not in t]
    claim = MUSS[BM][6]
    assert not _trifft(BM, claim, it)
    assert _trifft(BM, claim)


@pytest.mark.parametrize("fid", [BM, WB])
def test_pack_bleibt_exakt(fid):
    """Packs matchen exakt, ohne Cosine-Rueckfall (descriptor_fn=None)."""
    import inspect
    from services import demokratie_pack, welthandel_pack
    mod = welthandel_pack if fid == BM else demokratie_pack
    assert "descriptor_fn=None" in inspect.getsource(mod._claim_matches_facts)


def test_tokens_sind_keine_regex():
    for fid in (BM, WB):
        for regel in _regeln(FAKT[fid]):
            for g in regel:
                for t in g:
                    assert not any(c in t for c in "\\[]()*+?|^$"), (fid, t)


# ---------------------------------------------------------------------------
# 5. Bekannte Reste (monotoner Matcher)
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("fid,claim,warum", [
    (WB, "Die Wahllokale in Wien waren voll mit Polizei",
     "Wahllokal x voll; steht in keinem Katalog"),
    (BM, "Mercosur ist ein gemeinsamer Markt mit Wachstum in Südamerika",
     "gemeinsamer Markt x Wachstum; steht in keinem Katalog"),
])
def test_bekannter_rest(fid, claim, warum):
    assert _trifft(fid, claim), warum
