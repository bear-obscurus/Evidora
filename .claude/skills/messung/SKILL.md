---
name: messung
description: Eine Evidora-Messung nach dem Standard "erst messen" anlegen, durchführen und auswerten — Ordner, Plan.md mit vorab festgelegten Kriterien, Grundlinie, Gegenbeweis, Ergebnis. Verwenden, wenn der Nutzer "erst messen" sagt, bevor eine Änderung gebaut wird, und für jede Nachmessung nach einem Deploy.
---

# /messung — erst messen, dann bauen

## 1. Ordner und Plan, bevor es Daten gibt

Ordner: `~/Documents/Evidora Dokumente/<thema>_<JJJJ-MM-TT>/`, dazu
`Plan.md` mit:

```markdown
# <Frage in einem Satz> (vorab festgelegt, <Datum>)

**Befund / Anlass:** was bekannt ist und woher (Code gelesen? Log? Nutzer?)
**Material:** was gemessen wird, Stichprobe, Seed, Quelle der Eingaben
**Tokens:** geplante Aufrufe und Tokens, Stand des Monats (Schritt 2)
## Messungen
- M1 …: Definition so genau, dass jemand anderes dieselbe Zahl bekommt
## Entscheidungsregeln (vorab)
- Wenn <Kennzahl> <Schwelle>, dann <Folge>; sonst <Folge>
## Grenzen (vorab benannt)
```

- Kriterien und Schwellen stehen **vor** dem Lauf fest. Eine Schwelle, die
  erst nach den Daten kommt, beweist nichts.
- Bei „erst messen“ endet die Arbeit nach der Messung. Bericht an den
  Nutzer, gebaut wird erst nach seiner Freigabe.

## 2. Verbrauch prüfen, geplante Tokens nennen

Gilt für jeden Lauf mit Modellaufrufen, auch für Prüfungen gegen Prod.
Messläufe und Prod teilen sich einen Mistral-Schlüssel und ein Monatslimit.
Am 26.12.2026 haben Messläufe es erschöpft, und evidora.eu konnte nichts mehr
prüfen.

```bash
python3 website/backend/tools/messung/verbrauch.py --nachrichten nachrichten.json --laeufe 3
```

Ohne `nachrichten.json`: `--aufrufe 878 --je-aufruf 1900` (Analyse rund 1.900
Eingabe-Tokens je Aufruf, Synthese rund 20.000, eine Prüfung gegen Prod rund
21.000).

- Dem Nutzer **vor dem Start** nennen: Verbrauch des Monats (Prod und
  Messläufe getrennt), geplante Aufrufe und Tokens, und was das Werkzeug als
  „ohne Tokenangabe“ oder „kein Log“ meldet. Die Zahlen kommen ins `Plan.md`.
- Tokens sind kein Geld. Wie viel vom Limit übrig ist, zeigt nur das
  Mistral-Konto, und das sieht nur der Nutzer. Ist der Plan im Vergleich zum
  Monat groß, seine Antwort abwarten.
- Kommt ein `MISTRAL_CREDITS_EXHAUSTED`: nichts weiter starten, HTTP-Status
  ansehen (402 = Ausgabenlimit, 429 = Ratenlimit). Bei 402 steht wahrscheinlich
  auch Prod: prüfen und sofort melden. Anheben kann nur der Nutzer.

## 3. Grundlinie

- Vor jeder Änderung den Ist-Zustand mit **demselben** Werkzeug messen, das
  hinterher den neuen Stand misst. Die Rohdaten kommen in den Ordner
  (`vorher.txt`, `*.jsonl`).
- Werkzeuge in `website/backend/tools/messung/`:

  | Werkzeug | wofür |
  |---|---|
  | `prod_pruefen.py` | Prüfungen gegen Prod mit Test-Key: lokal starten, fortsetzbar, schreibt das Zeitfenster mit |
  | `verbrauch.py` | Tokens des Monats aus Prod-Logs und Messordnern, dazu der geplante Lauf (Schritt 2) |
  | `synthese_lauf.sh` | nur die Synthese auf festen Nachrichten, im Wartungs-Container: `synthese_lauf.sh <ordner> [laeufe] [parallel]`. Zeigt vorher den Verbrauch, bricht beim Limit ab, derselbe Aufruf holt Fehlendes nach. Im Hintergrund starten |
  | `analyse_lauf.py` | nur die Analyse-Stufe, im Wartungs-Container mit flock (Aufruf im Kopf der Datei; `synthese_lauf.py` muss mit hinauf). Schreibt Tokens mit und bricht beim Limit ab (Exit 3), holt aber nichts von selbst nach |
  | `latenz_probe.sh` | Latenz von `/api/legal` und `/api/health/full` im Takt, auf dem Server mit `nohup` |
  | `latenz_auswerten.py` | Probe-Log je Zeitfenster: n, OK, Fehlschläge, Median, p95, Maximum, Ausfallfenster |
  | `rekonstruktion.py` | baut aus der Prod-Antwort die Nachricht nach, die das Modell gesehen hat, für Läufe nur mit der Synthese |
  | `../retrieval_census.py` | welche Quelle welchen Claim beantwortet hat |

- Wer nur die Synthese wiederholt, baut die Nachricht mit `rekonstruktion.py`
  aus dem Repo und dem Codestand der Erfassung, nie mit einer Kopie aus einem
  alten Messordner: `raw_sources` ist bereinigt, und die Kopien ließen still
  Kernsätze weg (26.12.2026, sieben Messungen betroffen).
- Zeilen mit `fehler` in `synthese.jsonl` bleiben nach dem Nachholen stehen.
  Die Auswertung nimmt nur Zeilen mit `content`.
- Zuordnung und Trigger misst man lokal und kostenlos, über
  `find_matching_items` und die Schalter in `main.py`. `main.py` selbst wird
  dafür nicht importiert. Vorbild: `Evidora Dokumente/varianten_batterie_2026-11-05/`.

## 4. Gegenbeweis

- Ein Test für die Änderung muss **gegen den alten Code rot** sein, also
  mit `git stash` oder `git show main:<datei>`. Im Bericht steht, wie viele
  rot waren und warum die übrigen grün.
- Rot nur wegen fehlender Funktionen ist ein billiger Gegenbeweis. Die
  Kern-Behauptung wird zusätzlich am alten Code gezeigt, zum Beispiel:
  „Ticks der Event-Loop während des Neuaufbaus: alt 0, neu 46“.

## 5. Auswerten — und die eigene Auswertung prüfen

- Bevor eine Zahl aus einem eigenen Skript im Bericht steht: Ist sie
  plausibel? Ein „0,0“, 100 % oder eine leere Liste ist verdächtig. Am
  11.11. waren genau das drei Skriptfehler.
- Ein Lauf ist eine Beobachtung. Ein Unterschied zählt erst, wenn er sich
  wiederholt (3×-Regel). Urteile schwanken auch bei identischen Belegen.
- Widerlegt die Messung eine eigene frühere Aussage, wird sie ausdrücklich
  zurückgenommen.

## 6. Ergebnis festhalten

Ans `Plan.md` anhängen:

```markdown
# Ergebnis (<Datum>, Prod `<commit>`)
| Kriterium | gemessen | ✅ / ⚠️ / ⏳ |
## Entscheidung nach der Regel
## Grenzen
```

- ⚠️ heißt verfehlt; Ursache und Zahl stehen dabei.
- ⏳ bekommt ein Datum und das Werkzeug, mit dem nachgemessen wird.
- Prüfungen gegen Prod: Das Zeitfenster aus `*.zeitfenster` kommt in die
  Ausschlussliste der Cache- und Schatten-Auswertung
  (`~/.claude/scheduled-tasks/evidora-cache-trefferanteil/SKILL.md`).
- Memory: eine Zeile in `current_status.md`. Was dauerhaft gilt, kommt in
  ein Projekt-Memory oder nach `CLAUDE.md`.
