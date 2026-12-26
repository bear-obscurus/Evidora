#!/bin/bash
# Synthese-Messung: laedt nachrichten.json hoch, laesst synthese_lauf.py im
# Einmal-Container wartung laufen und holt synthese.jsonl zurueck.
#
#   export EVIDORA_SSH=<user>@<host>                    # siehe CLAUDE.local.md
#   tools/messung/synthese_lauf.sh <messordner> [laeufe=1] [parallel=2]
#
# <messordner> enthaelt nachrichten.json (gebaut mit rekonstruktion.py). Laeuft
# lokal auf dem Mac. Dauert laenger als zwei Minuten: im Hintergrund starten.
#
# - Vor dem Start rechnet verbrauch.py den Monat und den Plan zusammen
#   (Ausgabe auch in verbrauch_vorher.txt). Sind die Prod-Logs nicht lesbar,
#   startet nichts.
# - Beim ersten MISTRAL_CREDITS_EXHAUSTED startet kein Aufruf mehr (Exit 3).
#   Prod nutzt denselben Schluessel und steht dann wahrscheinlich auch.
# - Der gleiche Aufruf noch einmal holt nach, was fehlt: Das vorhandene
#   synthese.jsonl geht mit hinauf und wird nie durch ein kuerzeres ersetzt.
# - Laesst sich das Ergebnis nicht holen, bleibt der Serverordner stehen und wird
#   genannt. Er gehoert uid 1000, das ist auch der Nutzer im Container.
#
# ZEITLIMIT (Sekunden, Standard 2400) beendet den Lauf IM Container, auch wenn
# die ssh-Verbindung vorher abreisst. Unter 2700 bleiben: So lange warten die
# Cron-Auftraege auf die Sperre (run_evidora_tool.sh), danach schlagen sie Alarm.
# Exit: 0 alles da, 2 nicht gestartet, 3 Limit, 4 Luecken, 5 Ergebnis nicht geholt,
# 75 Wartungs-Sperre belegt, 124 Zeitlimit.
set -u

HIER="$(cd "$(dirname "$0")" && pwd)"
ORDNER="${1:?Aufruf: synthese_lauf.sh <messordner> [laeufe] [parallel]}"
LAEUFE="${2:-1}"
PARALLEL="${3:-2}"
ZEITLIMIT="${ZEITLIMIT:-2400}"
S="${EVIDORA_SSH:?EVIDORA_SSH setzen, siehe CLAUDE.local.md}"

for zahl in "$LAEUFE" "$PARALLEL" "$ZEITLIMIT"; do
  case "$zahl" in ''|0|*[!0-9]*) echo "Keine positive ganze Zahl: '$zahl'" >&2; exit 2;; esac
done
cd "$ORDNER" || exit 2
[ -s nachrichten.json ] || { echo "nachrichten.json fehlt in $ORDNER" >&2; exit 2; }

python3 "$HIER/verbrauch.py" --ssh "$S" --nachrichten nachrichten.json --laeufe "$LAEUFE" | tee verbrauch_vorher.txt
[ "${PIPESTATUS[0]}" = 0 ] || { echo "Verbrauch nicht vollstaendig bekannt, kein Start." >&2; exit 2; }

FERN="$(ssh "$S" 'mktemp -d /tmp/synthese.XXXXXXXX')"
case "$FERN" in /tmp/synthese.????????) ;; *) echo "Kein Serverordner angelegt." >&2; exit 2;; esac
dateien=(nachrichten.json "$HIER/synthese_lauf.py")
vorher=0
if [ -e synthese.jsonl ]; then dateien+=(synthese.jsonl); vorher=$(wc -l < synthese.jsonl); fi
if ! scp -q "${dateien[@]}" "$S:$FERN/"; then
  echo "Hochladen gescheitert." >&2; ssh "$S" "rm -r $FERN"; exit 2
fi

echo "$(date -u +'%F %T') Start" | tee -a synthese.zeitfenster
ssh "$S" "cd /opt/Evidora/website && flock -w 600 -E 75 /home/burrito/evidora-logs/.wartung.lock \
docker compose --profile wartung run --rm -T -v $FERN:$FERN wartung \
timeout $ZEITLIMIT python3 $FERN/synthese_lauf.py $FERN --laeufe $LAEUFE --parallel $PARALLEL" > synthese.log 2>&1
rc=$?
echo "$(date -u +'%F %T') Ende" | tee -a synthese.zeitfenster
grep -v Container synthese.log | tail -5

if [ "$rc" = 255 ]; then
  echo "ssh abgerissen. Der Container kann weiterlaufen (hoechstens $ZEITLIMIT s) und Tokens verbrauchen." \
       "Erst pruefen (docker ps), dann holen: scp $S:$FERN/synthese.jsonl ." >&2
  exit 5
fi
if ssh "$S" "test ! -e $FERN/synthese.jsonl"; then
  echo "Der Lauf hat nichts geschrieben." >&2; ssh "$S" "rm -r $FERN"
elif scp -q "$S:$FERN/synthese.jsonl" synthese.jsonl.neu && [ "$(wc -l < synthese.jsonl.neu)" -ge "$vorher" ]; then
  mv synthese.jsonl.neu synthese.jsonl; ssh "$S" "rm -r $FERN"
else
  echo "Ergebnis nicht geholt. Es liegt noch auf dem Server in $FERN" >&2; exit 5
fi

ssh "$S" "docker inspect -f 'Backend: {{.State.Health.Status}}, Neustarts {{.RestartCount}}' evidora-backend-1"
case "$rc" in
  0) ;;
  3) echo "HTTP 402 = Ausgabenlimit: Prod steht mit. Prod pruefen und melden, anheben kann nur der Nutzer." \
          "HTTP 429 = Ratenlimit: spaeter und mit weniger parallel. Danach holt derselbe Aufruf den Rest.";;
  75) echo "Die Wartungs-Sperre war 10 Minuten belegt, nichts gelaufen.";;
  *) echo "Unvollstaendig (Exit $rc). Derselbe Aufruf holt nach, was fehlt.";;
esac
exit "$rc"
