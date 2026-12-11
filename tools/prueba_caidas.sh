#!/bin/bash
# Prueba de caídas: 3 kill -9 a mitad de la ingesta y un reinicio final.
# Requiere Kafka activo y el tópico ecg_crash con 30,000 lecturas:
#   docker compose exec kafka kafka-topics --create --topic ecg_crash --bootstrap-server localhost:9092
#   KAFKA_TOPIC_RAW=ecg_crash python tools/reproducir_evento_tardio.py --fecha 2026-12-11 --n 30000 --paciente PACIENTE-CRASH
# Uso: ./tools/prueba_caidas.sh
set -u
ROOT=$(cd "$(dirname "$0")/.." && pwd); PY=${PYTHON:-python}; N=30000
ORIG=$(cd "$ROOT" && ./tools/_version_original.sh /tmp/raw_to_datalake_original.py)
run_case () {
  SCRIPT=$1; WD=$2; GROUP=$3; LABEL=$4
  rm -rf "$WD"; mkdir -p "$WD"; cd "$WD"; cp "$ROOT/.env" . 2>/dev/null
  export DATALAKE_PATH=$WD/data/datalake DATALAKE_GROUP_ID=$GROUP-$(date +%s) KAFKA_TOPIC_RAW=ecg_crash PYTHONUNBUFFERED=1
  echo "== $LABEL"
  for i in 1 2 3; do
    $PY "$SCRIPT" >> run.log 2>&1 & PID=$!
    while [ "$(cat data/datalake/*/raw_ecg.jsonl 2>/dev/null | wc -l)" -lt $((i*7000)) ]; do sleep 0.05; done
    kill -9 $PID; wait $PID 2>/dev/null
    echo "  kill -9 #$i con $(cat data/datalake/*/raw_ecg.jsonl | wc -l) líneas en disco"
  done
  $PY "$SCRIPT" >> run.log 2>&1 & PID=$!; sleep 12; kill -TERM $PID; sleep 3; kill -9 $PID 2>/dev/null
  $PY - "$WD" "$LABEL" "$N" <<'PY'
import json, glob, sys, collections
wd, label, n = sys.argv[1], sys.argv[2], int(sys.argv[3])
files = glob.glob(wd + '/data/datalake/*/raw_ecg.jsonl')
rows = [json.loads(l) for f in files for l in open(f)]
c = collections.Counter(r['timestamp'] for r in rows)
parts = {f.split('/')[-2]: sum(1 for _ in open(f)) for f in files}
print(f"{label}: líneas={len(rows)} únicas={len(c)} perdidas={n-len(c)} duplicadas={len(rows)-len(c)} particiones={dict(sorted(parts.items()))}")
PY
}
run_case "$ORIG" /tmp/crash_orig crash-orig ORIGINAL
run_case "$ROOT/streaming/raw_to_datalake.py" /tmp/crash_new crash-new MEJORA
