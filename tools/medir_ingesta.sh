#!/bin/bash
# Mide cuánto tarda cada versión en releer N lecturas del tópico ecg_raw desde el inicio.
# Uso: ./tools/medir_ingesta.sh 49000
set -u
N=${1:-49000}; ROOT=$(cd "$(dirname "$0")/.." && pwd); PY=${PYTHON:-python}
ORIG=$(cd "$ROOT" && ./tools/_version_original.sh /tmp/raw_to_datalake_original.py)
bench () {
  SCRIPT=$1; WD=$2; LABEL=$3
  rm -rf "$WD"; mkdir -p "$WD"; cd "$WD"; cp "$ROOT/.env" . 2>/dev/null
  export DATALAKE_PATH=$WD/data/datalake DATALAKE_GROUP_ID=bench-$(date +%s%N) PYTHONUNBUFFERED=1
  START=$(date +%s.%N); $PY "$SCRIPT" > run.log 2>&1 & PID=$!
  while [ "$(cat data/datalake/*/raw_ecg.jsonl 2>/dev/null | wc -l)" -lt "$N" ]; do sleep 0.2; done
  END=$(date +%s.%N); kill -TERM $PID; sleep 2; kill -9 $PID 2>/dev/null
  E=$(echo "$END - $START" | bc); echo "$LABEL: $N lecturas en ${E}s -> $(echo "$N / $E" | bc) lecturas/s"
}
bench "$ORIG" /tmp/bench_orig "ORIGINAL (open/close por mensaje, partición por hora de recepción)"
bench "$ROOT/streaming/raw_to_datalake.py" /tmp/bench_new "MEJORA (micro-lote + fsync + commit manual, partición por evento)"
