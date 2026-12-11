#!/bin/bash
# Extrae la versión original del ingestor (commit base a2ca335) con grupo y ruta configurables,
# para comparar contra la versión mejorada con los mismos datos.
OUT=${1:-/tmp/raw_to_datalake_original.py}
git show a2ca335:streaming/raw_to_datalake.py \
 | sed "s/group_id='datalake-group'/group_id=os.getenv('DATALAKE_GROUP_ID','datalake-group')/; s#DATALAKE_BASE = 'data/datalake'#DATALAKE_BASE = os.getenv('DATALAKE_PATH','data/datalake')#" > "$OUT"
echo "$OUT"
