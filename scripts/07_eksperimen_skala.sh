#!/usr/bin/env bash
# Menjalankan eksperimen skala data dengan 1 core lalu 2 core executor
# Pemakaian: scripts/07_eksperimen_skala.sh [jumlah_ulangan]   (default 3)
# Worker di compose memiliki 2 core (SPARK_WORKER_CORES), jadi skenario maksimal 2 core.
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."

ULANGAN="${1:-3}"
for CORE in 1 2; do
  echo
  echo "################ Skenario $CORE core ################"
  docker compose exec -T spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --total-executor-cores "$CORE" \
    --executor-cores "$CORE" \
    /opt/spark/jobs/04_eksperimen_skala.py "$ULANGAN"
done

echo
echo ">> Ambil hasil ke lokal: bash scripts/05_ambil_hasil_analisis.sh"
