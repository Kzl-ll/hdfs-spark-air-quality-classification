#!/usr/bin/env bash
# Latih dan evaluasi Linear SVC pada label ISPU (peran D), lalu ambil hasilnya ke docs/hasil/ispu_*.csv
# Prasyarat: cluster menyala dan data bersih sudah ada di HDFS (langkah 1 sampai 6 di README)
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."

HDFS_OUT=/user/kelompok8/airquality/output/evaluasi_model

# Spark ML butuh numpy di container (hilang setelah "docker compose down")
for svc in spark-master spark-worker; do
  if ! docker compose exec -T "$svc" python3 -c "import numpy" 2>/dev/null; then
    echo ">> Memasang numpy di $svc"
    docker compose exec -T -u root "$svc" pip install -q numpy
  fi
done

echo "=== Latih dan evaluasi Linear SVC (label ISPU) ==="
bash scripts/04_run_spark_read.sh 03_train_linearsvc.py

echo "=== Ambil hasil ke docs/hasil ==="
mkdir -p docs/hasil
ambil() {
  # ambil <folder HDFS> <file lokal>
  if docker compose exec -T namenode hdfs dfs -test -d "$1"; then
    docker compose exec -T namenode bash -c "hdfs dfs -cat $1/part-*.csv" > "$2"
    echo ">> $2"
  else
    echo "!! $1 belum ada, lewati"
  fi
}
ambil "$HDFS_OUT/metrik" docs/hasil/ispu_metrik.csv
ambil "$HDFS_OUT/confusion_biner" docs/hasil/ispu_confusion_biner.csv
ambil "$HDFS_OUT/confusion_multikelas" docs/hasil/ispu_confusion_multikelas.csv
echo ">> Selesai."
