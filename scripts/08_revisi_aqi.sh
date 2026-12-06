#!/usr/bin/env bash
# Revisi dosen: label AQI Tiongkok (per jam dan per hari), latih Linear SVC, bandingkan hasilnya
# Urutan: 05_label_aqi.py -> 06_train_aqi_banding.py -> ambil hasil ke docs/hasil/aqi_*.csv
# Prasyarat: cluster menyala dan data bersih sudah ada di HDFS (langkah 1 sampai 6 di README)
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."

HDFS_OUT=/user/kelompok8/airquality/output/evaluasi_aqi

# Spark ML butuh numpy di container (hilang setelah "docker compose down")
for svc in spark-master spark-worker; do
  if ! docker compose exec -T "$svc" python3 -c "import numpy" 2>/dev/null; then
    echo ">> Memasang numpy di $svc"
    docker compose exec -T -u root "$svc" pip install -q numpy
  fi
done

echo "=== 1. Label AQI per jam dan per hari ==="
bash scripts/04_run_spark_read.sh 05_label_aqi.py

echo "=== 2. Latih dan evaluasi Linear SVC (per jam dan per hari) ==="
bash scripts/04_run_spark_read.sh 06_train_aqi_banding.py

echo "=== 3. Ambil hasil ke docs/hasil ==="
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
ambil "$HDFS_OUT/metrik" docs/hasil/aqi_metrik.csv
for ds in jam hari; do
  for model in biner multikelas; do
    ambil "$HDFS_OUT/confusion_${ds}_${model}" "docs/hasil/aqi_confusion_${ds}_${model}.csv"
  done
done
echo ">> Selesai."
