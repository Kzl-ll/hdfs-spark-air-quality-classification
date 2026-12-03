#!/usr/bin/env bash
# Mengambil hasil analisis dan eksperimen skala (CSV) dari HDFS ke docs/hasil/
# Jalankan setelah 02_analisis_spark_sql.py dan/atau 07_eksperimen_skala.sh
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."

HDFS_OUT=/user/kelompok8/airquality/output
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

echo "=== Hasil analisis Spark SQL ==="
for nama in 1_pm25_per_stasiun 2a_tren_bulanan 2b_pola_per_jam 3_kategori_per_musim 4_korelasi_fitur; do
  ambil "$HDFS_OUT/analisis/$nama" "docs/hasil/analisis_$nama.csv"
done

echo "=== Hasil eksperimen skala ==="
for core in 1 2; do
  ambil "$HDFS_OUT/eksperimen_skala/core_$core" "docs/hasil/eksperimen_skala_core_$core.csv"
done

echo ">> Buat grafik: python scripts/06_grafik_analisis.py"
