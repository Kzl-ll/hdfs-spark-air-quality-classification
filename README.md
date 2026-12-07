# Proyek Akhir Big Data - Kelompok 8
Klasifikasi Kategori Kualitas Udara Menggunakan Linear SVC pada Apache Spark dengan Penyimpanan HDFS.
Dataset: UCI Beijing Multi-Site Air Quality (lihat `docs/sumber-data.md`).

Alur: **Sumber Data -> HDFS -> Apache Spark -> Spark MLlib (Linear SVC) -> Evaluasi -> Draf Artikel**

## Struktur repo
```
compose.yml            cluster HDFS + Spark
hadoop.env             konfigurasi HDFS
scripts/               unduh data, upload HDFS, verifikasi, jalankan job Spark
src/                   kode PySpark (config.py dipakai bersama)
docs/sumber-data.md    sumber, lisensi, DOI, sitasi
docs/skema-label.md    ambang batas label dan ringkasan kualitas data (B)
docs/skema-label-aqi.md ambang AQI Tiongkok (HJ 633-2012), data per jam dan per hari (revisi dosen, D)
docs/hasil-evaluasi-model.md metrik per kategori dan confusion matrix Linear SVC, dibuat otomatis (D)
docs/hasil/            hasil analisis, eksperimen skala (C), dan evaluasi model aqi_*, ispu_* (D) dalam CSV
docs/grafik/           grafik hasil analisis untuk artikel (C)
docs/hasil-analisis.md tabel dan grafik analisis, dibuat otomatis (C)
docs/screenshots/      bukti HDFS dan Spark untuk artikel
data/                  dataset lokal (tidak di-commit)
```

## Prasyarat
- Docker Desktop (atau Docker Engine + Compose v2), RAM kosong minimal 4 GB
- Windows: jalankan skrip `.sh` lewat **Git Bash** atau **WSL**
- Skrip download butuh `curl`; ekstraksi otomatis memakai `unzip`, `python`, atau PowerShell, mana yang ada
- Pembuatan grafik (langkah 9) dijalankan di laptop dan butuh `pip install pandas matplotlib`

## Menjalankan (urutan)
```bash
# 1. Nyalakan cluster
docker compose up -d
docker compose ps                       # kel8-namenode, kel8-datanode, kel8-spark-master, kel8-spark-worker harus Up

# 2. Unduh dataset ke data/raw (12 CSV)
bash scripts/01_download_dataset.sh

# 3. Upload ke HDFS
bash scripts/02_upload_to_hdfs.sh

# 4. Bukti data tersimpan 
bash scripts/03_verify_hdfs.sh

# 5. Spark membaca data dari HDFS 
bash scripts/04_run_spark_read.sh

# 6. Pembersihan data dan pelabelan (B)
bash scripts/04_run_spark_read.sh 01_preprocessing_label.py

# 7. Analisis Spark SQL (C), hasil ke /user/kelompok8/airquality/output/analisis
bash scripts/04_run_spark_read.sh 02_analisis_spark_sql.py

# 8. Eksperimen skala data 25%, 50%, 100% dengan 1 dan 2 core (C)
bash scripts/07_eksperimen_skala.sh

# 9. Ambil hasil dari HDFS ke docs/hasil, lalu buat grafik di docs/grafik (C)
bash scripts/05_ambil_hasil_analisis.sh
python scripts/06_grafik_analisis.py

# 10. Linear SVC dengan label ISPU: latih, evaluasi, ambil hasil ke docs/hasil/ispu_*.csv (D)
bash scripts/09_evaluasi_ispu.sh

# 11. Revisi dosen: label AQI Tiongkok per jam dan per hari, latih Linear SVC, bandingkan (D)
#     05_label_aqi.py -> 06_train_aqi_banding.py -> docs/hasil/aqi_*.csv
bash scripts/08_revisi_aqi.sh

# 12. Tabel metrik per kategori dan confusion matrix ke docs/hasil-evaluasi-model.md (D)
python3 scripts/10_tabel_evaluasi.py
```

Langkah 10 dan 11 membutuhkan data bersih dari langkah 6. Seed acak 42 dipakai di semua pelatihan, jadi accuracy sama setiap dijalankan
(waktu latih berbeda). Jalankan satu pekerjaan Spark pada satu waktu: worker hanya punya 2 core, pekerjaan kedua akan menunggu
dan bisa menimpa data yang sedang dibaca pekerjaan pertama.

Beban `latih_linearsvc` pada eksperimen skala membutuhkan `numpy` di container Spark. Jika muncul pesan numpy tidak tersedia:
```bash
docker compose exec -u root spark-master pip install numpy
docker compose exec -u root spark-worker pip install numpy
```

Web UI: HDFS http://localhost:9870 (menu Utilities -> Browse the file system), Spark Master http://localhost:8090.

Semua skrip memakai `docker compose exec <service>`, jadi tetap jalan walau nama container diubah. Jalankan dari folder proyek.

Mematikan cluster:
- `docker compose stop` : berhenti, data HDFS tetap ada
- `docker compose down` : container dihapus, **data HDFS ikut hilang** (ulangi langkah 3, dataset di `data/raw` tetap ada)

## Jalur HDFS (disepakati seluruh anggota)
| Jalur | Isi | Pengisi |
|---|---|---|
| `/user/kelompok8/airquality/raw` | CSV mentah, jangan diubah | A |
| `/user/kelompok8/airquality/clean` | data bersih + label ISPU | B |
| `/user/kelompok8/airquality/clean_aqi_jam` | data per jam + label AQI Tiongkok (revisi dosen) | D |
| `/user/kelompok8/airquality/clean_aqi_hari` | data per hari + label AQI Tiongkok (revisi dosen) | D |
| `/user/kelompok8/airquality/output` | hasil analisis, prediksi, metrik (`evaluasi_model`, `evaluasi_aqi`) | C, D |

## Menulis job Spark baru
Taruh file di `src/`, lalu:
```python
from config import get_spark, read_raw, CLEAN_PATH, OUTPUT_PATH
spark = get_spark("Nama-Job")
df = read_raw(spark)
```
Jalankan: `bash scripts/04_run_spark_read.sh nama_file.py`

Catatan: nama kolom `PM2.5` mengandung titik. Di DataFrame API tulis `` F.col("`PM2.5`") `` (dengan backtick), kalau tidak Spark mengira itu field bersarang.

## Setiap anggota menjalankan cluster sendiri
HDFS ini berjalan di laptop masing-masing. Anggota lain cukup `git pull`, lalu ulangi langkah 1 sampai 3. Hasil kerja dibagikan lewat kode di GitHub, bukan lewat HDFS.

## Bukti untuk artikel (checklist screenshot, simpan di `screenshots/`)
- [ ] `docker compose ps` (4 container kel8-* Up)
- [ ] Output `03_verify_hdfs.sh` (struktur direktori dan ukuran file)
- [ ] HDFS Web UI, halaman Browse the file system pada `/user/kelompok8/airquality/raw`
- [ ] Output `04_run_spark_read.sh` (skema, jumlah baris 420.768, null per kolom)
- [ ] Spark Master UI di localhost:8090 (worker Alive, aplikasi selesai)
- [ ] Output `02_analisis_spark_sql.py` (tabel hasil setiap analisis)
- [ ] Output `07_eksperimen_skala.sh` (tabel waktu proses 1 core dan 2 core)
- [ ] Grafik di `docs/grafik/` (dipakai langsung di artikel)
- [ ] Output `05_label_aqi.py` (distribusi kategori AQI per jam dan per hari, cek silang Spark dan Python) (D)
- [ ] Output `06_train_aqi_banding.py` (tuning, metrik, confusion matrix, tabel perbandingan jam dan hari) (D)
- [ ] Spark Master UI: aplikasi `06-Train-AQI-Banding` selesai (D)

## Troubleshooting
| Gejala | Penyebab / solusi |
|---|---|
| `docker compose up` gagal menarik image | cek koneksi; tag image: `apache/hadoop:3.3.6`, `apache/spark:3.5.8-python3` |
| `Name node is in safe mode` | tunggu 30 sampai 60 detik; skrip 02 sudah menunggu otomatis |
| `File ... could only be written to 0 nodes` | DataNode belum hidup: `docker compose logs datanode` |
| `container name ... is already in use` | nama container bentrok dengan container lama. Proyek ini memakai prefix `kel8-`; hapus sisa container kel8 dengan `docker compose down` |
| `port is already allocated` | container lain memakai port 9870/8090/8081/7077: `docker ps` lalu `docker stop <nama>` |
| Namenode Exited, log `chmod: changing permissions of '/data': Read-only file system` | dataset harus di-mount ke `/dataset`, bukan `/data` (sudah diperbaiki di compose) |
| Spark master Exited, log `UnknownHostException: spark-master` | butuh `SPARK_LOCAL_HOSTNAME` (sudah ada di compose); jalankan `docker compose down` lalu `up -d` |
| Container Exited | `docker compose ps -a`, lalu `docker compose logs --tail=40 <service>` |
| Path `/user/...` berubah jadi `C:/Program Files/Git/...` | gunakan skrip yang disediakan (sudah memakai `MSYS_NO_PATHCONV=1`) |
| Job Spark: `Connection refused ... 8020` | pastikan namenode Up dan URL memakai `hdfs://namenode:8020` |
| Worker tidak muncul di Spark UI | `docker compose logs spark-worker`; pastikan RAM Docker cukup |
| Ekstraksi gagal / tidak ada `curl` | unduh manual dari halaman UCI, taruh 12 CSV di `data/raw/`, lanjut ke langkah 3 |

## Perintah manual dari PowerShell (tanpa Git Bash)
Jalankan dari folder proyek, setelah 12 CSV ada di `data\raw`:
```powershell
docker compose exec -T namenode hdfs dfsadmin -safemode wait
docker compose exec -T namenode hdfs dfs -mkdir -p /user/kelompok8/airquality/raw
docker compose exec -T namenode hdfs dfs -mkdir -p /user/kelompok8/airquality/clean
docker compose exec -T namenode hdfs dfs -mkdir -p /user/kelompok8/airquality/output
docker compose exec -T namenode bash -c "hdfs dfs -put -f /dataset/raw/*.csv /user/kelompok8/airquality/raw/"
docker compose exec -T namenode hdfs dfs -ls -h /user/kelompok8/airquality/raw
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark/jobs/read_from_hdfs.py
```
