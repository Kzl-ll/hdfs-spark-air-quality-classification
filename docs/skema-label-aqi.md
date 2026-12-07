# Skema Pelabelan AQI Tiongkok (Revisi Dosen)

Revisi dosen: label tidak hanya dari PM2.5, tetapi dihitung dari PM2.5 dan PM10 memakai rumus indeks kualitas udara (AQI),
lalu dibandingkan pada data per jam dan data per hari. Label ISPU peran B (`skema-label.md`) tidak diubah dan tetap tersedia
di `/user/kelompok8/airquality/clean`. Label AQI disimpan terpisah.

## 1. Sumber standar
HJ 633-2012, *Technical Regulation on Ambient Air Quality Index (on trial)* (环境空气质量指数 AQI 技术规定, 试行),
Kementerian Lingkungan Hidup Tiongkok, terbit 2012-02-29, berlaku 2016-01-01 (data penelitian: 2013 sampai 2017).
Ambang diambil dari Tabel 1 dan Tabel 2 dokumen resmi, dan sama pada dua salinan resmi yang diperiksa:
- https://www.mee.gov.cn/ywgz/fgbz/bz/bzwb/jcffbz/201203/W020250407406362045613.pdf
- https://sthjj.gz.gov.cn/gzepb/dqhjzlbz/201203/69cce8c57fc147e28528d903a3a345f9/files/42519c3e23804227b85cacc50c307204.pdf

Standar ini digantikan HJ 633-2026 (berlaku 2026-03-01) dengan ambang PM10 dan PM2.5 yang disesuaikan
(https://www.mee.gov.cn/ywgz/fgbz/bz/bzwb/jcffbz/202602/t20260225_1144441.shtml). Angka versi 2026 tidak dipakai di sini.

## 2. Ambang (rata-rata 24 jam, µg/m³)
| IAQI | PM2.5 | PM10 |
|---:|---:|---:|
| 0 | 0 | 0 |
| 50 | 35 | 50 |
| 100 | 75 | 150 |
| 150 | 115 | 250 |
| 200 | 150 | 350 |
| 300 | 250 | 420 |
| 400 | 350 | 500 |
| 500 | 500 | 600 |

## 3. Rumus
1. `IAQI = (IAQI_atas - IAQI_bawah) / (BP_atas - BP_bawah) * (C - BP_bawah) + IAQI_bawah`, dihitung untuk PM2.5 dan PM10.
2. `AQI = max(IAQI_PM2.5, IAQI_PM10)`, dibulatkan ke atas menjadi bilangan bulat.
3. Konsentrasi di atas titik terakhir tabel memakai IAQI 500 (kategori tidak berubah). Ini keputusan tim, bukan aturan dokumen.

Contoh: PM2.5 = 100 dan PM10 = 120 memberi IAQI 132 dan 85, sehingga AQI = 132 (Tercemar Ringan).

## 4. Kategori dan label
| AQI | Kategori | Nama di standar | Label 6 kelas | Label biner |
|---|---|---|:---:|:---:|
| 0 – 50 | Baik | 优 | 0 | 0 |
| 51 – 100 | Sedang | 良 | 1 | 0 |
| 101 – 150 | Tercemar Ringan | 轻度污染 | 2 | 1 |
| 151 – 200 | Tercemar Menengah | 中度污染 | 3 | 1 |
| 201 – 300 | Tercemar Berat | 重度污染 | 4 | 1 |
| di atas 300 | Tercemar Sangat Berat | 严重污染 | 5 | 1 |

Label biner 1 berarti AQI di atas 100. Standar menyebut polutan dengan IAQI di atas 100 sebagai "melebihi standar".

## 5. Dua dataset
Keduanya dibuat oleh `src/05_label_aqi.py` dari data bersih (`/clean`, 382.168 baris, nilai kosong dihapus).

| | Per jam | Per hari |
|---|---|---|
| Jalur HDFS | `/user/kelompok8/airquality/clean_aqi_jam` | `/user/kelompok8/airquality/clean_aqi_hari` |
| Satuan baris | satu stasiun, satu jam | satu stasiun, satu hari |
| Nilai untuk AQI | nilai per jam langsung | rata-rata harian PM2.5 dan PM10 |
| Jumlah baris | 382.168 | 15.887 |
| Fitur numerik | SO2, NO2, CO, O3, TEMP, PRES, DEWP, RAIN, WSPM, month, hour | sama, tanpa hour (rata-rata harian) |
| Arah angin (wd) | nilai jam itu | arah yang paling sering muncul pada hari itu |

Data per hari: dari 16.965 hari (stasiun x tanggal), hanya hari dengan minimal 18 jam data valid yang dipakai (15.887 hari).

Distribusi kategori:

| Kategori | Per jam | % | Per hari | % |
|---|---:|---:|---:|---:|
| Baik | 113.500 | 29,70 | 3.625 | 22,82 |
| Sedang | 112.072 | 29,33 | 5.669 | 35,68 |
| Tercemar Ringan | 64.313 | 16,83 | 3.030 | 19,07 |
| Tercemar Menengah | 33.248 | 8,70 | 1.536 | 9,67 |
| Tercemar Berat | 41.202 | 10,78 | 1.499 | 9,44 |
| Tercemar Sangat Berat | 17.833 | 4,67 | 528 | 3,32 |
| Label biner 0 / 1 | 59,02% / 40,98% | | 58,50% / 41,50% | |

## 6. Fitur model dan kebocoran label
PM2.5 dan PM10 menentukan label, jadi keduanya **tidak dipakai sebagai fitur** (`src/06_train_aqi_banding.py` menghentikan program bila keduanya ada di daftar fitur).

## 7. Penyederhanaan dan keterbatasan
- Ambang tabel berlaku untuk rata-rata 24 jam. Pada data per jam, nilai per jam dipakai langsung terhadap ambang yang sama.
- Hasil label Spark dicocokkan dengan rumus Python murni pada 3.000 baris per dataset: tidak ada selisih (`src/05_label_aqi.py`).
- Ambang berada di satu tempat (`src/aqi_cn.py`), sehingga standar lain dapat dipakai dengan mengganti tabel itu.
