# Hasil Evaluasi Model Linear SVC

Dibuat otomatis oleh `scripts/10_tabel_evaluasi.py` dari CSV di `docs/hasil/`.
Seed 42, pembagian 80% latih dan 20% uji. PM2.5 (dan PM10 pada label AQI) tidak dipakai sebagai fitur.
Waktu latih berbeda tiap kali dijalankan, sedangkan accuracy sama (hasil bisa diulang).

## Ringkasan metrik

### Label AQI Tiongkok (HJ 633-2012): per jam dan per hari

| Dataset | Model | Accuracy | F1 berbobot | AUC | regParam | Waktu latih (dtk) | Baris latih | Baris uji |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| jam | biner | 0.8510 | 0.8500 | 0.9237 | 0.001 | 13.8 | 305634 | 76534 |
| jam | multikelas_ovr | 0.4541 | 0.4176 | - | 0.001 | 91.8 | 305634 | 76534 |
| hari | biner | 0.8741 | 0.8736 | 0.9438 | 0.001 | 26.7 | 12829 | 3058 |
| hari | multikelas_ovr | 0.3976 | 0.3472 | - | 0.001 | 167.1 | 12829 | 3058 |

### Label ISPU (PM2.5, Permen LHK No. 14/2020): per jam

| Dataset | Model | Accuracy | F1 berbobot | AUC | regParam | Waktu latih (dtk) | Baris latih | Baris uji |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| jam | biner | 0.9055 | 0.9055 | 0.9687 | 0.001 | 21.6 | 305634 | 76534 |
| jam | multikelas_ovr | 0.5414 | 0.5223 | - | 0.001 | 155.0 | 305634 | 76534 |

## Metrik per kategori dan confusion matrix

### AQI Tiongkok, per jam, biner

Accuracy 0.8510, data uji 76.534 baris.

| Kategori | Precision | Recall | F1-score | Support |
|---|---:|---:|---:|---:|
| 0 (AQI <= 100) | 0.8554 | 0.8984 | 0.8763 | 44992 |
| 1 (AQI > 100) | 0.8438 | 0.7833 | 0.8124 | 31542 |
| Rata-rata tertimbang | 0.8506 | 0.8510 | 0.8500 | 76534 |

Confusion matrix (baris = aktual, kolom = prediksi):

| Aktual \ Prediksi | 0 (AQI <= 100) | 1 (AQI > 100) |
|---|---:|---:|
| 0 (AQI <= 100) | 40420 | 4572 |
| 1 (AQI > 100) | 6835 | 24707 |

### AQI Tiongkok, per jam, 6 kategori

Accuracy 0.4541, data uji 76.534 baris.

| Kategori | Precision | Recall | F1-score | Support |
|---|---:|---:|---:|---:|
| Baik | 0.6382 | 0.9280 | 0.7563 | 22564 |
| Sedang | 0.5418 | 0.2311 | 0.3240 | 22428 |
| Tercemar Ringan | 0.3633 | 0.1766 | 0.2377 | 13120 |
| Tercemar Menengah | 0.1739 | 0.3315 | 0.2281 | 6663 |
| Tercemar Berat | 0.1968 | 0.1390 | 0.1629 | 8131 |
| Tercemar Sangat Berat | 0.3186 | 0.8195 | 0.4588 | 3628 |
| Rata-rata tertimbang | 0.4603 | 0.4541 | 0.4176 | 76534 |

Confusion matrix (baris = aktual, kolom = prediksi):

| Aktual \ Prediksi | Baik | Sedang | Tercemar Ringan | Tercemar Menengah | Tercemar Berat | Tercemar Sangat Berat |
|---|---:|---:|---:|---:|---:|---:|
| Baik | 20939 | 747 | 169 | 439 | 238 | 32 |
| Sedang | 9865 | 5183 | 2100 | 3668 | 1396 | 216 |
| Tercemar Ringan | 1473 | 2459 | 2317 | 4303 | 1739 | 829 |
| Tercemar Menengah | 299 | 749 | 1009 | 2209 | 1101 | 1296 |
| Tercemar Berat | 126 | 400 | 673 | 1816 | 1130 | 3986 |
| Tercemar Sangat Berat | 108 | 29 | 110 | 270 | 138 | 2973 |

### AQI Tiongkok, per hari, biner

Accuracy 0.8741, data uji 3.058 baris.

| Kategori | Precision | Recall | F1-score | Support |
|---|---:|---:|---:|---:|
| 0 (AQI <= 100) | 0.8786 | 0.9106 | 0.8943 | 1789 |
| 1 (AQI > 100) | 0.8671 | 0.8227 | 0.8443 | 1269 |
| Rata-rata tertimbang | 0.8739 | 0.8741 | 0.8736 | 3058 |

Confusion matrix (baris = aktual, kolom = prediksi):

| Aktual \ Prediksi | 0 (AQI <= 100) | 1 (AQI > 100) |
|---|---:|---:|
| 0 (AQI <= 100) | 1629 | 160 |
| 1 (AQI > 100) | 225 | 1044 |

### AQI Tiongkok, per hari, 6 kategori

Accuracy 0.3976, data uji 3.058 baris.

| Kategori | Precision | Recall | F1-score | Support |
|---|---:|---:|---:|---:|
| Baik | 0.5437 | 0.9421 | 0.6895 | 726 |
| Sedang | 0.6014 | 0.1646 | 0.2585 | 1063 |
| Tercemar Ringan | 0.4497 | 0.1149 | 0.1831 | 583 |
| Tercemar Menengah | 0.1696 | 0.4858 | 0.2514 | 282 |
| Tercemar Berat | 0.1865 | 0.1621 | 0.1734 | 290 |
| Tercemar Sangat Berat | 0.3533 | 0.9298 | 0.5121 | 114 |
| Rata-rata tertimbang | 0.4704 | 0.3976 | 0.3472 | 3058 |

Confusion matrix (baris = aktual, kolom = prediksi):

| Aktual \ Prediksi | Baik | Sedang | Tercemar Ringan | Tercemar Menengah | Tercemar Berat | Tercemar Sangat Berat |
|---|---:|---:|---:|---:|---:|---:|
| Baik | 684 | 21 | 2 | 18 | 1 | 0 |
| Sedang | 524 | 175 | 40 | 279 | 41 | 4 |
| Tercemar Ringan | 43 | 83 | 67 | 291 | 90 | 9 |
| Tercemar Menengah | 7 | 9 | 25 | 137 | 69 | 35 |
| Tercemar Berat | 0 | 3 | 15 | 79 | 47 | 146 |
| Tercemar Sangat Berat | 0 | 0 | 0 | 4 | 4 | 106 |

### ISPU, per jam, biner

Accuracy 0.9055, data uji 76.534 baris.

| Kategori | Precision | Recall | F1-score | Support |
|---|---:|---:|---:|---:|
| 0 (Baik/Sedang) | 0.9057 | 0.9076 | 0.9066 | 38698 |
| 1 (Tidak Sehat ke atas) | 0.9053 | 0.9033 | 0.9043 | 37836 |
| Rata-rata tertimbang | 0.9055 | 0.9055 | 0.9055 | 76534 |

Confusion matrix (baris = aktual, kolom = prediksi):

| Aktual \ Prediksi | 0 (Baik/Sedang) | 1 (Tidak Sehat ke atas) |
|---|---:|---:|
| 0 (Baik/Sedang) | 35121 | 3577 |
| 1 (Tidak Sehat ke atas) | 3657 | 34179 |

### ISPU, per jam, 5 kategori

Accuracy 0.5414, data uji 76.534 baris.

| Kategori | Precision | Recall | F1-score | Support |
|---|---:|---:|---:|---:|
| Baik | 0.5787 | 0.9688 | 0.7246 | 14861 |
| Sedang | 0.5173 | 0.4346 | 0.4723 | 23837 |
| Tidak Sehat | 0.6436 | 0.4245 | 0.5116 | 26222 |
| Sangat Tidak Sehat | 0.2848 | 0.2642 | 0.2742 | 8167 |
| Berbahaya | 0.5022 | 0.9840 | 0.6650 | 3447 |
| Rata-rata tertimbang | 0.5470 | 0.5414 | 0.5223 | 76534 |

Confusion matrix (baris = aktual, kolom = prediksi):

| Aktual \ Prediksi | Baik | Sedang | Tidak Sehat | Sangat Tidak Sehat | Berbahaya |
|---|---:|---:|---:|---:|---:|
| Baik | 14398 | 277 | 162 | 19 | 5 |
| Sedang | 10212 | 10359 | 2824 | 354 | 88 |
| Tidak Sehat | 268 | 9152 | 11131 | 5019 | 652 |
| Sangat Tidak Sehat | 3 | 237 | 3152 | 2158 | 2617 |
| Berbahaya | 0 | 2 | 27 | 26 | 3392 |
