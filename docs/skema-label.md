# Skema Pelabelan & Ringkasan Kualitas Data (Peran B)

## 1. Standar Ambang Batas Label
Pelabelan kategori kualitas udara berbasis konsentrasi `PM2.5` (µg/m³) mengacu pada **Indeks Standar Pencemar Udara (ISPU)** berdasarkan Peraturan Menteri Lingkungan Hidup dan Kehutanan (Permen LHK) RI No. 14 Tahun 2020:

| Label Multikelas | Kategori | Rentang PM2.5 (µg/m³) | Label Biner (`label`) |
| :---: | :--- | :---: | :---: |
| 0.0 | Baik | 0 – 15,5 | 0.0 (Baik/Sedang) |
| 1.0 | Sedang | 15,6 – 55,4 | 0.0 (Baik/Sedang) |
| 2.0 | Tidak Sehat | 55,5 – 150,4 | 1.0 (Tidak Sehat ke atas) |
| 3.0 | Sangat Tidak Sehat | 150,5 – 250,4 | 1.0 (Tidak Sehat ke atas) |
| 4.0 | Berbahaya | > 250,4 | 1.0 (Tidak Sehat ke atas) |

**Catatan Pencegahan Data Leakage:** Kolom `PM2.5` tidak digunakan sebagai fitur latih pada tahap pemodelan Linear SVC karena menjadi dasar pembentukan kolom target (`kategori`, `label_multikelas`, `label`).

## 2. Ringkasan Kualitas Data (Versi Utama: DropNA)
Output tersimpan di HDFS: `/user/kelompok8/airquality/clean` (format Parquet).

| Tahap Pengolahan | Jumlah Baris | Baris Dihapus | Keterangan |
| :--- | ---: | ---: | :--- |
| Data mentah | 420.768 | 0 | 12 stasiun, 18 kolom |
| Setelah penghapusan duplikat | 420.768 | 0 | Dicek berdasarkan `station, year, month, day, hour` |
| Setelah penanganan data kosong | 382.168 | 38.600 | Penghapusan baris dengan nilai `NA` |
| Data akhir (nilai valid) | 382.168 | 0 | 90,83% data tersisa; tidak ditemukan nilai negatif |

## 3. Distribusi Kategori Kualitas Udara (Versi Utama: 382.168 Baris)
| Kategori | Jumlah | Persentase |
| :--- | ---: | ---: |
| Baik | 74.884 | 19,59% |
| Sedang | 117.868 | 30,84% |
| Tidak Sehat | 131.609 | 34,44% |
| Sangat Tidak Sehat | 40.829 | 10,68% |
| Berbahaya | 16.978 | 4,44% |

Distribusi label biner: Kelas `0` (Baik/Sedang) = **192.752 (50,44%)**, Kelas `1` (Tidak Sehat ke atas) = **189.416 (49,56%)**.

## 4. Versi Alternatif (Imputasi Median & Modus)
Output tersimpan di HDFS: `/user/kelompok8/airquality/clean_imputed` (format Parquet). Baris dengan `PM2.5` kosong dihapus (agar label tetap autentik), kolom numerik lain diimputasi dengan median, dan `wd` diimputasi dengan modus (`NE`). Total data bersih: **412.029 baris (97,92% dari data mentah)** dengan distribusi biner `0` = 207.119 (50,27%) dan `1` = 204.910 (49,73%).
