# Skema Pelabelan dan Ringkasan Kualitas Data

## 1. Ambang Batas Kategori Kualitas Udara
Penentuan kategori kualitas udara didasarkan pada konsentrasi `PM2.5` (µg/m³) mengacu pada Indeks Standar Pencemar Udara (ISPU) sesuai Permen LHK RI No. 14 Tahun 2020.

| Label Multikelas | Kategori | Rentang PM2.5 (µg/m³) | Label Biner (`label`) |
| :---: | :--- | :---: | :---: |
| 0.0 | Baik | 0 – 15,5 | 0.0 (Baik/Sedang) |
| 1.0 | Sedang | 15,6 – 55,4 | 0.0 (Baik/Sedang) |
| 2.0 | Tidak Sehat | 55,5 – 150,4 | 1.0 (Tidak Sehat ke atas) |
| 3.0 | Sangat Tidak Sehat | 150,5 – 250,4 | 1.0 (Tidak Sehat ke atas) |
| 4.0 | Berbahaya | > 250,4 | 1.0 (Tidak Sehat ke atas) |

Kolom `PM2.5` tidak disertakan sebagai fitur pada tahap pelatihan Linear SVC karena menjadi acuan pembentukan label.

## 2. Ringkasan Pembersihan Data
Hasil pembersihan disimpan di HDFS pada jalur `/user/kelompok8/airquality/clean` dalam format Parquet.

| Tahap Pengolahan | Jumlah Baris | Baris Dihapus | Keterangan |
| :--- | ---: | ---: | :--- |
| Data mentah | 420.768 | 0 | 12 stasiun, 18 kolom |
| Penghapusan duplikat | 420.768 | 0 | Dicek berdasarkan `station`, `year`, `month`, `day`, `hour` |
| Penanganan nilai kosong | 382.168 | 38.600 | Penghapusan baris dengan nilai `NA` |
| Validasi nilai | 382.168 | 0 | 90,83% data tersisa, tidak ada nilai negatif |

## 3. Distribusi Kategori Kualitas Udara
| Kategori | Jumlah | Persentase |
| :--- | ---: | ---: |
| Baik | 74.884 | 19,59% |
| Sedang | 117.868 | 30,84% |
| Tidak Sehat | 131.609 | 34,44% |
| Sangat Tidak Sehat | 40.829 | 10,68% |
| Berbahaya | 16.978 | 4,44% |

Pada kolom label biner (`label`), kelas `0` berjumlah 192.752 baris (50,44%) dan kelas `1` berjumlah 189.416 baris (49,56%).

## 4. Data Hasil Imputasi
Selain hasil penghapusan nilai kosong, tersedia juga data hasil imputasi pada jalur `/user/kelompok8/airquality/clean_imputed` dalam format Parquet. Baris dengan nilai `PM2.5` kosong tetap dihapus, sedangkan nilai kosong pada kolom numerik lainnya diisi dengan median dan kolom `wd` diisi dengan modus (`NE`). Total data yang dihasilkan berjumlah 412.029 baris (97,92% dari data mentah), dengan distribusi label biner kelas `0` sebanyak 207.119 baris (50,27%) dan kelas `1` sebanyak 204.910 baris (49,73%).
