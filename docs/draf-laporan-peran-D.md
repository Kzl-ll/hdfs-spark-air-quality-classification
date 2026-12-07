# Draf Laporan: Bagian Peran D (siap ditempel ke Laporan_Artikel_Big_Data_Kelompok_8)

Format mengikuti template laporan: teks Bahasa Indonesia, angka desimal dengan koma, sitasi IEEE bernomor.
Semua angka berasal dari `docs/hasil/*.csv` dan `docs/hasil-evaluasi-model.md` (seed 42, bisa diulang).

Catatan penomoran (perlu disetujui): bagian D membutuhkan tiga tabel (Tabel 8 ringkasan, Tabel 9 per kategori, Tabel 10 confusion matrix).
Di template, "Tabel 10" milik C (eksperimen skala) menjadi **Tabel 11** bila draf ini dipakai.
Tabel 5 (parameter model) dan Gambar 7 (bukti machine learning) tetap bernomor sama.

Yang belum bisa saya isi dan ditandai `[ISI]` atau `[TODO]`: perbandingan dengan penelitian terkait (menunggu Tabel 1 milik C) dan screenshot Gambar 7.

---

## Abstrak (bagian 2 template, penulis utama D)

Pemantauan kualitas udara per jam dari banyak stasiun menghasilkan data besar yang memuat nilai kosong dan perlu diolah secara terdistribusi. Penelitian ini membangun alur big data yang menyimpan dataset Beijing Multi-Site Air Quality (420.768 baris, 12 stasiun) di HDFS, memprosesnya dengan Apache Spark, dan mengklasifikasikan kualitas udara dengan Linear SVC pada Spark MLlib. Label dibuat dari ambang batas AQI standar Tiongkok HJ 633-2012 berdasarkan PM2.5 dan PM10, dengan label ISPU sebagai pembanding awal. PM2.5 dan PM10 tidak dipakai sebagai fitur agar tidak terjadi kebocoran label. Model dilatih dan dibandingkan pada data per jam (382.168 baris) dan data rata-rata harian (15.887 baris), baik secara biner maupun multikelas dengan OneVsRest. Pada klasifikasi biner (AQI di atas 100), data per hari menghasilkan accuracy 87,41% dan F1 berbobot 0,8736, sedikit lebih tinggi daripada data per jam (85,10% dan 0,8500). Pada enam kategori AQI, data per jam lebih baik (accuracy 45,41% dibanding 39,76%), tetapi kedua model lemah pada kategori tengah. Waktu latih pada eksperimen skala berkisar 4,3 sampai 6,3 detik untuk 25% sampai 100% data dengan 1 atau 2 core, sehingga belum tampak kenaikan berarti karena data masih kecil dan seluruh container berjalan pada satu perangkat. Linear SVC cukup andal untuk memisahkan udara tercemar dan tidak, tetapi kurang mampu membedakan kategori yang berdekatan.

Kata kunci: kualitas udara; Linear SVC; Apache Spark; HDFS; big data

---

## 2.5 Algoritma Spark MLlib (penulis utama D)

Algoritma klasifikasi yang dipakai adalah Linear Support Vector Classifier (Linear SVC), yaitu Support Vector Machine dengan fungsi pemisah linear [9]. Untuk dua kelas, algoritma mencari bidang pemisah (hyperplane) w·x + b = 0 yang memisahkan kedua kelas dengan margin terbesar. Kelas sebuah data ditentukan dari tanda skor w·x + b. Pada Spark MLlib, Linear SVC meminimalkan hinge loss dengan regularisasi L2 memakai optimizer OWLQN [3], [10]. Implementasi ini hanya mendukung klasifikasi biner [3]. Oleh karena itu, untuk lebih dari dua kategori dipakai strategi OneVsRest, yaitu melatih satu Linear SVC untuk setiap kategori (kategori tersebut melawan seluruh kategori lain), lalu memilih kategori dengan skor tertinggi [11].

Persiapan fitur dibuat sebagai satu Pipeline Spark MLlib. Arah angin (wd) diubah menjadi angka dengan StringIndexer lalu menjadi vektor one-hot dengan OneHotEncoder. Seluruh fitur digabung menjadi satu vektor dengan VectorAssembler, kemudian diskalakan dengan StandardScaler (simpangan baku satuan, tanpa pemusatan nilai rata-rata). Karena skala sudah diseragamkan pada tahap ini, parameter standardization pada Linear SVC dimatikan.

Fitur yang dipakai pada label AQI adalah SO2, NO2, CO, O3, TEMP, PRES, DEWP, RAIN, WSPM, month, dan wd; data per jam ditambah fitur hour. Kolom PM2.5 dan PM10 tidak dimasukkan sebagai fitur karena keduanya dipakai langsung untuk menghitung AQI, sehingga memasukkannya akan menimbulkan kebocoran label. Program pelatihan menghentikan proses bila salah satu dari kedua kolom itu terdapat dalam daftar fitur. Pada label ISPU yang dipakai sebagai pembanding awal, hanya PM2.5 yang dikeluarkan, sehingga PM10 dan hour masih menjadi fitur.

Distribusi kelas pada label biner cukup seimbang (59,02% dan 40,98% pada AQI per jam; 50,44% dan 49,56% pada ISPU), sehingga model biner dilatih tanpa bobot kelas. Pada model multikelas, kelas yang jarang diberi bobot lebih besar dengan rumus bobot = jumlah baris / (jumlah kelas × jumlah baris kelas tersebut) melalui parameter weightCol. Penyetelan sederhana dilakukan pada parameter regParam dengan TrainValidationSplit (80% data latih dipakai melatih dan 20% divalidasi, metrik F1) pada tiga nilai: 0,001; 0,01; dan 0,1. Nilai 0,001 terpilih pada semua skenario, lalu dipakai juga untuk model multikelas.

Tabel 5. Parameter model

| Parameter | Nilai |
|---|---|
| maxIter | 100 |
| regParam | 0,001 (terbaik dari {0,001; 0,01; 0,1}) |
| standardization | False (skala diseragamkan oleh StandardScaler sebelum model) |
| Strategi multikelas | Label biner; OneVsRest untuk 6 kategori AQI (5 kategori ISPU) |
| Bobot kelas | Tidak dipakai pada model biner; dipakai pada OneVsRest |
| Rasio data latih : data uji | 80 : 20 |
| Random seed | 42 |

## 2.6 Rancangan Eksperimen (penulis utama D)

Data dibagi secara acak menjadi 80% data latih dan 20% data uji dengan seed 42, memakai aturan yang sama pada semua skenario. Eksperimen terdiri atas dua dataset berlabel AQI dan satu pembanding berlabel ISPU. Data per jam adalah 382.168 baris hasil pembersihan (satu baris per stasiun per jam), dengan AQI dihitung dari nilai PM2.5 dan PM10 pada jam tersebut. Data per hari dibuat dari data bersih yang sama dengan merata-ratakan setiap pengukuran per stasiun per hari; AQI dihitung dari rata-rata harian PM2.5 dan PM10, dan hanya hari dengan minimal 18 jam data valid yang dipakai, sehingga tersisa 15.887 dari 16.965 hari. Arah angin pada data per hari diambil dari arah yang paling sering muncul pada hari itu. Pada tiap dataset, dilatih dua model: model biner (AQI di atas 100 atau tidak) dan model enam kategori. Skenario eksperimen dirangkum pada Tabel 8.

Kinerja dinilai pada data uji dengan accuracy, precision, recall, dan F1-score. Nilai per kategori dihitung dari confusion matrix, sedangkan nilai keseluruhan memakai rata-rata tertimbang menurut jumlah data tiap kategori. Pada model biner ditambahkan area di bawah kurva ROC (AUC). Waktu latih dicatat dari proses pelatihan satu model dengan regParam terbaik. Eksperimen skala data pada 25%, 50%, dan 100% data dengan 1 dan 2 core dilakukan terpisah (Bagian 3.4).

Ambang AQI memakai standar HJ 633-2012 [8], yang dirumuskan untuk rata-rata 24 jam. Pada data per jam, nilai per jam dipakai langsung terhadap ambang yang sama sebagai penyederhanaan.

## 3.3 Evaluasi Model (penulis utama D)

Hasil evaluasi pada data uji dirangkum pada Tabel 8. Pada klasifikasi biner, data per hari menghasilkan accuracy 87,41% dan F1 berbobot 0,8736, sedangkan data per jam menghasilkan 85,10% dan 0,8500. Nilai AUC masing-masing 0,9438 dan 0,9237. Selisih accuracy 2,3 poin persentase itu lebih besar daripada galat sampling (nilai z sekitar 3,8), tetapi hanya berasal dari satu kali pembagian data. Pada enam kategori AQI, urutannya terbalik: data per jam mencapai accuracy 45,41% dan F1 berbobot 0,4176, sedangkan data per hari 39,76% dan 0,3472.

Tabel 8. Ringkasan metrik evaluasi pada data uji

| Dataset | Model | Accuracy | Precision | Recall | F1-score | AUC | Waktu latih (s) | Data latih | Data uji |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| AQI per jam | Biner | 0,8510 | 0,8506 | 0,8510 | 0,8500 | 0,9237 | 16,1 | 305.634 | 76.534 |
| AQI per jam | 6 kategori | 0,4541 | 0,4603 | 0,4541 | 0,4176 | - | 157,6 | 305.634 | 76.534 |
| AQI per hari | Biner | 0,8741 | 0,8739 | 0,8741 | 0,8736 | 0,9438 | 46,2 | 12.829 | 3.058 |
| AQI per hari | 6 kategori | 0,3976 | 0,4704 | 0,3976 | 0,3472 | - | 288,5 | 12.829 | 3.058 |
| ISPU per jam (pembanding) | Biner | 0,9055 | 0,9055 | 0,9055 | 0,9055 | 0,9687 | 21,6 | 305.634 | 76.534 |
| ISPU per jam (pembanding) | 5 kategori | 0,5414 | 0,5470 | 0,5414 | 0,5223 | - | 155,0 | 305.634 | 76.534 |

Precision, recall, dan F1 pada Tabel 8 adalah rata-rata tertimbang. Waktu latih berbeda dari satu kali jalan ke jalan berikutnya (misalnya 9,7; 13,8; dan 16,1 detik untuk model biner AQI per jam pada tiga kali jalan), sedangkan accuracy sama persis pada jalan ulang, termasuk setelah seluruh klaster dibangun ulang.

Tabel 9 menunjukkan kinerja per kategori. Pada model biner, recall kelas AQI di atas 100 lebih rendah daripada kelas lainnya (78,33% pada data per jam dan 82,27% pada data per hari). Artinya, model lebih sering melewatkan kondisi tercemar (6.835 dari 31.542 kasus pada data per jam) daripada memberi peringatan palsu (4.572 dari 44.992 kasus). Pada model enam kategori, kategori di ujung skala dikenali dengan baik (recall Baik 92,80% dan Tercemar Sangat Berat 81,95% pada data per jam), sedangkan kategori tengah sulit dikenali (recall Sedang 23,11%, Tercemar Ringan 17,66%, dan Tercemar Berat 13,90%). Confusion matrix pada Tabel 10 memperlihatkan bahwa kesalahan cenderung terjadi pada kategori yang bersebelahan.

Tabel 9. Metrik evaluasi per kategori

| Skenario | Kategori | Precision | Recall | F1-score | Support |
|---|---|---:|---:|---:|---:|
| Biner, per jam | 0 (AQI ≤ 100) | 0,8554 | 0,8984 | 0,8763 | 44.992 |
| | 1 (AQI > 100) | 0,8438 | 0,7833 | 0,8124 | 31.542 |
| | Rata-rata tertimbang | 0,8506 | 0,8510 | 0,8500 | 76.534 |
| Biner, per hari | 0 (AQI ≤ 100) | 0,8786 | 0,9106 | 0,8943 | 1.789 |
| | 1 (AQI > 100) | 0,8671 | 0,8227 | 0,8443 | 1.269 |
| | Rata-rata tertimbang | 0,8739 | 0,8741 | 0,8736 | 3.058 |
| 6 kategori, per jam | Baik | 0,6382 | 0,9280 | 0,7563 | 22.564 |
| | Sedang | 0,5418 | 0,2311 | 0,3240 | 22.428 |
| | Tercemar Ringan | 0,3633 | 0,1766 | 0,2377 | 13.120 |
| | Tercemar Menengah | 0,1739 | 0,3315 | 0,2281 | 6.663 |
| | Tercemar Berat | 0,1968 | 0,1390 | 0,1629 | 8.131 |
| | Tercemar Sangat Berat | 0,3186 | 0,8195 | 0,4588 | 3.628 |
| | Rata-rata tertimbang | 0,4603 | 0,4541 | 0,4176 | 76.534 |
| 6 kategori, per hari | Baik | 0,5437 | 0,9421 | 0,6895 | 726 |
| | Sedang | 0,6014 | 0,1646 | 0,2585 | 1.063 |
| | Tercemar Ringan | 0,4497 | 0,1149 | 0,1831 | 583 |
| | Tercemar Menengah | 0,1696 | 0,4858 | 0,2514 | 282 |
| | Tercemar Berat | 0,1865 | 0,1621 | 0,1734 | 290 |
| | Tercemar Sangat Berat | 0,3533 | 0,9298 | 0,5121 | 114 |
| | Rata-rata tertimbang | 0,4704 | 0,3976 | 0,3472 | 3.058 |

Tabel 10. Confusion matrix pada data uji (baris = aktual, kolom = prediksi)

(a) Biner, per jam

| Aktual \ Prediksi | AQI ≤ 100 | AQI > 100 |
|---|---:|---:|
| AQI ≤ 100 | 40.420 | 4.572 |
| AQI > 100 | 6.835 | 24.707 |

(b) Biner, per hari

| Aktual \ Prediksi | AQI ≤ 100 | AQI > 100 |
|---|---:|---:|
| AQI ≤ 100 | 1.629 | 160 |
| AQI > 100 | 225 | 1.044 |

(c) 6 kategori, per jam

| Aktual \ Prediksi | Baik | Sedang | T. Ringan | T. Menengah | T. Berat | T. Sangat Berat |
|---|---:|---:|---:|---:|---:|---:|
| Baik | 20.939 | 747 | 169 | 439 | 238 | 32 |
| Sedang | 9.865 | 5.183 | 2.100 | 3.668 | 1.396 | 216 |
| Tercemar Ringan | 1.473 | 2.459 | 2.317 | 4.303 | 1.739 | 829 |
| Tercemar Menengah | 299 | 749 | 1.009 | 2.209 | 1.101 | 1.296 |
| Tercemar Berat | 126 | 400 | 673 | 1.816 | 1.130 | 3.986 |
| Tercemar Sangat Berat | 108 | 29 | 110 | 270 | 138 | 2.973 |

(T. = Tercemar. Confusion matrix 6 kategori per hari dan hasil label ISPU tersedia di `docs/hasil-evaluasi-model.md`.)

## 3.5 Interpretasi (penulis utama D)

**Klasifikasi biner layak dipakai, dan data per hari sedikit lebih baik.** Model mencapai accuracy 85% sampai 87% dan AUC di atas 0,92 tanpa memakai PM2.5 dan PM10, sehingga polutan lain (SO2, NO2, CO, O3) dan cuaca cukup informatif untuk memisahkan kondisi tercemar dari yang tidak. Keunggulan data per hari kemungkinan karena rata-rata harian meredam lonjakan sesaat, sehingga hubungan antara fitur dan label lebih bersih, dan karena AQI pada standar memang didefinisikan dari rata-rata 24 jam. Dugaan ini belum diuji secara terpisah. Kelemahan model biner adalah recall kelas tercemar yang lebih rendah daripada kelas aman. Untuk pemantauan kesehatan, kasus tercemar yang terlewat lebih merugikan daripada peringatan palsu, sehingga penyesuaian bobot kelas atau ambang keputusan layak dicoba pada penelitian lanjutan.

**Model enam kategori lemah, tetapi kesalahannya dekat.** Accuracy hanya 45,41% (per jam) dan 39,76% (per hari). Namun 81,4% prediksi pada data per jam dan 81,7% pada data per hari benar atau meleset hanya satu kategori, dan sekitar dua pertiga kesalahan hanya berselisih satu kategori. Model karenanya mengenali tingkat pencemaran secara kasar, tetapi kurang tepat pada batas kategori. Kategori tengah paling sulit dikenali. Dua penyebab yang diduga (belum diuji): pertama, OneVsRest memakai satu garis lurus untuk tiap kategori, dan satu garis lurus tidak mampu memisahkan kategori yang terjepit di antara kategori lain pada skala berurutan; kedua, bobot kelas mendorong prediksi ke kelas yang jarang. Gejala kedua terlihat pada data per jam, ketika 3.986 dari 8.131 data Tercemar Berat diprediksi sebagai Tercemar Sangat Berat. Bila prediksi enam kategori dilipat menjadi biner, accuracy hanya 81,8% (per jam) dan 82,7% (per hari), lebih rendah daripada model biner yang dilatih langsung. Jadi bila tujuannya hanya membedakan tercemar atau tidak, model biner lebih tepat.

**Perbandingan per jam dan per hari bergantung pada tugasnya, dan belum bisa disimpulkan penyebabnya.** Data per hari lebih baik pada klasifikasi biner, sedangkan data per jam lebih baik pada enam kategori (selisih 5,6 poin persentase, nilai z sekitar 6,3). Data per jam memiliki 305.634 baris latih, sedangkan data per hari hanya 12.829 baris dan kategori Tercemar Sangat Berat hanya 528 baris dari seluruh data. Jadi keunggulan data per jam pada enam kategori bisa berasal dari jumlah data, bukan dari satuan waktunya. Kedua faktor itu tercampur dan baru dapat dipisahkan dengan percobaan kontrol yang melatih data per jam dengan jumlah baris yang sama dengan data per hari. Perbandingan waktu latih juga tidak dapat dipakai sebagai bukti, karena data per hari yang jauh lebih kecil justru lebih lama (46,2 detik dibanding 16,1 detik untuk model biner); pada data sekecil itu, biaya persiapan Spark mendominasi.

**Perbandingan dengan label ISPU.** Model dengan label ISPU mencapai accuracy biner 90,55%, lebih tinggi daripada 85,10% pada label AQI per jam. Angka itu tidak dapat dibandingkan langsung karena label dan fiturnya berbeda: pada ISPU hanya PM2.5 yang dikeluarkan sehingga PM10, yang berkorelasi 0,88 dengan PM2.5 pada analisis C, masih menjadi fitur. Dugaan bahwa hilangnya PM10 menurunkan accuracy belum diuji.

[TODO: bandingkan dengan penelitian terkait pada Tabel 1 milik C, mis. "hasil ini [n] lebih rendah/tinggi dibanding ...". Saya tidak mengarang rujukan.]

## 3.6 Bukti Implementasi: bagian machine learning (penulis D)

Gambar 7. Bukti pelatihan dan evaluasi Spark MLlib.

[TODO: screenshot dari terminal Anda. Saran isi: (1) keluaran `bash scripts/04_run_spark_read.sh 06_train_aqi_banding.py` pada bagian tabel "PERBANDINGAN PER JAM VS PER HARI" dan satu confusion matrix; (2) Spark Master UI di http://localhost:8090 yang menunjukkan aplikasi `06-Train-AQI-Banding` berstatus FINISHED. Saya tidak membuat gambar ini karena harus tangkapan layar asli.]

## 4.1 Jawaban terhadap Tujuan (penulis utama D)

Tujuan 1, alur big data: dataset mentah 420.768 baris dari 12 stasiun tersimpan di HDFS dan dibaca Spark melalui alamat hdfs://namenode:8020. Alur lengkap sampai evaluasi model dijalankan dengan Docker dan dapat diulang: accuracy sama persis setelah seluruh klaster dibangun ulang dari nol (Bagian 3.3).

Tujuan 2, kinerja Linear SVC: pada klasifikasi biner (AQI di atas 100), data per hari mencapai accuracy 87,41% (F1 berbobot 0,8736) dan data per jam 85,10% (0,8500). Pada enam kategori AQI, accuracy 45,41% (per jam) dan 39,76% (per hari), sehingga Linear SVC lemah untuk membedakan kategori yang berdekatan.

Tujuan 3, waktu proses dan skala data: waktu latih Linear SVC biner (label ISPU, beban kerja eksperimen skala milik C) berkisar 4,3 sampai 6,3 detik untuk 25% sampai 100% data dengan 1 atau 2 core (pada 100% data: 6,3 detik dengan 1 core dan 5,2 detik dengan 2 core). Waktu tidak naik berarti karena data masih kecil dan seluruh container berjalan pada satu perangkat.

Tujuan 4, perbandingan data per jam dan per hari: data per hari lebih baik untuk klasifikasi biner dan data per jam lebih baik untuk enam kategori. Jumlah data latih kedua dataset berbeda jauh sehingga penyebab perbedaan ini belum dapat dipastikan.

---

# Usulan perubahan pada bagian milik anggota lain (revisi dosen)

Bagian ini bukan tugas D. Saya tuliskan agar laporan konsisten dengan revisi dosen. Silakan setujui atau abaikan.

## 1.4 Tujuan Penelitian (usulan butir tambahan)
4. membandingkan kinerja Linear SVC pada data per jam dan data per hari dengan label AQI standar Tiongkok yang dihitung dari PM2.5 dan PM10.

## 2.4 Pengolahan Data (B): paragraf tambahan setelah Tabel 4
Atas masukan dosen, label utama yang dipakai pada penelitian ini adalah indeks kualitas udara (AQI) standar Tiongkok HJ 633-2012 [8] yang memakai PM2.5 dan PM10 sekaligus, sedangkan label ISPU pada Tabel 4 dipertahankan sebagai pembanding awal. Pada label AQI, PM2.5 dan PM10 sama-sama dikeluarkan dari fitur model karena keduanya membentuk label (Bagian 2.5). Setiap polutan diubah menjadi sub-indeks (IAQI) dengan interpolasi linear di antara ambang pada standar, AQI adalah nilai tertinggi dari kedua sub-indeks yang dibulatkan ke atas, dan kategori ditentukan dari angka AQI: Baik (0 sampai 50), Sedang (51 sampai 100), Tercemar Ringan (101 sampai 150), Tercemar Menengah (151 sampai 200), Tercemar Berat (201 sampai 300), dan Tercemar Sangat Berat (di atas 300). Label biner bernilai 1 bila AQI di atas 100, sesuai definisi polutan yang melebihi standar pada dokumen tersebut. Ambang standar berlaku untuk rata-rata 24 jam, sedangkan data per jam memakai nilai per jam langsung sebagai penyederhanaan. Hasil perhitungan di Spark dicocokkan dengan rumus Python murni pada 3.000 baris per dataset dan tidak ada selisih. Selain data per jam (382.168 baris), dibuat data per hari dengan merata-ratakan pengukuran per stasiun per hari dan hanya memakai hari dengan minimal 18 jam data valid (15.887 baris dari 16.965 hari).

Tabel 4b. Skema pelabelan AQI standar Tiongkok (rata-rata 24 jam, µg/m³)

| IAQI | PM2.5 | PM10 | | AQI | Kategori | Label biner |
|---:|---:|---:|---|---|---|:---:|
| 50 | 35 | 50 | | 0 – 50 | Baik | 0 |
| 100 | 75 | 150 | | 51 – 100 | Sedang | 0 |
| 150 | 115 | 250 | | 101 – 150 | Tercemar Ringan | 1 |
| 200 | 150 | 350 | | 151 – 200 | Tercemar Menengah | 1 |
| 300 | 250 | 420 | | 201 – 300 | Tercemar Berat | 1 |
| 400 | 350 | 500 | | di atas 300 | Tercemar Sangat Berat | 1 |
| 500 | 500 | 600 | | | | |

## 3.1 Karakteristik Dataset (B): distribusi AQI (usulan Tabel 7b)

| Kategori AQI | Per jam | % | Per hari | % |
|---|---:|---:|---:|---:|
| Baik | 113.500 | 29,70 | 3.625 | 22,82 |
| Sedang | 112.072 | 29,33 | 5.669 | 35,68 |
| Tercemar Ringan | 64.313 | 16,83 | 3.030 | 19,07 |
| Tercemar Menengah | 33.248 | 8,70 | 1.536 | 9,67 |
| Tercemar Berat | 41.202 | 10,78 | 1.499 | 9,44 |
| Tercemar Sangat Berat | 17.833 | 4,67 | 528 | 3,32 |
| Total | 382.168 | 100,00 | 15.887 | 100,00 |

Label biner: 59,02% kelas 0 dan 40,98% kelas 1 (per jam); 58,50% dan 41,50% (per hari).

## Tabel 3 Lingkungan Eksperimen: isian yang kosong
- Versi Python di container Spark: 3.10.12. Spark 3.5.8 memakai Scala 2.12.18 dan Java 11.0.29.
- Perangkat tempat hasil D dijalankan: Intel Core i5-1035G7 (8 CPU logis), RAM 15 GiB, Arch Linux (kernel 7.2.11), Docker 29.1.3, Docker Compose v5.6.1.
- **Tidak cocok dengan isian yang sudah ada** ("Docker 29.7.2, Compose v5.5.1, WSL 2"), yang tampaknya dari perangkat anggota lain. Tentukan perangkat mana yang ditulis, atau tulis keduanya.

## 4.3 Keterbatasan (C): butir yang bisa ditambahkan
- Label berasal dari ambang batas, bukan penilaian manusia, sehingga model mempelajari hubungan polutan lain dengan aturan ambang, bukan kondisi kesehatan sebenarnya.
- Ambang AQI berlaku untuk rata-rata 24 jam, sedangkan data per jam dibandingkan langsung dengan ambang yang sama. Versi standar terbaru (HJ 633-2026, berlaku sejak 1 Maret 2026) menyesuaikan ambang PM10 dan PM2.5 dan tidak dipakai di sini.
- Hasil berasal dari satu kali pembagian data (seed 42) dan satu kota; data harian berurutan dapat berada di data latih dan data uji sekaligus.
- Jumlah data per jam dan per hari berbeda jauh, sehingga perbandingan keduanya tercampur dengan pengaruh jumlah data latih.
- Waktu latih diukur pada satu perangkat dan bervariasi antarjalan, sehingga tidak mewakili klaster terdistribusi.
- Linear SVC hanya membentuk batas linear dan kurang cocok untuk kategori yang berurutan di tengah skala.

## Daftar Pustaka: entri tambahan (periksa sebelum dikumpulkan)
[8]   Ministry of Environmental Protection of the People's Republic of China, "Technical Regulation on Ambient Air Quality Index (on trial), HJ 633-2012," Beijing, China, 2012.
[9]   C. Cortes and V. Vapnik, "Support-vector networks," Machine Learning, vol. 20, no. 3, pp. 273–297, 1995, doi: 10.1007/BF00994018.
[10]  X. Meng et al., "MLlib: Machine learning in Apache Spark," Journal of Machine Learning Research, vol. 17, no. 34, pp. 1–7, 2016.
[11]  R. Rifkin and A. Klautau, "In defense of one-vs-all classification," Journal of Machine Learning Research, vol. 5, pp. 101–141, 2004.

Catatan: [8] sebaiknya ditulis dengan tautan sumber resmi (mee.gov.cn) dan tanggal akses. [9] sampai [11] saya tulis dari ingatan sendiri dan belum dicocokkan ke sumbernya di sesi ini. Cek volume, halaman, dan DOI sebelum dikumpulkan.
