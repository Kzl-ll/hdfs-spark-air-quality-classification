"""Membuat docs/hasil-evaluasi-model.md dari CSV hasil model (peran D).

Membaca docs/hasil/aqi_*.csv (08_revisi_aqi.sh) dan docs/hasil/ispu_*.csv (09_evaluasi_ispu.sh),
lalu menghitung precision, recall, F1, dan support tiap kategori dari confusion matrix.
Hanya memakai pustaka standar Python. Jalankan dari folder proyek:  python3 scripts/10_tabel_evaluasi.py
"""
import csv
import os

HASIL = "docs/hasil"
KELAS_ISPU = ["Baik", "Sedang", "Tidak Sehat", "Sangat Tidak Sehat", "Berbahaya"]
KELAS_AQI = ["Baik", "Sedang", "Tercemar Ringan", "Tercemar Menengah", "Tercemar Berat", "Tercemar Sangat Berat"]
BINER_ISPU = ["0 (Baik/Sedang)", "1 (Tidak Sehat ke atas)"]
BINER_AQI = ["0 (AQI <= 100)", "1 (AQI > 100)"]

# (judul, file confusion matrix, nama kelas)
SKENARIO = [
    ("AQI Tiongkok, per jam, biner", "aqi_confusion_jam_biner.csv", BINER_AQI),
    ("AQI Tiongkok, per jam, 6 kategori", "aqi_confusion_jam_multikelas.csv", KELAS_AQI),
    ("AQI Tiongkok, per hari, biner", "aqi_confusion_hari_biner.csv", BINER_AQI),
    ("AQI Tiongkok, per hari, 6 kategori", "aqi_confusion_hari_multikelas.csv", KELAS_AQI),
    ("ISPU, per jam, biner", "ispu_confusion_biner.csv", BINER_ISPU),
    ("ISPU, per jam, 5 kategori", "ispu_confusion_multikelas.csv", KELAS_ISPU),
]


def baca_matriks(path, n):
    """Matriks n x n (baris = kelas sebenarnya, kolom = prediksi). Kolom yang tidak pernah diprediksi diisi 0."""
    m = [[0] * n for _ in range(n)]
    with open(path, newline="") as f:
        baris = list(csv.reader(f))
    kolom = [int(float(x)) for x in baris[0][1:]]
    for r in baris[1:]:
        for j, v in zip(kolom, r[1:]):
            m[int(float(r[0]))][j] = int(v)
    return m


def per_kelas(m):
    n = len(m)
    hasil = []
    for i in range(n):
        tp = m[i][i]
        support = sum(m[i])
        diprediksi = sum(m[k][i] for k in range(n))
        p = tp / diprediksi if diprediksi else 0.0
        r = tp / support if support else 0.0
        f = 2 * p * r / (p + r) if p + r else 0.0
        hasil.append((p, r, f, support))
    return hasil


def tabel_md(judul, m, nama):
    n, total = len(m), sum(map(sum, m))
    pk = per_kelas(m)
    acc = sum(m[i][i] for i in range(n)) / total
    bobot = [pk[i][3] / total for i in range(n)]
    rata = [sum(pk[i][j] * bobot[i] for i in range(n)) for j in range(3)]
    out = [f"### {judul}", "", f"Accuracy {acc:.4f}, data uji {format(total, ',').replace(',', '.')} baris.", "",
           "| Kategori | Precision | Recall | F1-score | Support |", "|---|---:|---:|---:|---:|"]
    for i in range(n):
        out.append(f"| {nama[i]} | {pk[i][0]:.4f} | {pk[i][1]:.4f} | {pk[i][2]:.4f} | {pk[i][3]} |")
    out.append(f"| Rata-rata tertimbang | {rata[0]:.4f} | {rata[1]:.4f} | {rata[2]:.4f} | {total} |")
    out += ["", "Confusion matrix (baris = aktual, kolom = prediksi):", "",
            "| Aktual \\ Prediksi | " + " | ".join(nama) + " |", "|---|" + "---:|" * n]
    for i in range(n):
        out.append(f"| {nama[i]} | " + " | ".join(str(v) for v in m[i]) + " |")
    return out + [""]


def ringkasan_md(file, judul):
    path = os.path.join(HASIL, file)
    if not os.path.exists(path):
        return []
    with open(path, newline="") as f:
        baris = list(csv.DictReader(f))
    out = [f"### {judul}", "",
           "| Dataset | Model | Accuracy | F1 berbobot | AUC | regParam | Waktu latih (dtk) | Baris latih | Baris uji |",
           "|---|---|---:|---:|---:|---:|---:|---:|---:|"]
    for r in baris:
        auc = f"{float(r['auc']):.4f}" if r.get("auc") else "-"
        out.append(f"| {r.get('dataset', 'jam')} | {r['model']} | {float(r['accuracy']):.4f} | {float(r['f1_berbobot']):.4f} "
                   f"| {auc} | {r['regParam']} | {float(r['waktu_latih_detik']):.1f} | {r['baris_latih']} | {r['baris_uji']} |")
    return out + [""]


def main():
    out = ["# Hasil Evaluasi Model Linear SVC", "",
           "Dibuat otomatis oleh `scripts/10_tabel_evaluasi.py` dari CSV di `docs/hasil/`.",
           "Seed 42, pembagian 80% latih dan 20% uji. PM2.5 (dan PM10 pada label AQI) tidak dipakai sebagai fitur.",
           "Waktu latih berbeda tiap kali dijalankan, sedangkan accuracy sama (hasil bisa diulang).", "",
           "## Ringkasan metrik", ""]
    out += ringkasan_md("aqi_metrik.csv", "Label AQI Tiongkok (HJ 633-2012): per jam dan per hari")
    out += ringkasan_md("ispu_metrik.csv", "Label ISPU (PM2.5, Permen LHK No. 14/2020): per jam")
    out += ["## Metrik per kategori dan confusion matrix", ""]
    for judul, file, nama in SKENARIO:
        path = os.path.join(HASIL, file)
        if os.path.exists(path):
            out += tabel_md(judul, baca_matriks(path, len(nama)), nama)
        else:
            print(f"!! {path} belum ada, lewati")
    with open("docs/hasil-evaluasi-model.md", "w", encoding="utf-8") as f:
        f.write("\n".join(out))
    print(">> docs/hasil-evaluasi-model.md")


if __name__ == "__main__":
    main()
