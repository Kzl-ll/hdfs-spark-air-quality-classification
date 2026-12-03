"""Membuat grafik dan tabel ringkasan dari hasil analisis (peran C).

Dijalankan di laptop (bukan di container Spark), setelah
scripts/05_ambil_hasil_analisis.sh mengisi docs/hasil/*.csv.

Prasyarat: pip install pandas matplotlib
Pemakaian: python scripts/06_grafik_analisis.py
Hasil    : docs/grafik/*.png dan docs/hasil-analisis.md
"""
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
HASIL = ROOT / "docs" / "hasil"
GRAFIK = ROOT / "docs" / "grafik"
LAPORAN = ROOT / "docs" / "hasil-analisis.md"

BATAS_TIDAK_SEHAT = 55.4  # batas atas kategori Sedang (ISPU), sama dengan 01_preprocessing_label.py
URUTAN_KATEGORI = ["Baik", "Sedang", "Tidak Sehat", "Sangat Tidak Sehat", "Berbahaya"]
# Warna resmi kategori ISPU
WARNA_ISPU = ["#2e9e44", "#1f6fc4", "#f2c418", "#d62728", "#222222"]
URUTAN_MUSIM = ["Semi", "Panas", "Gugur", "Dingin"]

plt.rcParams.update({
    "figure.dpi": 150,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.grid": True,
    "grid.alpha": 0.3,
    "font.size": 10,
})


def baca(nama):
    path = HASIL / f"{nama}.csv"
    if not path.exists() or path.stat().st_size == 0:
        print(f"!! {path.name} tidak ditemukan, grafik dilewati")
        return None
    return pd.read_csv(path)


def simpan(fig, nama):
    GRAFIK.mkdir(parents=True, exist_ok=True)
    path = GRAFIK / f"{nama}.png"
    fig.tight_layout()
    fig.savefig(path, bbox_inches="tight")
    plt.close(fig)
    print(f">> {path.relative_to(ROOT)}")


def garis_batas(ax):
    ax.axhline(BATAS_TIDAK_SEHAT, color="#d62728", linestyle="--", linewidth=1)
    ax.text(ax.get_xlim()[1], BATAS_TIDAK_SEHAT, " batas Tidak Sehat (55,4)",
            color="#d62728", va="bottom", ha="right", fontsize=8)


def tabel_md(df):
    kolom = [str(c) for c in df.columns]
    baris = ["| " + " | ".join(kolom) + " |", "|" + "|".join(["---"] * len(kolom)) + "|"]
    for _, r in df.iterrows():
        baris.append("| " + " | ".join(str(v) for v in r.values) + " |")
    return "\n".join(baris)


def grafik_stasiun(df):
    df = df.sort_values("rata_pm25")
    fig, ax = plt.subplots(figsize=(7, 4.5))
    ax.barh(df["station"], df["rata_pm25"], color="#1f6fc4")
    for y, v in enumerate(df["rata_pm25"]):
        ax.text(v + 0.5, y, f"{v:.1f}", va="center", fontsize=8)
    ax.set_xlabel("Rata-rata PM2.5 (µg/m³)")
    ax.set_title("Rata-rata PM2.5 per stasiun")
    ax.grid(axis="y", visible=False)
    simpan(fig, "1_pm25_per_stasiun")


def grafik_tren_bulanan(df):
    fig, ax = plt.subplots(figsize=(9, 4))
    ax.plot(df["periode"], df["rata_pm25"], marker="o", markersize=3, color="#1f6fc4")
    ax.set_ylabel("Rata-rata PM2.5 (µg/m³)")
    ax.set_title("Tren rata-rata PM2.5 per bulan, seluruh stasiun")
    ax.set_xticks(range(0, len(df), 3))
    ax.set_xticklabels(df["periode"].iloc[::3], rotation=45, ha="right", fontsize=8)
    garis_batas(ax)
    simpan(fig, "2a_tren_bulanan")


def grafik_per_jam(df):
    fig, ax = plt.subplots(figsize=(7, 4))
    ax.plot(df["hour"], df["rata_pm25"], marker="o", color="#1f6fc4")
    ax.set_xticks(range(0, 24, 2))
    ax.set_xlabel("Jam")
    ax.set_ylabel("Rata-rata PM2.5 (µg/m³)")
    ax.set_title("Pola harian rata-rata PM2.5 per jam")
    garis_batas(ax)
    simpan(fig, "2b_pola_per_jam")


def grafik_musim(df):
    tabel = (df.pivot_table(index="musim", columns="kategori", values="persentase", fill_value=0)
             .reindex(index=URUTAN_MUSIM, columns=URUTAN_KATEGORI, fill_value=0))
    fig, ax = plt.subplots(figsize=(7, 4))
    kiri = pd.Series(0.0, index=tabel.index)
    for kategori, warna in zip(URUTAN_KATEGORI, WARNA_ISPU):
        ax.barh(tabel.index, tabel[kategori], left=kiri, color=warna, label=kategori,
                edgecolor="white", linewidth=0.5)
        kiri += tabel[kategori]
    ax.invert_yaxis()
    ax.set_xlim(0, 100)
    ax.set_xlabel("Persentase jam pengukuran (%)")
    ax.set_title("Distribusi kategori kualitas udara per musim")
    ax.grid(axis="y", visible=False)
    ax.legend(ncol=5, fontsize=7, loc="upper center", bbox_to_anchor=(0.5, -0.15), frameon=False)
    simpan(fig, "3_kategori_per_musim")


def grafik_korelasi(df):
    df = df.sort_values("korelasi_pm25")
    warna = ["#d62728" if v < 0 else "#1f6fc4" for v in df["korelasi_pm25"]]
    fig, ax = plt.subplots(figsize=(6, 4))
    ax.barh(df["atribut"], df["korelasi_pm25"], color=warna)
    ax.axvline(0, color="black", linewidth=0.8)
    ax.set_xlim(-1, 1)
    ax.set_xlabel("Koefisien korelasi Pearson dengan PM2.5")
    ax.set_title("Korelasi atribut dengan PM2.5")
    ax.grid(axis="y", visible=False)
    simpan(fig, "4_korelasi_fitur")


def grafik_skala(df):
    fig, axes = plt.subplots(1, df["beban"].nunique(), figsize=(10, 4), squeeze=False)
    for ax, (beban, sub) in zip(axes[0], df.groupby("beban")):
        for core, d in sub.groupby("core"):
            d = d.sort_values("fraksi")
            ax.errorbar(d["fraksi"] * 100, d["rata_detik"], yerr=d["sb_detik"],
                        marker="o", capsize=3, label=f"{core} core")
        ax.set_xticks([25, 50, 100])
        ax.set_xlabel("Ukuran data (%)")
        ax.set_ylabel("Waktu proses (detik)")
        ax.set_title(beban)
        ax.set_ylim(bottom=0)
        ax.legend()
    fig.suptitle("Waktu proses terhadap ukuran data dan jumlah core")
    simpan(fig, "5_eksperimen_skala")


def main():
    bagian = ["# Hasil Analisis Spark SQL dan Eksperimen Skala",
              "",
              "Dibuat otomatis oleh `scripts/06_grafik_analisis.py` dari CSV di `docs/hasil/`.",
              "Data: `/user/kelompok8/airquality/clean` (hasil pembersihan peran B).",
              ""]

    daftar = [
        ("analisis_1_pm25_per_stasiun", "1. Rata-rata PM2.5 per stasiun", grafik_stasiun),
        ("analisis_2a_tren_bulanan", "2a. Tren rata-rata PM2.5 per bulan", grafik_tren_bulanan),
        ("analisis_2b_pola_per_jam", "2b. Pola harian PM2.5 per jam", grafik_per_jam),
        ("analisis_3_kategori_per_musim", "3. Distribusi kategori per musim", grafik_musim),
        ("analisis_4_korelasi_fitur", "4. Korelasi atribut dengan PM2.5", grafik_korelasi),
    ]
    for file, judul, fungsi in daftar:
        df = baca(file)
        if df is None:
            continue
        fungsi(df)
        nama_grafik = file.replace("analisis_", "")
        bagian += [f"## {judul}", "", f"![{judul}](grafik/{nama_grafik}.png)", "", tabel_md(df), ""]

    skala = [d for d in (baca("eksperimen_skala_core_1"), baca("eksperimen_skala_core_2")) if d is not None]
    if skala:
        df = pd.concat(skala, ignore_index=True)
        df["core"] = df["core"].astype(str)
        grafik_skala(df)
        bagian += ["## 5. Eksperimen skala data", "",
                   "![Eksperimen skala](grafik/5_eksperimen_skala.png)", "",
                   tabel_md(df), ""]

    LAPORAN.write_text("\n".join(bagian), encoding="utf-8")
    print(f">> {LAPORAN.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
