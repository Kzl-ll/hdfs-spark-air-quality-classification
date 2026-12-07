"""Perhitungan AQI standar Tiongkok untuk PM2.5 dan PM10 (dipakai bersama oleh job Spark).

Sumber: HJ 633-2012 "Technical Regulation on Ambient Air Quality Index (on trial)",
Kementerian Lingkungan Hidup Tiongkok, Tabel 1 (ambang rata-rata 24 jam) dan Tabel 2 (kategori).
Rumus:
  IAQI = (IAQI_atas - IAQI_bawah) / (BP_atas - BP_bawah) * (C - BP_bawah) + IAQI_bawah
  AQI  = max(IAQI_PM2.5, IAQI_PM10), hasil dibulatkan ke atas menjadi bilangan bulat

Dua catatan penyederhanaan (tulis di bagian keterbatasan artikel):
  - Ambang tabel berlaku untuk rata-rata 24 jam. Untuk data per jam, nilai per jam dipakai langsung.
  - Konsentrasi di atas titik terakhir tabel memakai IAQI maksimum 500 (kategori tidak berubah).

Self-test (tanpa Spark):  python3 src/aqi_cn.py
"""
import math

# (konsentrasi µg/m3, IAQI). Semua ambang berada di satu tempat agar mudah diganti.
TITIK_PM25 = [(0, 0), (35, 50), (75, 100), (115, 150), (150, 200), (250, 300), (350, 400), (500, 500)]
TITIK_PM10 = [(0, 0), (50, 50), (150, 100), (250, 150), (350, 200), (420, 300), (500, 400), (600, 500)]

# (batas atas AQI, nama kategori); indeks urutan = label multikelas (0 sampai 5)
KATEGORI = [
    (50, "Baik"),
    (100, "Sedang"),
    (150, "Tercemar Ringan"),
    (200, "Tercemar Menengah"),
    (300, "Tercemar Berat"),
    (None, "Tercemar Sangat Berat"),
]
NAMA_KELAS = {float(i): nama for i, (_, nama) in enumerate(KATEGORI)}
BATAS_BINER = 100   # AQI > 100 = label 1 (IAQI di atas 100 disebut "melebihi standar" di HJ 633-2012)
IAQI_MAKS = 500


# ---------- Versi Python murni (rujukan untuk pengujian) ----------

def iaqi_py(c, titik):
    if c is None:
        return None
    for (bp_lo, i_lo), (bp_hi, i_hi) in zip(titik[:-1], titik[1:]):
        if c <= bp_hi:
            return math.ceil(round((i_hi - i_lo) / (bp_hi - bp_lo) * (c - bp_lo) + i_lo, 6))
    return IAQI_MAKS


def aqi_py(pm25, pm10):
    return max(iaqi_py(pm25, TITIK_PM25), iaqi_py(pm10, TITIK_PM10))


def kelas_py(aqi):
    for i, (batas, _) in enumerate(KATEGORI):
        if batas is None or aqi <= batas:
            return i


# ---------- Versi Spark ----------

def _iaqi_expr(kolom, titik):
    from pyspark.sql import functions as F
    c = F.col(f"`{kolom}`")
    ekspresi = F.lit(float(IAQI_MAKS))          # di atas titik terakhir
    # Bangun dari segmen terakhir ke pertama, supaya segmen pertama diperiksa lebih dulu
    for (bp_lo, i_lo), (bp_hi, i_hi) in reversed(list(zip(titik[:-1], titik[1:]))):
        kemiringan = (i_hi - i_lo) / (bp_hi - bp_lo)
        ekspresi = F.when(c <= bp_hi, F.lit(kemiringan) * (c - bp_lo) + i_lo).otherwise(ekspresi)
    # Nilai kosong harus tetap kosong (tanpa when, nilai kosong jatuh ke otherwise = 500)
    return F.when(c.isNotNull(), F.ceil(F.round(ekspresi, 6)).cast("int"))


def tambah_aqi(df):
    """Menambah kolom: iaqi_pm25, iaqi_pm10, aqi, kategori_aqi, label_aqi6 (0..5), label_aqi_biner."""
    from pyspark.sql import functions as F
    df = df.withColumn("iaqi_pm25", _iaqi_expr("PM2.5", TITIK_PM25))
    df = df.withColumn("iaqi_pm10", _iaqi_expr("PM10", TITIK_PM10))
    df = df.withColumn("aqi", F.greatest("iaqi_pm25", "iaqi_pm10"))

    kelas = None
    nama = None
    for i, (batas, teks) in reversed(list(enumerate(KATEGORI))):
        if kelas is None:
            kelas, nama = F.lit(float(i)), F.lit(teks)       # kategori terakhir (tanpa batas atas)
        else:
            kelas = F.when(F.col("aqi") <= batas, F.lit(float(i))).otherwise(kelas)
            nama = F.when(F.col("aqi") <= batas, F.lit(teks)).otherwise(nama)
    df = df.withColumn("label_aqi6", kelas).withColumn("kategori_aqi", nama)
    return df.withColumn(
        "label_aqi_biner", F.when(F.col("aqi") > BATAS_BINER, F.lit(1.0)).otherwise(F.lit(0.0))
    )


if __name__ == "__main__":
    # Contoh dari dokumen: PM2.5 = 100 -> IAQI 132 ; PM10 = 120 -> IAQI 85 ; AQI = 132
    assert iaqi_py(100, TITIK_PM25) == 132
    assert iaqi_py(120, TITIK_PM10) == 85
    assert aqi_py(100, 120) == 132 and kelas_py(132) == 2
    # Titik ambang harus tepat pada IAQI tabel (tanpa galat pembulatan)
    for titik in (TITIK_PM25, TITIK_PM10):
        for c, i in titik:
            assert iaqi_py(c, titik) == i, (c, i, iaqi_py(c, titik))
    assert iaqi_py(0, TITIK_PM25) == 0 and iaqi_py(844, TITIK_PM25) == 500
    # Batas kategori: AQI 50 Baik, 51 Sedang, 100 Sedang, 101 Ringan, 300 Berat, 301 Sangat Berat
    assert [kelas_py(a) for a in (50, 51, 100, 101, 150, 151, 200, 201, 300, 301)] == [0, 1, 1, 2, 2, 3, 3, 4, 4, 5]
    print("aqi_cn self-test OK")
