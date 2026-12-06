"""Label AQI standar Tiongkok untuk data per jam dan per hari (revisi dosen).

Membaca data bersih (hasil 01_preprocessing_label.py), lalu membuat dua dataset berlabel AQI
dari PM2.5 dan PM10 (lihat aqi_cn.py):
  - per jam : satu baris per stasiun per jam, nilai per jam dipakai langsung
  - per hari: rata-rata 24 jam per stasiun per hari, AQI dihitung dari rata-rata harian

Label ISPU lama (kolom label, label_multikelas, kategori) tidak ikut dibawa, dan data lama
di /clean tidak diubah, supaya hasil peran B dan C tetap utuh.

Jalankan : bash scripts/04_run_spark_read.sh 05_label_aqi.py
Hasil    : HDFS_BASE/clean_aqi_jam dan HDFS_BASE/clean_aqi_hari (Parquet)
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from aqi_cn import tambah_aqi, aqi_py, kelas_py
from config import get_spark, CLEAN_PATH, HDFS_BASE

PATH_JAM = f"{HDFS_BASE}/clean_aqi_jam"
PATH_HARI = f"{HDFS_BASE}/clean_aqi_hari"

KUNCI_HARI = ["station", "year", "month", "day"]
KOLOM_UKUR = ["PM2.5", "PM10", "SO2", "NO2", "CO", "O3", "TEMP", "PRES", "DEWP", "RAIN", "WSPM"]
MIN_JAM = 18   # hari dipakai bila punya minimal 18 jam data valid (75% dari 24 jam)


def siapkan_jam(df):
    kolom = ["station", "year", "month", "day", "hour"] + [f"`{c}`" for c in KOLOM_UKUR] + ["wd"]
    return tambah_aqi(df.select(*kolom))


def siapkan_hari(df):
    """Rata-rata harian tiap pengukuran; arah angin diambil yang paling sering muncul pada hari itu."""
    rata = df.groupBy(*KUNCI_HARI).agg(
        F.count("*").alias("jumlah_jam"),
        *[F.avg(F.col(f"`{c}`")).alias(c) for c in KOLOM_UKUR],
    )
    urutan = Window.partitionBy(*KUNCI_HARI).orderBy(F.desc("n"), F.asc("wd"))
    modus_wd = (
        df.groupBy(*KUNCI_HARI, "wd").agg(F.count("*").alias("n"))
        .withColumn("r", F.row_number().over(urutan))
        .filter("r = 1")
        .select(*KUNCI_HARI, "wd")
    )
    harian = rata.join(modus_wd, KUNCI_HARI)
    total_hari = harian.count()
    harian = harian.filter(F.col("jumlah_jam") >= MIN_JAM)
    print(f"Hari (stasiun x tanggal) sebelum filter : {total_hari:,}")
    print(f"Hari dengan minimal {MIN_JAM} jam data     : {harian.count():,}")
    return tambah_aqi(harian)


def tampilkan_sebaran(df, judul):
    total = df.count()
    print(f"\nDistribusi kategori AQI ({judul}, total {total:,} baris):")
    (df.groupBy("label_aqi6", "kategori_aqi").count()
       .withColumn("persentase", F.round(F.col("count") / F.lit(total) * 100, 2))
       .orderBy("label_aqi6").show(truncate=False))
    print(f"Distribusi label biner ({judul}; 1 = AQI di atas 100):")
    (df.groupBy("label_aqi_biner").count()
       .withColumn("persentase", F.round(F.col("count") / F.lit(total) * 100, 2))
       .orderBy("label_aqi_biner").show(truncate=False))


def cek_dengan_python(df, judul, n=3000):
    """Bandingkan hasil Spark dengan rumus Python murni pada sampel baris."""
    sampel = df.select("`PM2.5`", "PM10", "aqi", "label_aqi6").limit(n).collect()
    salah = [r for r in sampel if r["aqi"] != aqi_py(r["PM2.5"], r["PM10"]) or r["label_aqi6"] != kelas_py(r["aqi"])]
    print(f"Cek silang Spark vs Python ({judul}): {len(sampel):,} baris, selisih: {len(salah)}")
    assert not salah, f"hasil Spark berbeda dari rumus Python, contoh: {salah[:3]}"


def main():
    spark = get_spark("05-Label-AQI")
    spark.sparkContext.setLogLevel("WARN")

    print(f"\nMembaca data bersih dari {CLEAN_PATH}")
    df = spark.read.parquet(CLEAN_PATH)
    print(f"Jumlah baris: {df.count():,}")
    kosong = df.filter(F.col("`PM2.5`").isNull() | F.col("`PM10`").isNull()).count()
    print(f"Baris dengan PM2.5 atau PM10 kosong: {kosong} (harus 0)")
    assert kosong == 0

    print("\n===== DATA PER JAM =====")
    jam = siapkan_jam(df).cache()
    tampilkan_sebaran(jam, "per jam")
    cek_dengan_python(jam, "per jam")
    jam.select("station", "year", "month", "day", "hour", "`PM2.5`", "PM10",
               "iaqi_pm25", "iaqi_pm10", "aqi", "kategori_aqi", "label_aqi6", "label_aqi_biner").show(8, truncate=False)
    jam.write.mode("overwrite").parquet(PATH_JAM)
    print(f"Disimpan ke {PATH_JAM}")

    print("\n===== DATA PER HARI =====")
    hari = siapkan_hari(df).cache()
    tampilkan_sebaran(hari, "per hari")
    cek_dengan_python(hari, "per hari")
    hari.select("station", "year", "month", "day", "jumlah_jam", F.round(F.col("`PM2.5`"), 1).alias("PM2.5"),
                F.round("PM10", 1).alias("PM10"), "iaqi_pm25", "iaqi_pm10", "aqi",
                "kategori_aqi", "label_aqi6", "label_aqi_biner").show(8, truncate=False)
    hari.write.mode("overwrite").parquet(PATH_HARI)
    print(f"Disimpan ke {PATH_HARI}")

    spark.stop()


if __name__ == "__main__":
    main()
