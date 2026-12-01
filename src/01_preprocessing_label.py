from pyspark.sql import functions as F
from config import get_spark, read_raw, CLEAN_PATH


def add_air_quality_labels(df):
    """
    Membuat label kualitas udara berbasis PM2.5 mengacu pada
    ISPU Indonesia (Permen LHK No. 14 Tahun 2020):
      - Baik               : 0 - 15.5 ug/m3
      - Sedang             : 15.6 - 55.4 ug/m3
      - Tidak Sehat        : 55.5 - 150.4 ug/m3
      - Sangat Tidak Sehat : 150.5 - 250.4 ug/m3
      - Berbahaya          : > 250.4 ug/m3
    Serta label biner (0 = Baik/Sedang <= 55.4, 1 = Tidak Sehat ke atas > 55.4)
    untuk LinearSVC bawaan Spark MLlib.
    """
    pm25 = F.col("`PM2.5`")

    df = df.withColumn(
        "kategori",
        F.when(pm25 <= 15.5, F.lit("Baik"))
        .when(pm25 <= 55.4, F.lit("Sedang"))
        .when(pm25 <= 150.4, F.lit("Tidak Sehat"))
        .when(pm25 <= 250.4, F.lit("Sangat Tidak Sehat"))
        .otherwise(F.lit("Berbahaya")),
    )

    df = df.withColumn(
        "label_multikelas",
        F.when(pm25 <= 15.5, F.lit(0.0))
        .when(pm25 <= 55.4, F.lit(1.0))
        .when(pm25 <= 150.4, F.lit(2.0))
        .when(pm25 <= 250.4, F.lit(3.0))
        .otherwise(F.lit(4.0)),
    )

    df = df.withColumn(
        "label",
        F.when(pm25 <= 55.4, F.lit(0.0)).otherwise(F.lit(1.0)),
    )
    return df


def drop_null_rows_safe(df):
    """Pengganti dropna() yang aman untuk nama kolom bertitik seperti PM2.5."""
    cond = F.lit(True)
    for c in df.columns:
        cond = cond & F.col(f"`{c}`").isNotNull()
    return df.filter(cond)


def filter_invalid_values(df):
    """Menghapus nilai tidak valid (konsentrasi polutan, hujan, angin < 0)."""
    non_negative_cols = ["PM2.5", "PM10", "SO2", "NO2", "CO", "O3", "RAIN", "WSPM"]
    cond = F.lit(True)
    for c in non_negative_cols:
        cond = cond & (F.col(f"`{c}`") >= 0)
    return df.filter(cond)


def print_label_distribution(df, title):
    total = df.count()
    print(f"\n=== DISTRIBUSI KATEGORI ({title}) | Total = {total:,} ===")
    dist_multi = (
        df.groupBy("label_multikelas", "kategori")
        .count()
        .withColumn("persentase", F.round((F.col("count") / F.lit(total)) * 100, 2))
        .orderBy("label_multikelas")
    )
    dist_multi.show(truncate=False)

    print(f"=== DISTRIBUSI LABEL BINER ({title}) ===")
    dist_bin = (
        df.groupBy("label")
        .count()
        .withColumn("persentase", F.round((F.col("count") / F.lit(total)) * 100, 2))
        .orderBy("label")
    )
    dist_bin.show(truncate=False)


def main():
    spark = get_spark("01-Preprocessing-Label")
    spark.sparkContext.setLogLevel("WARN")

    # 1. Membaca seluruh 12 file CSV stasiun dari HDFS
    print("\n[1] Membaca data mentah dari HDFS...")
    df_raw = read_raw(spark)
    print("Skema DataFrame mentah:")
    df_raw.printSchema()

    raw_count = df_raw.count()
    print(f"Jumlah baris data mentah : {raw_count:,}")
    print(f"Jumlah kolom             : {len(df_raw.columns)}")

    # 2. Pemeriksaan nilai kosong (NA) per kolom
    print("\n[2] Jumlah nilai kosong (NA) per kolom:")
    null_exprs = [
        F.sum(F.when(F.col(f"`{c}`").isNull(), 1).otherwise(0)).alias(c)
        for c in df_raw.columns
    ]
    df_raw.select(null_exprs).show(vertical=True)

    # 3. Penghapusan duplikat (berdasarkan stasiun & waktu pengukuran)
    df_nodup = df_raw.dropDuplicates(["station", "year", "month", "day", "hour"])
    nodup_count = df_nodup.count()
    dup_removed = raw_count - nodup_count
    print(f"\n[3] Setelah penghapusan duplikat: {nodup_count:,} baris (dihapus: {dup_removed:,})")

    # =========================================================================
    # VERSI UTAMA: DROPNA -> disimpan ke CLEAN_PATH (/user/kelompok8/airquality/clean)
    # =========================================================================
    df_dropna = drop_null_rows_safe(df_nodup)
    dropna_count = df_dropna.count()
    na_removed = nodup_count - dropna_count

    df_clean = filter_invalid_values(df_dropna)
    clean_count = df_clean.count()
    invalid_removed = dropna_count - clean_count

    df_clean_labeled = add_air_quality_labels(df_clean)

    print("\n=== RINGKASAN KUALITAS DATA (VERSI UTAMA - DROPNA) ===")
    print(f"1. Data mentah                    : {raw_count:,}")
    print(f"2. Setelah penghapusan duplikat   : {nodup_count:,} (dihapus: {dup_removed:,})")
    print(f"3. Setelah penanganan data kosong : {dropna_count:,} (dihapus: {na_removed:,})")
    print(f"4. Data akhir (nilai valid)       : {clean_count:,} (dihapus: {invalid_removed:,})")
    print(f"   Persentase data tersisa        : {(clean_count / raw_count) * 100:.2f}%")

    print_label_distribution(df_clean_labeled, "VERSI UTAMA - DROPNA")

    print(f"\n[4] Menyimpan data bersih (utama) ke HDFS: {CLEAN_PATH}")
    df_clean_labeled.write.mode("overwrite").parquet(CLEAN_PATH)

    # =========================================================================
    # VERSI ALTERNATIF: IMPUTASI -> disimpan ke /user/kelompok8/airquality/clean_imputed
    # =========================================================================
    imputed_path = CLEAN_PATH.rstrip("/") + "_imputed"
    print(f"\n[5] Menyiapkan versi alternatif (imputasi median/modus)...")

    # PM2.5 tidak diimputasi karena menjadi dasar pembuatan label
    df_imp = df_nodup.filter(F.col("`PM2.5`").isNotNull())

    numeric_impute_cols = [
        "PM10", "SO2", "NO2", "CO", "O3",
        "TEMP", "PRES", "DEWP", "RAIN", "WSPM",
    ]
    medians = {}
    for c in numeric_impute_cols:
        med = df_imp.approxQuantile(c, [0.5], 0.001)[0]
        medians[c] = int(round(med)) if c == "CO" else float(med)
    df_imp = df_imp.fillna(medians)

    # Imputasi modus untuk arah angin (wd)
    wd_mode = (
        df_imp.filter(F.col("wd").isNotNull())
        .groupBy("wd")
        .count()
        .orderBy(F.desc("count"))
        .first()["wd"]
    )
    df_imp = df_imp.fillna({"wd": wd_mode})

    df_imp = filter_invalid_values(df_imp)
    df_imp_labeled = add_air_quality_labels(df_imp)

    imp_count = df_imp_labeled.count()
    print(f"Total baris versi imputasi : {imp_count:,} ({(imp_count / raw_count) * 100:.2f}% dari mentah)")
    print(f"Modus wd yang digunakan    : {wd_mode}")
    print_label_distribution(df_imp_labeled, "VERSI ALTERNATIF - IMPUTASI")

    print(f"\n[6] Menyimpan data bersih (imputasi) ke HDFS: {imputed_path}")
    df_imp_labeled.write.mode("overwrite").parquet(imputed_path)

    # 7. Verifikasi baca ulang Parquet dari HDFS
    print("\n[7] Verifikasi baca ulang Parquet dari HDFS (5 baris contoh):")
    df_verify = spark.read.parquet(CLEAN_PATH)
    df_verify.select(
        "station", "year", "month", "day", "hour",
        F.col("`PM2.5`"), "kategori", "label_multikelas", "label"
    ).show(5, truncate=False)
    print(f"Verifikasi jumlah baris Parquet utama di HDFS: {df_verify.count():,}")

    spark.stop()


if __name__ == "__main__":
    main()