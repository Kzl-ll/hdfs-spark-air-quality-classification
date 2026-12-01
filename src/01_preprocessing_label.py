$code = @'
from pyspark.sql import functions as F
from config import get_spark, read_raw, CLEAN_PATH


def add_air_quality_labels(df):
    # Pelabelan kualitas udara berbasis PM2.5 (ISPU Permen LHK No. 14/2020)
    # serta label biner (<= 55.4 = 0, > 55.4 = 1) untuk LinearSVC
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


def drop_null_rows(df):
    # Pakai filter isNotNull dengan backtick karena nama kolom PM2.5 mengandung titik
    cond = F.lit(True)
    for c in df.columns:
        cond = cond & F.col(f"`{c}`").isNotNull()
    return df.filter(cond)


def filter_invalid_values(df):
    # Pastikan konsentrasi polutan, hujan, dan kecepatan angin tidak bernilai negatif
    non_negative_cols = ["PM2.5", "PM10", "SO2", "NO2", "CO", "O3", "RAIN", "WSPM"]
    cond = F.lit(True)
    for c in non_negative_cols:
        cond = cond & (F.col(f"`{c}`") >= 0)
    return df.filter(cond)


def show_label_distribution(df, label_desc):
    total = df.count()
    print(f"\nDistribusi kategori ({label_desc}, total {total:,} baris):")
    (
        df.groupBy("label_multikelas", "kategori")
        .count()
        .withColumn("persentase", F.round((F.col("count") / F.lit(total)) * 100, 2))
        .orderBy("label_multikelas")
        .show(truncate=False)
    )

    print(f"Distribusi label biner ({label_desc}):")
    (
        df.groupBy("label")
        .count()
        .withColumn("persentase", F.round((F.col("count") / F.lit(total)) * 100, 2))
        .orderBy("label")
        .show(truncate=False)
    )


def main():
    spark = get_spark("01-Preprocessing-Label")
    spark.sparkContext.setLogLevel("WARN")

    # Baca gabungan data mentah dari HDFS
    print("\nMembaca data mentah dari HDFS...")
    df_raw = read_raw(spark)
    df_raw.printSchema()

    raw_count = df_raw.count()
    print(f"Jumlah baris mentah : {raw_count:,}")
    print(f"Jumlah kolom        : {len(df_raw.columns)}")

    # Cek jumlah nilai kosong per kolom
    print("\nJumlah nilai kosong (NA) per kolom:")
    null_exprs = [
        F.sum(F.when(F.col(f"`{c}`").isNull(), 1).otherwise(0)).alias(c)
        for c in df_raw.columns
    ]
    df_raw.select(null_exprs).show(vertical=True)

    # Hapus duplikat berdasarkan stasiun dan waktu pengukuran
    df_nodup = df_raw.dropDuplicates(["station", "year", "month", "day", "hour"])
    nodup_count = df_nodup.count()
    dup_removed = raw_count - nodup_count

    # Pembersihan dengan menghapus baris bernilai kosong
    df_dropna = drop_null_rows(df_nodup)
    dropna_count = df_dropna.count()
    na_removed = nodup_count - dropna_count

    df_clean = filter_invalid_values(df_dropna)
    clean_count = df_clean.count()
    invalid_removed = dropna_count - clean_count

    df_clean_labeled = add_air_quality_labels(df_clean)

    print("\nRingkasan pembersihan data (hapus NA):")
    print(f"Data mentah              : {raw_count:,}")
    print(f"Setelah cek duplikat     : {nodup_count:,} (dihapus: {dup_removed:,})")
    print(f"Setelah hapus data kosong: {dropna_count:,} (dihapus: {na_removed:,})")
    print(f"Data akhir valid         : {clean_count:,} (dihapus: {invalid_removed:,})")
    print(f"Persentase data tersisa  : {(clean_count / raw_count) * 100:.2f}%")

    show_label_distribution(df_clean_labeled, "hapus NA")

    print(f"\nMenyimpan data bersih ke {CLEAN_PATH}")
    df_clean_labeled.write.mode("overwrite").parquet(CLEAN_PATH)

    # Pembersihan dengan imputasi median (numerik) dan modus (arah angin)
    # Baris tanpa PM2.5 tetap dihapus agar label tidak berasal dari nilai imputasi
    imputed_path = CLEAN_PATH.rstrip("/") + "_imputed"
    df_imp = df_nodup.filter(F.col("`PM2.5`").isNotNull())

    numeric_cols = [
        "PM10", "SO2", "NO2", "CO", "O3",
        "TEMP", "PRES", "DEWP", "RAIN", "WSPM",
    ]
    medians = {}
    for c in numeric_cols:
        med = df_imp.approxQuantile(c, [0.5], 0.001)[0]
        medians[c] = int(round(med)) if c == "CO" else float(med)
    df_imp = df_imp.fillna(medians)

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
    print(f"\nTotal data hasil imputasi : {imp_count:,} ({(imp_count / raw_count) * 100:.2f}%)")
    print(f"Modus wd                  : {wd_mode}")
    show_label_distribution(df_imp_labeled, "imputasi")

    print(f"\nMenyimpan data imputasi ke {imputed_path}")
    df_imp_labeled.write.mode("overwrite").parquet(imputed_path)

    # Verifikasi baca ulang hasil Parquet dari HDFS
    print("\nVerifikasi baca ulang Parquet dari HDFS:")
    df_verify = spark.read.parquet(CLEAN_PATH)
    df_verify.select(
        "station", "year", "month", "day", "hour",
        F.col("`PM2.5`"), "kategori", "label_multikelas", "label"
    ).show(5, truncate=False)
    print(f"Total baris terbaca di HDFS: {df_verify.count():,}")

    spark.stop()


if __name__ == "__main__":
    main()
'@
[System.IO.File]::WriteAllText("$PWD\src\01_preprocessing_label.py", $code)