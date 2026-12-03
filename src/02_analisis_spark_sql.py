"""Analisis data kualitas udara dengan Spark SQL (peran C).

Membaca data bersih berlabel dari HDFS (hasil 01_preprocessing_label.py),
menjalankan analisis Spark SQL, lalu menyimpan setiap hasil ke HDFS
sebagai CSV di OUTPUT_PATH/analisis/<nama_analisis>.

Jalankan: bash scripts/04_run_spark_read.sh 02_analisis_spark_sql.py
"""
from config import get_spark, CLEAN_PATH, OUTPUT_PATH

ANALISIS_PATH = f"{OUTPUT_PATH}/analisis"

# Musim di Beijing berdasarkan bulan
SQL_MUSIM = """
    CASE
        WHEN month IN (12, 1, 2) THEN 'Dingin'
        WHEN month IN (3, 4, 5)  THEN 'Semi'
        WHEN month IN (6, 7, 8)  THEN 'Panas'
        ELSE 'Gugur'
    END
"""

# Setiap analisis: (nama folder hasil, judul, query SQL)
# Nama kolom PM2.5 mengandung titik, jadi di SQL juga ditulis dengan backtick
DAFTAR_ANALISIS = [
    (
        "1_pm25_per_stasiun",
        "Analisis 1: Rata-rata PM2.5 dan persentase jam Tidak Sehat per stasiun",
        """
        SELECT
            station,
            COUNT(*)                                  AS jumlah_data,
            ROUND(AVG(`PM2.5`), 2)                    AS rata_pm25,
            ROUND(PERCENTILE_APPROX(`PM2.5`, 0.5), 2) AS median_pm25,
            ROUND(MAX(`PM2.5`), 2)                    AS maks_pm25,
            ROUND(AVG(label) * 100, 2)                AS persen_tidak_sehat
        FROM udara
        GROUP BY station
        ORDER BY rata_pm25 DESC
        """,
    ),
    (
        "2a_tren_bulanan",
        "Analisis 2a: Tren rata-rata PM2.5 per bulan (Maret 2013 - Februari 2017)",
        """
        SELECT
            year,
            month,
            CONCAT(year, '-', LPAD(CAST(month AS STRING), 2, '0')) AS periode,
            ROUND(AVG(`PM2.5`), 2)     AS rata_pm25,
            ROUND(AVG(label) * 100, 2) AS persen_tidak_sehat
        FROM udara
        GROUP BY year, month
        ORDER BY year, month
        """,
    ),
    (
        "2b_pola_per_jam",
        "Analisis 2b: Pola harian rata-rata PM2.5 per jam",
        """
        SELECT
            hour,
            ROUND(AVG(`PM2.5`), 2)     AS rata_pm25,
            ROUND(AVG(label) * 100, 2) AS persen_tidak_sehat
        FROM udara
        GROUP BY hour
        ORDER BY hour
        """,
    ),
    (
        "3_kategori_per_musim",
        "Analisis 3: Distribusi kategori kualitas udara per musim",
        f"""
        SELECT
            musim,
            label_multikelas,
            kategori,
            jumlah,
            ROUND(jumlah * 100.0 / SUM(jumlah) OVER (PARTITION BY musim), 2) AS persentase
        FROM (
            SELECT
                {SQL_MUSIM} AS musim,
                label_multikelas,
                kategori,
                COUNT(*) AS jumlah
            FROM udara
            GROUP BY 1, label_multikelas, kategori
        ) t
        ORDER BY
            CASE musim WHEN 'Semi' THEN 1 WHEN 'Panas' THEN 2 WHEN 'Gugur' THEN 3 ELSE 4 END,
            label_multikelas
        """,
    ),
    (
        # Bahan untuk D: atribut yang berkorelasi sangat tinggi dengan PM2.5
        # perlu dipertimbangkan dalam pemilihan fitur (lihat pembahasan kebocoran label)
        "4_korelasi_fitur",
        "Analisis 4: Korelasi Pearson setiap atribut dengan PM2.5",
        """
        SELECT stack(10,
            'PM10', ROUND(CORR(`PM2.5`, PM10), 4),
            'CO',   ROUND(CORR(`PM2.5`, CO), 4),
            'NO2',  ROUND(CORR(`PM2.5`, NO2), 4),
            'SO2',  ROUND(CORR(`PM2.5`, SO2), 4),
            'O3',   ROUND(CORR(`PM2.5`, O3), 4),
            'TEMP', ROUND(CORR(`PM2.5`, TEMP), 4),
            'PRES', ROUND(CORR(`PM2.5`, PRES), 4),
            'DEWP', ROUND(CORR(`PM2.5`, DEWP), 4),
            'RAIN', ROUND(CORR(`PM2.5`, RAIN), 4),
            'WSPM', ROUND(CORR(`PM2.5`, WSPM), 4)
        ) AS (atribut, korelasi_pm25)
        FROM udara
        """,
    ),
]


def simpan_csv(df, nama):
    # coalesce(1) agar hasil menjadi satu file CSV (hasil agregasi berukuran kecil)
    path = f"{ANALISIS_PATH}/{nama}"
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(path)
    return path


def main():
    spark = get_spark("02-Analisis-Spark-SQL")
    spark.sparkContext.setLogLevel("WARN")

    print(f"\nMembaca data bersih dari {CLEAN_PATH}")
    df = spark.read.parquet(CLEAN_PATH)
    df.createOrReplaceTempView("udara")
    print(f"Jumlah baris: {df.count():,}")

    for nama, judul, query in DAFTAR_ANALISIS:
        print(f"\n=== {judul} ===")
        hasil = spark.sql(query)
        hasil.show(60, truncate=False)
        path = simpan_csv(hasil, nama)
        print(f"Disimpan ke {path}")

    print("\nSelesai. Ambil hasil ke lokal dengan: bash scripts/05_ambil_hasil_analisis.sh")
    spark.stop()


if __name__ == "__main__":
    main()
