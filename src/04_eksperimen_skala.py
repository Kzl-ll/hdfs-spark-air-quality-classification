"""Eksperimen skala data (peran C).

Mengukur waktu proses pada beberapa ukuran data (25%, 50%, 100%) untuk dua
beban kerja:
  1. agregasi_sql    : query analisis Spark SQL (sama dengan 02_analisis_spark_sql.py)
  2. latih_linearsvc : VectorAssembler + StandardScaler + LinearSVC (label biner)

Jumlah core diatur dari spark-submit (--total-executor-cores), sehingga
skrip yang sama dipakai untuk skenario 1 core dan 2 core.
Jalankan semua skenario: bash scripts/07_eksperimen_skala.sh

Hasil disimpan ke HDFS: OUTPUT_PATH/eksperimen_skala/core_<n> (CSV).
"""
import statistics
import sys
import time

from config import get_spark, CLEAN_PATH, OUTPUT_PATH

FRAKSI = [0.25, 0.5, 1.0]
ULANGAN = 3          # setiap kombinasi diulang 3 kali, dilaporkan rata-rata dan simpangan baku
SEED = 42            # seed tetap agar sampel data bisa diulang

# Fitur untuk model: semua atribut numerik KECUALI PM2.5 (acuan label).
# Samakan dengan pilihan fitur D di 03_train_linearsvc.py bila berbeda.
FITUR = ["PM10", "SO2", "NO2", "CO", "O3", "TEMP", "PRES", "DEWP", "RAIN", "WSPM", "hour", "month"]

QUERY_AGREGASI = [
    "SELECT station, AVG(`PM2.5`), AVG(label) FROM udara GROUP BY station",
    "SELECT year, month, AVG(`PM2.5`), AVG(label) FROM udara GROUP BY year, month",
    "SELECT hour, AVG(`PM2.5`) FROM udara GROUP BY hour",
    "SELECT month, kategori, COUNT(*) FROM udara GROUP BY month, kategori",
]


def ukur(fungsi):
    """Mengembalikan durasi (detik) satu kali menjalankan fungsi."""
    mulai = time.perf_counter()
    fungsi()
    return time.perf_counter() - mulai


def baca_sampel(spark, fraksi):
    # Data dibaca ulang dari HDFS setiap kali, jadi waktu baca ikut terukur
    df = spark.read.parquet(CLEAN_PATH)
    if fraksi < 1.0:
        df = df.sample(withReplacement=False, fraction=fraksi, seed=SEED)
    return df


def beban_agregasi(spark, fraksi):
    def jalankan():
        baca_sampel(spark, fraksi).createOrReplaceTempView("udara")
        for q in QUERY_AGREGASI:
            spark.sql(q).collect()
    return jalankan


def beban_linearsvc(spark, fraksi):
    from pyspark.ml import Pipeline
    from pyspark.ml.classification import LinearSVC
    from pyspark.ml.feature import StandardScaler, VectorAssembler

    def jalankan():
        df = baca_sampel(spark, fraksi)
        latih, uji = df.randomSplit([0.8, 0.2], seed=SEED)
        pipeline = Pipeline(stages=[
            VectorAssembler(inputCols=FITUR, outputCol="fitur_mentah"),
            StandardScaler(inputCol="fitur_mentah", outputCol="fitur"),
            LinearSVC(featuresCol="fitur", labelCol="label", maxIter=50, regParam=0.01),
        ])
        model = pipeline.fit(latih)
        model.transform(uji).select("prediction").count()
    return jalankan


def main():
    spark = get_spark("04-Eksperimen-Skala")
    spark.sparkContext.setLogLevel("WARN")

    core = spark.conf.get("spark.cores.max", "semua")
    print(f"\nEksperimen skala data | core executor: {core} | ulangan: {ULANGAN}")

    beban = {"agregasi_sql": beban_agregasi}
    try:
        import numpy  # noqa: F401  (Spark MLlib membutuhkan numpy)
        beban["latih_linearsvc"] = beban_linearsvc
    except ImportError:
        print("!! numpy tidak tersedia di container Spark, beban latih_linearsvc dilewati.")
        print("   Pasang dengan: docker compose exec -u root spark-master pip install numpy")
        print("   (ulangi untuk spark-worker)")

    total = spark.read.parquet(CLEAN_PATH).count()
    print(f"Total data bersih: {total:,} baris")

    # Pemanasan: run pertama selalu lebih lambat (JVM, pembacaan metadata), tidak dicatat
    print("Pemanasan...")
    for nama, buat in beban.items():
        buat(spark, FRAKSI[0])()

    baris_hasil = []
    for fraksi in FRAKSI:
        jumlah_baris = baca_sampel(spark, fraksi).count()
        for nama, buat in beban.items():
            jalankan = buat(spark, fraksi)
            durasi = []
            for i in range(ULANGAN):
                spark.catalog.clearCache()
                durasi.append(ukur(jalankan))
            rata = statistics.mean(durasi)
            sb = statistics.stdev(durasi) if len(durasi) > 1 else 0.0
            print(f"  fraksi {fraksi:>4.0%} | {jumlah_baris:>8,} baris | {nama:<16} | "
                  f"rata {rata:6.2f} s | sb {sb:5.2f} s")
            baris_hasil.append((str(core), fraksi, jumlah_baris, nama,
                                round(rata, 3), round(sb, 3), round(min(durasi), 3)))

    hasil = spark.createDataFrame(
        baris_hasil,
        ["core", "fraksi", "jumlah_baris", "beban", "rata_detik", "sb_detik", "min_detik"],
    )
    print("\n=== Tabel waktu proses ===")
    hasil.show(truncate=False)

    path = f"{OUTPUT_PATH}/eksperimen_skala/core_{core}"
    hasil.coalesce(1).write.mode("overwrite").option("header", True).csv(path)
    print(f"Disimpan ke {path}")

    spark.stop()


if __name__ == "__main__":
    if len(sys.argv) > 1:
        ULANGAN = int(sys.argv[1])
    main()
