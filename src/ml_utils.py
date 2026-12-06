"""Fungsi bantu pelatihan Linear SVC yang dipakai 06_train_aqi_banding.py.

Isinya sama dengan bagian yang ada di 03_train_linearsvc.py (data ISPU). File 03 sengaja
tidak diubah supaya hasil yang sudah dijalankan tetap bisa diulang.
"""
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.sql import functions as F


def bangun_fitur(fitur_numerik):
    """Tahap persiapan fitur: one-hot arah angin, VectorAssembler, StandardScaler."""
    return [
        StringIndexer(inputCol="wd", outputCol="wd_idx", handleInvalid="keep"),
        OneHotEncoder(inputCols=["wd_idx"], outputCols=["wd_vec"]),
        VectorAssembler(inputCols=fitur_numerik + ["wd_vec"], outputCol="fitur_mentah"),
        StandardScaler(inputCol="fitur_mentah", outputCol="fitur", withMean=False, withStd=True),
    ]


def tambah_bobot_kelas(df, kolom_label):
    """Bobot kelas = total / (jumlah_kelas * jumlah_baris_kelas), agar kelas kecil tidak diabaikan."""
    total = df.count()
    jumlah = {r[kolom_label]: r["count"] for r in df.groupBy(kolom_label).count().collect()}
    bobot = {k: total / (len(jumlah) * v) for k, v in jumlah.items()}
    print("Bobot kelas:", {k: round(v, 3) for k, v in sorted(bobot.items())})
    ekspresi = F.lit(1.0)
    for kelas, b in bobot.items():
        ekspresi = F.when(F.col(kolom_label) == kelas, F.lit(b)).otherwise(ekspresi)
    return df.withColumn("bobot", ekspresi)


def evaluasi(pred, kolom_label, metrik, **kwargs):
    return MulticlassClassificationEvaluator(
        labelCol=kolom_label, predictionCol="prediction", metricName=metrik, **kwargs
    ).evaluate(pred)


def metrik_berbobot(pred, kolom_label):
    """accuracy, precision, recall, F1 (rata-rata berbobot) dari DataFrame prediksi."""
    return {
        "accuracy": evaluasi(pred, kolom_label, "accuracy"),
        "precision": evaluasi(pred, kolom_label, "weightedPrecision"),
        "recall": evaluasi(pred, kolom_label, "weightedRecall"),
        "f1": evaluasi(pred, kolom_label, "f1"),
    }


def confusion_matrix(pred, kolom_label, tulis_ke):
    """Cetak dan simpan confusion matrix (baris = kelas sebenarnya, kolom = prediksi)."""
    tabel = (
        pred.groupBy(F.col(kolom_label).alias("sebenarnya"), F.col("prediction").alias("prediksi"))
        .count()
        .groupBy("sebenarnya").pivot("prediksi").sum("count")
        .na.fill(0).orderBy("sebenarnya")
    )
    tabel.show(truncate=False)
    tabel.coalesce(1).write.mode("overwrite").option("header", True).csv(tulis_ke)
