"""Pelatihan dan evaluasi Linear SVC (peran D).

Alur:
  1. Baca data bersih berlabel (Parquet) dari HDFS.
  2. Siapkan fitur: StringIndexer + OneHotEncoder (wd), VectorAssembler, StandardScaler.
     PM2.5 TIDAK dipakai sebagai fitur karena menjadi acuan label (cegah kebocoran label).
  3. Bagi data latih 80% dan uji 20% dengan seed tetap.
  4. Model A: LinearSVC biner (label 0 = Baik/Sedang, 1 = Tidak Sehat ke atas),
     tuning regParam dengan TrainValidationSplit.
  5. Model B: LinearSVC + OneVsRest untuk 5 kategori, kelas tidak seimbang
     ditangani dengan bobot kelas (weightCol).
  6. Evaluasi: accuracy, precision, recall, F1, confusion matrix, waktu latih.

Jalankan : bash scripts/04_run_spark_read.sh 03_train_linearsvc.py
Opsional : tambahkan argumen "imputed" untuk memakai data hasil imputasi (clean_imputed).
Hasil    : OUTPUT_PATH/evaluasi_model/{metrik,confusion_biner,confusion_multikelas} (CSV)
"""
import sys
import time

from pyspark.ml import Pipeline
from pyspark.ml.classification import LinearSVC, OneVsRest
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.ml.tuning import ParamGridBuilder, TrainValidationSplit
from pyspark.sql import Row
from pyspark.sql import functions as F

from config import get_spark, CLEAN_PATH, OUTPUT_PATH

SEED = 42            # seed tetap agar pembagian data bisa diulang
RASIO_LATIH = 0.8
MAX_ITER = 100
GRID_REGPARAM = [0.001, 0.01, 0.1]

# Semua atribut numerik KECUALI PM2.5 (acuan label). Sama dengan fitur di 04_eksperimen_skala.py,
# ditambah arah angin (wd) sebagai fitur kategorikal.
FITUR_NUMERIK = ["PM10", "SO2", "NO2", "CO", "O3", "TEMP", "PRES", "DEWP", "RAIN", "WSPM", "hour", "month"]
NAMA_KELAS = {0.0: "Baik", 1.0: "Sedang", 2.0: "Tidak Sehat", 3.0: "Sangat Tidak Sehat", 4.0: "Berbahaya"}


def bangun_fitur():
    """Tahap persiapan fitur, dipakai bersama oleh model biner dan multikelas."""
    return [
        StringIndexer(inputCol="wd", outputCol="wd_idx", handleInvalid="keep"),
        OneHotEncoder(inputCols=["wd_idx"], outputCols=["wd_vec"]),
        VectorAssembler(inputCols=FITUR_NUMERIK + ["wd_vec"], outputCol="fitur_mentah"),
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


def metrik_multikelas(pred, kolom_label):
    """accuracy, precision, recall, F1 (rata-rata berbobot) dari DataFrame prediksi."""
    hasil = {}
    for nama, metrik in [("accuracy", "accuracy"), ("precision", "weightedPrecision"),
                         ("recall", "weightedRecall"), ("f1", "f1")]:
        hasil[nama] = MulticlassClassificationEvaluator(
            labelCol=kolom_label, predictionCol="prediction", metricName=metrik
        ).evaluate(pred)
    return hasil


def confusion_matrix(pred, kolom_label, spark, tulis_ke):
    """Cetak dan simpan confusion matrix (baris = kelas sebenarnya, kolom = prediksi)."""
    cm = (
        pred.groupBy(F.col(kolom_label).alias("sebenarnya"), F.col("prediction").alias("prediksi"))
        .count()
        .orderBy("sebenarnya", "prediksi")
    )
    cm.show(50, truncate=False)
    tabel = cm.groupBy("sebenarnya").pivot("prediksi").sum("count").na.fill(0).orderBy("sebenarnya")
    tabel.show(truncate=False)
    tabel.coalesce(1).write.mode("overwrite").option("header", True).csv(tulis_ke)


def main():
    pakai_imputasi = len(sys.argv) > 1 and sys.argv[1] == "imputed"
    path_data = CLEAN_PATH.rstrip("/") + ("_imputed" if pakai_imputasi else "")
    out = f"{OUTPUT_PATH}/evaluasi_model" + ("_imputed" if pakai_imputasi else "")

    spark = get_spark("03-Train-LinearSVC")
    spark.sparkContext.setLogLevel("WARN")

    print(f"\nMembaca data bersih dari {path_data}")
    df = spark.read.parquet(path_data).select(
        *FITUR_NUMERIK, "wd", F.col("label").cast("double").alias("label"),
        F.col("label_multikelas").cast("double").alias("label_multikelas"),
    )
    print(f"Jumlah baris: {df.count():,}")
    assert "PM2.5" not in FITUR_NUMERIK, "PM2.5 tidak boleh menjadi fitur (kebocoran label)"
    print("Fitur numerik :", FITUR_NUMERIK, "+ wd (one-hot)")

    latih, uji = df.randomSplit([RASIO_LATIH, 1 - RASIO_LATIH], seed=SEED)
    latih, uji = latih.cache(), uji.cache()
    print(f"Data latih: {latih.count():,} | data uji: {uji.count():,} (seed {SEED})")

    baris_metrik = []

    # Model A: LinearSVC biner
    print("\n===== MODEL A: LinearSVC biner (Baik/Sedang vs Tidak Sehat ke atas) =====")
    svc = LinearSVC(featuresCol="fitur", labelCol="label", maxIter=MAX_ITER, standardization=False)
    pipa = Pipeline(stages=bangun_fitur() + [svc])
    grid = ParamGridBuilder().addGrid(svc.regParam, GRID_REGPARAM).build()
    tvs = TrainValidationSplit(
        estimator=pipa, estimatorParamMaps=grid, seed=SEED, trainRatio=0.8,
        evaluator=MulticlassClassificationEvaluator(labelCol="label", metricName="f1"),
    )
    mulai = time.perf_counter()
    model_tvs = tvs.fit(latih)
    waktu_tuning = time.perf_counter() - mulai

    print("Hasil tuning regParam (F1 validasi):")
    for p, skor in zip(grid, model_tvs.validationMetrics):
        print(f"  regParam={p[svc.regParam]:<6} F1={skor:.4f}")
    terbaik = model_tvs.bestModel
    reg_terbaik = terbaik.stages[-1].getRegParam()
    print(f"regParam terbaik: {reg_terbaik} (waktu tuning {waktu_tuning:.1f} dtk)")

    # Latih ulang dengan regParam terbaik agar waktu latih satu model terukur
    pipa_akhir = Pipeline(stages=bangun_fitur() + [
        LinearSVC(featuresCol="fitur", labelCol="label", maxIter=MAX_ITER,
                  regParam=reg_terbaik, standardization=False)])
    mulai = time.perf_counter()
    model_a = pipa_akhir.fit(latih)
    waktu_a = time.perf_counter() - mulai
    pred_a = model_a.transform(uji).cache()

    m = metrik_multikelas(pred_a, "label")
    auc = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC").evaluate(pred_a)
    prec1 = MulticlassClassificationEvaluator(labelCol="label", metricName="precisionByLabel", metricLabel=1.0).evaluate(pred_a)
    rec1 = MulticlassClassificationEvaluator(labelCol="label", metricName="recallByLabel", metricLabel=1.0).evaluate(pred_a)
    f1_1 = MulticlassClassificationEvaluator(labelCol="label", metricName="fMeasureByLabel", metricLabel=1.0).evaluate(pred_a)
    print(f"\nMetrik data uji (biner): accuracy={m['accuracy']:.4f} precision={m['precision']:.4f} "
          f"recall={m['recall']:.4f} F1={m['f1']:.4f} AUC={auc:.4f} | waktu latih {waktu_a:.1f} dtk")
    print(f"Kelas positif (Tidak Sehat ke atas): precision={prec1:.4f} recall={rec1:.4f} F1={f1_1:.4f}")
    print("\nConfusion matrix biner:")
    confusion_matrix(pred_a, "label", spark, f"{out}/confusion_biner")
    baris_metrik.append(Row(model="biner", accuracy=m["accuracy"], precision_berbobot=m["precision"],
                            recall_berbobot=m["recall"], f1_berbobot=m["f1"], auc=auc,
                            precision_positif=prec1, recall_positif=rec1, f1_positif=f1_1,
                            regParam=float(reg_terbaik), waktu_latih_detik=waktu_a,
                            baris_latih=latih.count(), baris_uji=uji.count()))

    # Model B: OneVsRest untuk 5 kategori
    print("\n===== MODEL B: LinearSVC + OneVsRest (5 kategori) =====")
    latih_b = tambah_bobot_kelas(latih, "label_multikelas")
    ovr = OneVsRest(
        classifier=LinearSVC(featuresCol="fitur", maxIter=MAX_ITER, regParam=reg_terbaik, standardization=False),
        labelCol="label_multikelas", featuresCol="fitur", weightCol="bobot",
    )
    pipa_b = Pipeline(stages=bangun_fitur() + [ovr])
    mulai = time.perf_counter()
    model_b = pipa_b.fit(latih_b)
    waktu_b = time.perf_counter() - mulai
    pred_b = model_b.transform(uji).cache()

    mb = metrik_multikelas(pred_b, "label_multikelas")
    print(f"Metrik data uji (5 kelas): accuracy={mb['accuracy']:.4f} precision={mb['precision']:.4f} "
          f"recall={mb['recall']:.4f} F1={mb['f1']:.4f} | waktu latih {waktu_b:.1f} dtk")
    print("\nPrecision, recall, F1 per kelas:")
    for kelas, nama in NAMA_KELAS.items():
        p, r, f = (MulticlassClassificationEvaluator(labelCol="label_multikelas", metricName=n, metricLabel=kelas).evaluate(pred_b)
                   for n in ("precisionByLabel", "recallByLabel", "fMeasureByLabel"))
        print(f"  {kelas:.0f} {nama:<19} precision={p:.4f} recall={r:.4f} F1={f:.4f}")
    print("\nConfusion matrix 5 kelas:")
    confusion_matrix(pred_b, "label_multikelas", spark, f"{out}/confusion_multikelas")
    baris_metrik.append(Row(model="multikelas_ovr", accuracy=mb["accuracy"], precision_berbobot=mb["precision"],
                            recall_berbobot=mb["recall"], f1_berbobot=mb["f1"], auc=None,
                            precision_positif=None, recall_positif=None, f1_positif=None,
                            regParam=float(reg_terbaik), waktu_latih_detik=waktu_b,
                            baris_latih=latih.count(), baris_uji=uji.count()))

    spark.createDataFrame(baris_metrik).coalesce(1).write.mode("overwrite").option("header", True).csv(f"{out}/metrik")
    print(f"\nHasil disimpan ke {out}")
    spark.stop()


if __name__ == "__main__":
    main()
