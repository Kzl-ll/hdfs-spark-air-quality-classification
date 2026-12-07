"""Linear SVC pada data AQI per jam dan per hari, lalu dibandingkan (revisi dosen).

Untuk setiap dataset (clean_aqi_jam dan clean_aqi_hari, dibuat oleh 05_label_aqi.py):
  - Fitur: SO2, NO2, CO, O3, cuaca, bulan, arah angin (dan jam, hanya data per jam).
    PM2.5 dan PM10 TIDAK dipakai sebagai fitur karena keduanya menentukan label AQI.
  - Pembagian 80% latih dan 20% uji, seed tetap, aturan yang sama di kedua dataset.
  - Model biner  : AQI <= 100 (0) lawan AQI > 100 (1), tuning regParam dengan TrainValidationSplit.
  - Model 6 kelas: LinearSVC + OneVsRest dengan bobot kelas.
  - Evaluasi: accuracy, precision, recall, F1, AUC (biner), confusion matrix, waktu latih.

Jalankan : bash scripts/04_run_spark_read.sh 06_train_aqi_banding.py
Hasil    : OUTPUT_PATH/evaluasi_aqi/{metrik, confusion_<dataset>_<model>} (CSV)
"""
import time

from pyspark.ml import Pipeline
from pyspark.ml.classification import LinearSVC, OneVsRest
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
from pyspark.ml.tuning import ParamGridBuilder, TrainValidationSplit
from pyspark.sql import Row
from pyspark.sql import functions as F

from aqi_cn import NAMA_KELAS
from config import get_spark, HDFS_BASE, OUTPUT_PATH
from ml_utils import bangun_fitur, confusion_matrix, evaluasi, metrik_berbobot, tambah_bobot_kelas

SEED = 42
RASIO_LATIH = 0.8
MAX_ITER = 100
GRID_REGPARAM = [0.001, 0.01, 0.1]
OUT = f"{OUTPUT_PATH}/evaluasi_aqi"

FITUR_HARI = ["SO2", "NO2", "CO", "O3", "TEMP", "PRES", "DEWP", "RAIN", "WSPM", "month"]
DATASET = {                       # nama -> (jalur Parquet, fitur numerik)
    "jam": (f"{HDFS_BASE}/clean_aqi_jam", FITUR_HARI + ["hour"]),
    "hari": (f"{HDFS_BASE}/clean_aqi_hari", FITUR_HARI),
}


def eksperimen(spark, nama, path, fitur_numerik):
    """Melatih model biner dan 6 kelas pada satu dataset, mengembalikan baris metrik."""
    assert "PM2.5" not in fitur_numerik and "PM10" not in fitur_numerik, "PM2.5 dan PM10 menentukan label"
    print(f"\n################ DATASET PER {nama.upper()} ################")
    df = spark.read.parquet(path).select(
        *fitur_numerik, "wd",
        F.col("label_aqi_biner").cast("double").alias("label"),
        F.col("label_aqi6").cast("double").alias("label_multikelas"),
    )
    print(f"Jumlah baris: {df.count():,} | fitur numerik: {fitur_numerik} + wd (one-hot)")

    latih, uji = df.randomSplit([RASIO_LATIH, 1 - RASIO_LATIH], seed=SEED)
    latih, uji = latih.cache(), uji.cache()
    n_latih, n_uji = latih.count(), uji.count()
    print(f"Data latih: {n_latih:,} | data uji: {n_uji:,} (seed {SEED})")
    hasil = []

    # ----- Model biner -----
    print(f"\n===== [{nama}] LinearSVC biner (AQI <= 100 vs AQI > 100) =====")
    svc = LinearSVC(featuresCol="fitur", labelCol="label", maxIter=MAX_ITER, standardization=False)
    grid = ParamGridBuilder().addGrid(svc.regParam, GRID_REGPARAM).build()
    tvs = TrainValidationSplit(
        estimator=Pipeline(stages=bangun_fitur(fitur_numerik) + [svc]), estimatorParamMaps=grid,
        seed=SEED, trainRatio=0.8,
        evaluator=MulticlassClassificationEvaluator(labelCol="label", metricName="f1"),
    )
    mulai = time.perf_counter()
    model_tvs = tvs.fit(latih)
    waktu_tuning = time.perf_counter() - mulai
    for p, skor in zip(grid, model_tvs.validationMetrics):
        print(f"  regParam={p[svc.regParam]:<6} F1 validasi={skor:.4f}")
    reg = model_tvs.bestModel.stages[-1].getRegParam()
    print(f"regParam terbaik: {reg} (waktu tuning {waktu_tuning:.1f} dtk)")

    mulai = time.perf_counter()
    model_a = Pipeline(stages=bangun_fitur(fitur_numerik) + [
        LinearSVC(featuresCol="fitur", labelCol="label", maxIter=MAX_ITER, regParam=reg, standardization=False)
    ]).fit(latih)
    waktu_a = time.perf_counter() - mulai
    pred_a = model_a.transform(uji).cache()

    m = metrik_berbobot(pred_a, "label")
    auc = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC").evaluate(pred_a)
    prec1 = evaluasi(pred_a, "label", "precisionByLabel", metricLabel=1.0)
    rec1 = evaluasi(pred_a, "label", "recallByLabel", metricLabel=1.0)
    f1_1 = evaluasi(pred_a, "label", "fMeasureByLabel", metricLabel=1.0)
    print(f"Data uji: accuracy={m['accuracy']:.4f} precision={m['precision']:.4f} recall={m['recall']:.4f} "
          f"F1={m['f1']:.4f} AUC={auc:.4f} | waktu latih {waktu_a:.1f} dtk")
    print(f"Kelas positif (AQI > 100): precision={prec1:.4f} recall={rec1:.4f} F1={f1_1:.4f}")
    confusion_matrix(pred_a, "label", f"{OUT}/confusion_{nama}_biner")
    hasil.append(Row(dataset=nama, model="biner", accuracy=m["accuracy"], precision_berbobot=m["precision"],
                     recall_berbobot=m["recall"], f1_berbobot=m["f1"], auc=auc, precision_positif=prec1,
                     recall_positif=rec1, f1_positif=f1_1, regParam=float(reg), waktu_latih_detik=waktu_a,
                     baris_latih=n_latih, baris_uji=n_uji))

    # ----- Model 6 kelas -----
    print(f"\n===== [{nama}] LinearSVC + OneVsRest (6 kategori AQI) =====")
    latih_b = tambah_bobot_kelas(latih, "label_multikelas")
    ovr = OneVsRest(
        classifier=LinearSVC(featuresCol="fitur", maxIter=MAX_ITER, regParam=reg, standardization=False),
        labelCol="label_multikelas", featuresCol="fitur", weightCol="bobot",
    )
    mulai = time.perf_counter()
    model_b = Pipeline(stages=bangun_fitur(fitur_numerik) + [ovr]).fit(latih_b)
    waktu_b = time.perf_counter() - mulai
    pred_b = model_b.transform(uji).cache()

    mb = metrik_berbobot(pred_b, "label_multikelas")
    print(f"Data uji: accuracy={mb['accuracy']:.4f} precision={mb['precision']:.4f} recall={mb['recall']:.4f} "
          f"F1={mb['f1']:.4f} | waktu latih {waktu_b:.1f} dtk")
    print("Precision, recall, F1 per kelas:")
    for kelas, teks in NAMA_KELAS.items():
        p, r, f = (evaluasi(pred_b, "label_multikelas", n, metricLabel=kelas)
                   for n in ("precisionByLabel", "recallByLabel", "fMeasureByLabel"))
        print(f"  {kelas:.0f} {teks:<22} precision={p:.4f} recall={r:.4f} F1={f:.4f}")
    confusion_matrix(pred_b, "label_multikelas", f"{OUT}/confusion_{nama}_multikelas")
    hasil.append(Row(dataset=nama, model="multikelas_ovr", accuracy=mb["accuracy"], precision_berbobot=mb["precision"],
                     recall_berbobot=mb["recall"], f1_berbobot=mb["f1"], auc=None, precision_positif=None,
                     recall_positif=None, f1_positif=None, regParam=float(reg), waktu_latih_detik=waktu_b,
                     baris_latih=n_latih, baris_uji=n_uji))
    return hasil


def main():
    spark = get_spark("06-Train-AQI-Banding")
    spark.sparkContext.setLogLevel("WARN")

    semua = []
    for nama, (path, fitur) in DATASET.items():
        semua += eksperimen(spark, nama, path, fitur)

    ringkasan = spark.createDataFrame(semua)
    print("\n################ PERBANDINGAN PER JAM VS PER HARI ################")
    ringkasan.select("dataset", "model", F.round("accuracy", 4).alias("accuracy"),
                     F.round("f1_berbobot", 4).alias("f1"), F.round("auc", 4).alias("auc"),
                     F.round("waktu_latih_detik", 1).alias("waktu_dtk"), "baris_latih", "baris_uji"
                     ).show(truncate=False)
    ringkasan.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{OUT}/metrik")
    print(f"Hasil disimpan ke {OUT}")
    spark.stop()


if __name__ == "__main__":
    main()
