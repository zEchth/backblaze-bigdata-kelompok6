from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when
from pyspark.sql.types import LongType, IntegerType

# =====================================================
# Spark Session
# =====================================================

spark = (
    SparkSession.builder
    .appName("Backblaze Cleaning")
    .getOrCreate()
)

# =====================================================
# Read ClickHouse
# =====================================================

jdbc_url = "jdbc:clickhouse://clickhouse:8123/backblaze"

properties = {
    "driver": "com.clickhouse.jdbc.ClickHouseDriver",
    "user": "admin",
    "password": "admin123"
}

df = spark.read.jdbc(
    url=jdbc_url,
    table="smart_metrics",
    properties=properties
)

print("=" * 70)
print("JUMLAH DATA")
print("=" * 70)

print(df.count())

print("=" * 70)
print("SCHEMA")
print("=" * 70)

df.printSchema()

# =====================================================
# CAST DATA TYPE
# =====================================================

long_columns = [
    "capacity_bytes",
    "pod_slot_num",
    "smart_5_raw",
    "smart_9_raw",
    "smart_192_raw",
    "smart_193_raw",
    "smart_194_raw",
    "smart_196_raw",
    "smart_197_raw",
    "smart_198_raw",
    "smart_199_raw",
    "smart_240_raw"
]

for c in long_columns:
    df = df.withColumn(c, col(c).cast(LongType()))

df = df.withColumn(
    "failure",
    col("failure").cast(IntegerType())
)

# =====================================================
# HANDLE MISSING VALUE
# =====================================================

# pod_slot_num hanya metadata
df = df.fillna(
    -1,
    subset=["pod_slot_num"]
)

# SMART yang aman diisi 0
df = df.fillna(
    0,
    subset=[
        "smart_5_raw",
        "smart_9_raw",
        "smart_192_raw",
        "smart_193_raw",
        "smart_197_raw",
        "smart_198_raw",
        "smart_199_raw"
    ]
)

# SMART 194 (Temperature)
median194 = df.approxQuantile("smart_194_raw", [0.5], 0.01)

if median194:
    df = df.fillna(
        median194[0],
        subset=["smart_194_raw"]
    )
# smart_196_raw dan smart_240_raw
# sengaja dibiarkan NULL
# akan ditangani pada Feature Engineering

# =====================================================
# VALIDASI
# =====================================================

print("=" * 70)
print("MISSING VALUE SETELAH CLEANING")
print("=" * 70)

df.select([
    count(
        when(col(c).isNull(), c)
    ).alias(c)
    for c in df.columns
]).show(vertical=True)

# =====================================================
# HANDLE OPTIONAL SMART ATTRIBUTE
# =====================================================

df = df.withColumn(
    "smart_196_available",
    when(col("smart_196_raw").isNull(), 0).otherwise(1)
)

df = df.withColumn(
    "smart_240_available",
    when(col("smart_240_raw").isNull(), 0).otherwise(1)
)

# =====================================================
# FEATURE ENGINEERING
# =====================================================

df = df.withColumn(
    "disk_age_days",
    col("smart_9_raw")
)

df = df.withColumn(
    "temperature",
    col("smart_194_raw")
)

df = df.withColumn(
    "reallocated_sector",
    col("smart_5_raw")
)

df = df.withColumn(
    "pending_sector",
    col("smart_197_raw")
)

df = df.withColumn(
    "uncorrectable_sector",
    col("smart_198_raw")
)

df = df.withColumn(
    "crc_error",
    col("smart_199_raw")
)

df = df.withColumn(
    "is_old_disk",
    when(col("disk_age_days") > 1095, 1).otherwise(0)
)

df = df.withColumn(
    "high_temperature",
    when(col("temperature") >= 50, 1).otherwise(0)
)

print("=" * 70)
print("FEATURE ENGINEERING")
print("=" * 70)

df.select(
    "serial_number",
    "model",
    "failure",
    "disk_age_days",
    "temperature",
    "reallocated_sector",
    "pending_sector",
    "uncorrectable_sector",
    "crc_error",
    "smart_196_available",
    "smart_240_available",
    "is_old_disk",
    "high_temperature"
).show(10, truncate=False)


# =====================================================
# MODELING
# =====================================================

from pyspark.ml.feature import StringIndexer
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import (
    BinaryClassificationEvaluator,
    MulticlassClassificationEvaluator
)
from pyspark.sql.functions import col, when
from pyspark.ml.classification import RandomForestClassificationModel

print("=" * 70)
print("MODELING")
print("=" * 70)

# =====================================================
# Encode Model HDD
# =====================================================

indexer = StringIndexer(
    inputCol="model",
    outputCol="model_index",
    handleInvalid="keep"
)

df = indexer.fit(df).transform(df)

# =====================================================
# Feature Selection
# =====================================================

feature_columns = [
    "model_index",
    "capacity_bytes",
    "disk_age_days",
    "temperature",
    "reallocated_sector",
    "pending_sector",
    "uncorrectable_sector",
    "crc_error",
    "smart_196_available",
    "smart_240_available",
    "is_old_disk",
    "high_temperature"
]

assembler = VectorAssembler(
    inputCols=feature_columns,
    outputCol="features"
)

dataset = assembler.transform(df)

dataset = dataset.select(
    "features",
    col("failure").alias("label")
)

print("=" * 70)
print("DATASET")
print("=" * 70)

print("Jumlah Data :", dataset.count())

dataset.show(5, truncate=False)

# =====================================================
# CLASS IMBALANCE
# =====================================================

num_neg = dataset.filter(col("label") == 0).count()
num_pos = dataset.filter(col("label") == 1).count()

print("=" * 70)
print("CLASS DISTRIBUTION")
print("=" * 70)

print("Failure = 0 :", num_neg)
print("Failure = 1 :", num_pos)

balance_ratio = num_neg / float(num_pos)

dataset = dataset.withColumn(
    "classWeight",
    when(col("label") == 1, balance_ratio).otherwise(1.0)
)

# dataset = dataset.repartition(8)
# print("Partitions :", dataset.rdd.getNumPartitions())

# =====================================================
# TRAIN TEST SPLIT
# =====================================================

train_df, test_df = dataset.randomSplit(
    [0.8, 0.2],
    seed=42
)

print("=" * 70)
print("TRAIN TEST SPLIT")
print("=" * 70)

print("Train :", train_df.count())
print("Test  :", test_df.count())

# =====================================================
# RANDOM FOREST
# =====================================================

rf = RandomForestClassifier(
    labelCol="label",
    featuresCol="features",
    weightCol="classWeight",
    numTrees=20,
    maxDepth=8,
    maxBins=128,
    seed=42
)

model = rf.fit(train_df)

import shutil
import os

model_path = "/opt/project/models/random_forest"

if os.path.exists(model_path):
    shutil.rmtree(model_path)

model.save(model_path)

print("Model berhasil disimpan.")

prediction = model.transform(test_df)

# Dipakai ketika sudah di training
# model = RandomForestClassificationModel.load(
#     "/opt/project/models/random_forest"
# )
# prediction = model.transform(test_df)

# =====================================================
# PREDICTION
# =====================================================
print("=" * 70)
print("HASIL PREDIKSI")
print("=" * 70)

prediction.select(
    "label",
    "prediction",
    "probability"
).show(20, truncate=False)

# =====================================================
# CONFUSION MATRIX
# =====================================================
print("=" * 70)
print("CONFUSION MATRIX")
print("=" * 70)

prediction.groupBy(
    "label",
    "prediction"
).count().orderBy(
    "label",
    "prediction"
).show()

# =====================================================
# EVALUATION
# =====================================================
accuracy = MulticlassClassificationEvaluator(
    labelCol="label",
    predictionCol="prediction",
    metricName="accuracy"
).evaluate(prediction)

precision = MulticlassClassificationEvaluator(
    labelCol="label",
    predictionCol="prediction",
    metricName="weightedPrecision"
).evaluate(prediction)

recall = MulticlassClassificationEvaluator(
    labelCol="label",
    predictionCol="prediction",
    metricName="weightedRecall"
).evaluate(prediction)

f1 = MulticlassClassificationEvaluator(
    labelCol="label",
    predictionCol="prediction",
    metricName="f1"
).evaluate(prediction)

auc = BinaryClassificationEvaluator(
    labelCol="label",
    rawPredictionCol="rawPrediction",
    metricName="areaUnderROC"
).evaluate(prediction)

print("=" * 70)
print("MODEL EVALUATION")
print("=" * 70)

print("Accuracy  :", round(accuracy,4))
print("Precision :", round(precision,4))
print("Recall    :", round(recall,4))
print("F1 Score  :", round(f1,4))
print("ROC AUC   :", round(auc,4))

# =====================================================
# FEATURE IMPORTANCE
# =====================================================
print("=" * 70)
print("FEATURE IMPORTANCE")
print("=" * 70)

for feature, importance in zip(
    feature_columns,
    model.featureImportances
):
    print("{:<30} {:.6f}".format(feature, importance))
