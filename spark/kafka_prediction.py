from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

from pyspark.sql.functions import udf
from pyspark.sql.types import DoubleType

from pyspark.ml.feature import (
    StringIndexerModel,
    VectorAssembler
)

from pyspark.ml.classification import (
    RandomForestClassificationModel
)

spark = (
    SparkSession.builder
    .appName("Kafka HDD Prediction")

    # .config(
    #     "spark.jars.packages",
    #     "org.apache.spark:spark-sql-kafka-0-10_2.12:3.0.0"
    # )

    .getOrCreate()
)

jdbc_url = "jdbc:clickhouse://clickhouse:8123/backblaze"

properties = {
    "driver": "com.clickhouse.jdbc.ClickHouseDriver",
    "user": "admin",
    "password": "admin123"
}

spark.sparkContext.setLogLevel("WARN")

# LOAD MODEL
# =====================================================

rf_model = RandomForestClassificationModel.load(
    "/opt/project/models/random_forest"
)

indexer = StringIndexerModel.load(
    "/opt/project/models/string_indexer"
)

schema = StructType([

    StructField("date", StringType()),
    StructField("serial_number", StringType()),
    StructField("model", StringType()),
    StructField("capacity_bytes", LongType()),
    StructField("failure", IntegerType()),
    StructField("datacenter", StringType()),
    StructField("cluster_id", StringType()),
    StructField("vault_id", StringType()),
    StructField("pod_id", StringType()),
    StructField("pod_slot_num", IntegerType()),
    StructField("is_legacy_format", StringType()),
    StructField("smart_5_raw", LongType()),
    StructField("smart_9_raw", LongType()),
    StructField("smart_192_raw", LongType()),
    StructField("smart_193_raw", LongType()),
    StructField("smart_194_raw", LongType()),
    StructField("smart_196_raw", LongType()),
    StructField("smart_197_raw", LongType()),
    StructField("smart_198_raw", LongType()),
    StructField("smart_199_raw", LongType()),
    StructField("smart_240_raw", LongType())

])

stream = (
    spark
    .readStream
    .format("kafka")
    .option("kafka.bootstrap.servers","kafka:29092")
    .option("subscribe","smart_metrics")
    .option("startingOffsets","latest")
    .load()
)

df = (
    stream
    .selectExpr("CAST(value AS STRING)")
    .select(
        from_json(
            col("value"),
            schema
        ).alias("data")
    )
    .select("data.*")
)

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

def write_clickhouse(batch_df, batch_id):

    if batch_df.head(1) == []:
        return

    print("="*60)
    print(f"Batch {batch_id}")

    # =====================================================
    # CAST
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
        batch_df = batch_df.withColumn(
            c,
            col(c).cast(LongType())
        )

    batch_df = batch_df.withColumn(
        "failure",
        col("failure").cast(IntegerType())
    )
    
    print("1. Cast selesai")

    # =====================================================
    # MISSING VALUE
    # =====================================================

    batch_df = batch_df.fillna(
        -1,
        subset=["pod_slot_num"]
    )

    batch_df = batch_df.fillna(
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

    batch_df = batch_df.fillna(
        30,
        subset=["smart_194_raw"]
    )

    # =====================================================
    # FEATURE ENGINEERING
    # =====================================================
    batch_df = batch_df.withColumn(
        "disk_age_days",
        col("smart_9_raw")
    )

    batch_df = batch_df.withColumn(
        "temperature",
        col("smart_194_raw")
    )

    batch_df = batch_df.withColumn(
        "reallocated_sector",
        col("smart_5_raw")
    )

    batch_df = batch_df.withColumn(
        "pending_sector",
        col("smart_197_raw")
    )

    batch_df = batch_df.withColumn(
        "uncorrectable_sector",
        col("smart_198_raw")
    )

    batch_df = batch_df.withColumn(
        "crc_error",
        col("smart_199_raw")
    )

    batch_df = batch_df.withColumn(
        "smart_196_available",
        when(col("smart_196_raw").isNull(),0).otherwise(1)
    )

    batch_df = batch_df.withColumn(
        "smart_240_available",
        when(col("smart_240_raw").isNull(),0).otherwise(1)
    )

    batch_df = batch_df.withColumn(
        "is_old_disk",
        when(col("disk_age_days")>1095,1).otherwise(0)
    )

    batch_df = batch_df.withColumn(
        "high_temperature",
        when(col("temperature")>=50,1).otherwise(0)
    )
    print("2. Feature Engineering selesai")

    # =====================================================
    # MODEL
    # =====================================================
    batch_df = indexer.transform(batch_df)
    assembler = VectorAssembler(

        inputCols=[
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
        ],
        outputCol="features",
        handleInvalid="keep"
    )

    batch_df = assembler.transform(batch_df)
    prediction = rf_model.transform(batch_df)

    result = prediction.withColumn(
        "probability",
        udf(
            lambda v: float(v.toArray()[1]),
            DoubleType()
        )("probability")

    ).select(

        "date",
        "serial_number",
        "model",
        "disk_age_days",
        "temperature",
        "reallocated_sector",
        "pending_sector",
        "uncorrectable_sector",
        "crc_error",
        "capacity_bytes",
        "smart_196_available",
        "smart_240_available",
        "is_old_disk",
        "high_temperature",

        col("failure").alias("actual_failure"),
        col("prediction").cast("int"),
        "probability"

    )

    print("Rows :", result.count())

    result.show(5, False)

    result.write.jdbc(
        url=jdbc_url,
        table="prediction_result",
        mode="append",
        properties=properties

    )

query = (
    df.writeStream
    .foreachBatch(write_clickhouse)
    .option(
        "checkpointLocation",
        "/tmp/checkpoint_prediction"
    )
    .start()
)

query.awaitTermination()