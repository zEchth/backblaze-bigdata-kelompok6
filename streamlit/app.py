import streamlit as st
import clickhouse_connect
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import Row

from pyspark.ml.classification import RandomForestClassificationModel
from pyspark.ml.feature import StringIndexerModel
from pyspark.ml.feature import VectorAssembler

from pyspark.sql.functions import col

# =====================================================
# PAGE CONFIG
# =====================================================

st.set_page_config(
    page_title="Backblaze HDD Prediction",
    page_icon="💽",
    layout="wide"
)

# =====================================================
# CONNECT CLICKHOUSE
# =====================================================

client = clickhouse_connect.get_client(
    host="localhost",
    port=8123,
    username="admin",
    password="admin123",
    database="backblaze"
)

spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("Backblaze Streamlit")
    .getOrCreate()
)

rf_model = RandomForestClassificationModel.load(
    "../models/random_forest"
)

indexer_model = StringIndexerModel.load(
    "../models/string_indexer"
)

# =====================================================
# SIDEBAR
# =====================================================

st.sidebar.title("Backblaze HDD Prediction")

menu = st.sidebar.radio(
    "Menu",
    [
        "Dashboard",
        "Prediction",
        "About"
    ]
)

# =====================================================
# DASHBOARD
# =====================================================

if menu == "Dashboard":

    st.title("Backblaze HDD Prediction Dashboard")

    total_prediction = client.query_df("""
        SELECT COUNT(*) total
        FROM prediction_result
    """)

    total_failure = client.query_df("""
        SELECT COUNT(*) total
        FROM prediction_result
        WHERE prediction = 1
    """)

    avg_probability = client.query_df("""
        SELECT AVG(probability) avg_probability
        FROM prediction_result
    """)

    col1,col2,col3 = st.columns(3)

    with col1:

        st.metric(
            "Total HDD",
            f"{int(total_prediction.iloc[0,0]):,}"
        )

    with col2:

        st.metric(
            "Predicted Failure",
            f"{int(total_failure.iloc[0,0]):,}"
        )

    with col3:

        st.metric(
            "Average Probability",
            f"{avg_probability.iloc[0,0]:.3f}"
        )

    st.divider()

    st.subheader("Top 20 Risk Drives")

    risk = client.query_df("""
        SELECT

        serial_number,
        model,
        probability,
        temperature,
        disk_age_days,
        pending_sector,
        reallocated_sector

        FROM prediction_result

        ORDER BY probability DESC

        LIMIT 20
    """)

    st.dataframe(
        risk,
        use_container_width=True
    )
    
elif menu == "Prediction":

    st.title("Single HDD Prediction")

    model_name = st.text_input(
        "Model HDD",
        value="ST12000NM0007"
    )

    capacity_bytes = st.number_input(
        "Capacity (Bytes)",
        value=12000000000000
    )

    disk_age_days = st.number_input(
        "Disk Age (Days)",
        value=1000
    )

    temperature = st.number_input(
        "Temperature",
        value=35
    )

    reallocated_sector = st.number_input(
        "Reallocated Sector",
        value=0
    )

    pending_sector = st.number_input(
        "Pending Sector",
        value=0
    )

    uncorrectable_sector = st.number_input(
        "Uncorrectable Sector",
        value=0
    )

    crc_error = st.number_input(
        "CRC Error",
        value=0
    )

    smart_196_available = st.selectbox(
        "SMART 196 Available",
        [0,1]
    )

    smart_240_available = st.selectbox(
        "SMART 240 Available",
        [0,1]
    )

    if st.button("Predict"):

        # ==========================================
        # Feature Engineering
        # ==========================================

        is_old_disk = 1 if disk_age_days > 1095 else 0

        high_temperature = 1 if temperature >= 50 else 0

        # ==========================================
        # Encode Model
        # ==========================================

        model_df = spark.createDataFrame([
            Row(model=model_name)
        ])
        model_df = indexer_model.transform(model_df)
        model_index = model_df.collect()[0]["model_index"]

        # ==========================================
        # Create Spark DataFrame
        # ==========================================

        input_df = spark.createDataFrame([(
            float(model_index),
            float(capacity_bytes),
            float(disk_age_days),
            float(temperature),
            float(reallocated_sector),
            float(pending_sector),
            float(uncorrectable_sector),
            float(crc_error),
            float(smart_196_available),
            float(smart_240_available),
            float(is_old_disk),
            float(high_temperature)
        )], [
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
        ])

        # ==========================================
        # Vector Assembler
        # ==========================================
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
            outputCol="features"
        )

        input_df = assembler.transform(input_df)

        # ==========================================
        # Prediction
        # ==========================================

        prediction = rf_model.transform(input_df)

        row = prediction.select(
            "prediction",
            "probability"
        ).collect()[0]

        pred = int(row["prediction"])

        probability = float(row["probability"].toArray()[1])

        # ==========================================
        # Output
        # ==========================================

        st.divider()

        if pred == 1:

            st.error("⚠ HDD diprediksi mengalami Failure")

        else:

            st.success("✅ HDD diprediksi Normal")

        c1, c2 = st.columns(2)

        with c1:

            st.metric(
                "Prediction",
                "Failure" if pred == 1 else "Normal"
            )

        with c2:

            st.metric(
                "Failure Probability",
                f"{probability*100:.2f}%"
            )
            
        st.divider()
        st.subheader("Recommendation")
        if pred == 1:

            st.warning(
                """
                • Backup data segera.
                • Jadwalkan penggantian HDD.
                • Lakukan monitoring SMART secara berkala.
                """
            )

        else:
            st.info(
                """
                • HDD berada pada kondisi normal.
                • Tetap lakukan monitoring SMART secara berkala.
                """
            )
                
elif menu == "About":
    st.title("About")
    st.markdown("""
    ### Backblaze HDD Failure Prediction

    **Algorithm**
    - Random Forest

    **Dataset**
    - Backblaze SMART HDD

    **Framework**
    - Apache Spark MLlib

    **Database**
    - ClickHouse

    **Visualization**
    - Grafana & Streamlit
    """)