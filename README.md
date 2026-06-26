# Real-Time Hard Drive Failure Prediction

Proyek ini melakukan prediksi kondisi hard drive secara **real-time** menggunakan:

- Apache Kafka
- Apache Spark Streaming
- ClickHouse
- Streamlit
- Docker

---

# Arsitektur

```
Producer
    │
    ▼
Apache Kafka
    │
    ▼
Spark Streaming
    │
    ▼
ClickHouse
    │
    ▼
Streamlit Dashboard
```

---

# Prasyarat

Pastikan seluruh container telah berjalan.

```bash
docker compose up -d
```

Cek status container:

```bash
docker ps
```

---

# Menjalankan Dashboard Streamlit

Aktifkan virtual environment:

```bash
venv38\Scripts\activate
```

Jalankan dashboard:

```bash
streamlit run app.py
```

---

# Membersihkan Data ClickHouse

Masuk ke ClickHouse:

```bash
docker exec -it clickhouse clickhouse-client \
-u admin \
--password admin123
```

Kosongkan tabel hasil prediksi:

```sql
TRUNCATE TABLE prediction_result;
```

---

# Membersihkan Checkpoint Spark

Masuk ke Spark Master:

```bash
docker exec -it spark-master bash
```

Hapus checkpoint sebelumnya:

```bash
rm -rf /tmp/checkpoint_prediction
```

---

# Mengecek Topic Kafka

```bash
kafka-topics \
--bootstrap-server localhost:9092 \
--list
```

Pastikan topic berikut tersedia:

```
smart_metrics
```

---

# Menjalankan Sistem

## Terminal 1 — Spark Streaming

Masuk ke container Spark:

```bash
docker exec -it spark-master bash
```

Jalankan Spark Streaming:

```bash
/spark/bin/spark-submit \
--master spark://spark-master:7077 \
--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.0.0 \
--jars /opt/project/jars/clickhouse-jdbc-0.6.0-all.jar \
/opt/project/spark/kafka_prediction.py
```

---

## Terminal 2 — Producer Kafka

Jalankan producer:

```bash
python producer.py
```

Producer akan mengirim data secara real-time ke Kafka.

---

## Terminal 3 — Kafka Consumer

Masuk ke container Kafka:

```bash
docker exec -it kafka bash
```

Lihat data yang masuk ke topic:

```bash
kafka-console-consumer \
--bootstrap-server localhost:9092 \
--topic smart_metrics
```

---

## Terminal 4 — Monitoring ClickHouse

Masuk ke ClickHouse:

```bash
docker exec -it clickhouse clickhouse-client \
-u admin \
--password admin123
```

Cek jumlah data hasil prediksi:

```sql
SELECT COUNT(*)
FROM prediction_result;
```

Apabila jumlah data terus bertambah, berarti proses streaming berjalan dengan baik.

---

# Urutan Menjalankan Sistem

1. Jalankan seluruh container Docker.
2. Buka Dashboard Streamlit.
3. Kosongkan tabel `prediction_result`.
4. Hapus checkpoint Spark.
5. Jalankan Spark Streaming.
6. Jalankan Kafka Producer.
7. (Opsional) Pantau data Kafka menggunakan Kafka Consumer.
8. Pantau hasil prediksi di ClickHouse atau melalui Dashboard Streamlit.

---

# Komponen

| Komponen | Fungsi |
|----------|--------|
| Producer | Mengirim data SMART ke Kafka |
| Kafka | Message broker untuk streaming data |
| Spark Streaming | Mengonsumsi data Kafka dan melakukan prediksi |
| ClickHouse | Menyimpan hasil prediksi |
| Streamlit | Dashboard visualisasi hasil prediksi |

---

# Verifikasi

Sistem dianggap berjalan dengan benar apabila:

- ✅ Producer berhasil mengirim data ke Kafka.
- ✅ Kafka Consumer menerima data.
- ✅ Spark Streaming memproses data tanpa error.
- ✅ Jumlah data pada tabel `prediction_result` terus bertambah.
- ✅ Dashboard Streamlit menampilkan hasil prediksi terbaru.
