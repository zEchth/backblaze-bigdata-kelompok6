from confluent_kafka import Producer
import pandas as pd
import json
import os
import glob
import time

# =====================================================
# KAFKA CONFIG
# =====================================================

producer = Producer({
    "bootstrap.servers": "localhost:9092",
    "client.id": "backblaze-producer"
})

TOPIC = "smart_metrics"

# =====================================================
# DELIVERY REPORT
# =====================================================

def delivery_report(err, msg):

    if err is not None:
        print(f"Delivery failed: {err}")

# =====================================================
# PRODUCER STATE
# =====================================================

STATE_FILE = "producer_state.json"

if os.path.exists(STATE_FILE):

    with open(STATE_FILE, "r") as f:
        state = json.load(f)

    last_file = state.get("last_file", "")

else:

    last_file = ""

# =====================================================
# CSV DIRECTORY
# =====================================================
DATASET_PATH = "../dataset/processed"

files = sorted(
    glob.glob(os.path.join(DATASET_PATH, "*.csv"))
)

print(f"Total file : {len(files)}")

# =====================================================
# SEND FILES
# =====================================================

CHUNK_SIZE = 10000

for index, file in enumerate(files, start=1):

    filename = os.path.basename(file)

    # Skip file yang sudah pernah dikirim
    if last_file and filename <= last_file:
        print(f"Skip {filename}")
        continue

    print(f"[{index}/{len(files)}] {filename}")

    total = 0

    for chunk in pd.read_csv(file, chunksize=CHUNK_SIZE):

        for row in chunk.to_dict("records"):

            producer.produce(
                topic=TOPIC,
                value=json.dumps(row),
                callback=delivery_report
            )

        producer.flush()

        total += len(chunk)

        print(f"   {total:,} records sent")

        time.sleep(2)

    # Simpan file terakhir yang berhasil dikirim
    with open(STATE_FILE, "w") as f:

        json.dump({
            "last_file": filename
        }, f)

    last_file = filename

print()
print("===================================")
print("All new files sent to Kafka")
print("===================================")