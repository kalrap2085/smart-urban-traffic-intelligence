# 🚦 Smart Urban Traffic Intelligence System — Data Engineering Pipeline

**End-to-end data engineering pipeline for real-time traffic monitoring using YOLO, Kafka, HDFS, Spark, and Airflow — enabling automated ETL, vehicle detection, and traffic analytics from CCTV feeds.**

---

## 📘 Overview

This project demonstrates a **data engineering pipeline** that processes live CCTV video streams for traffic monitoring.
It performs **frame extraction, metadata streaming via Kafka, YOLO-based object detection using Spark**, and **data orchestration via Airflow**.
The pipeline stores raw and processed data in **HDFS**, **Delta Lake**, and **Postgres TimescaleDB** for time-series analytics.

---

## 🏗️ Architecture Components

| Component                      | Purpose                                            |
| ------------------------------ | -------------------------------------------------- |
| **OpenCV + YOLO**              | Extract and detect vehicles from CCTV video frames |
| **Kafka + Schema Registry**    | Stream metadata and frame paths asynchronously     |
| **HDFS**                       | Store large video frames and Delta Lake output     |
| **Spark Structured Streaming** | Perform YOLO enrichment and ETL                    |
| **Postgres (TimescaleDB)**     | Store enriched metadata for time-series analytics  |
| **Airflow**                    | Orchestrate daily transformation jobs              |
| **Docker Compose**             | Simplify multi-container environment setup         |

---

## ⚙️ Prerequisites

* Docker & Docker Compose
* Adequate disk space for HDFS and Delta storage
* Postgres (TimescaleDB extension installed)
* Python 3.x (for any manual script testing)

---

## 🚀 Step-by-Step Setup

### **Step 1: Run Docker Environment**

Start all required services (Kafka, Spark, Airflow, Hadoop):

```bash
docker compose --profile kafka --profile spark --profile airflow --profile hadoop up -d
```

---

### **Step 2: Create HDFS Directories**

If not created automatically, initialize HDFS folders and permissions:

```bash
docker exec -it namenode hdfs dfs -mkdir -p /user/spark
docker exec -it namenode hdfs dfs -mkdir -p /user/spark/output/frames
docker exec -it namenode hdfs dfs -mkdir -p /user/spark/checkpoints/delta_streaming
docker exec -it namenode hdfs dfs -mkdir -p /user/spark/clean_data/delta/enriched_metadata
docker exec -it namenode hdfs dfs -mkdir -p /user/spark/checkpoints/postgres
docker exec -it namenode hdfs dfs -mkdir -p /user/spark/badrecords/raw_metadata
docker exec -it namenode hdfs dfs -mkdir -p /user/spark/badrecords/enriched_metadata
docker exec -it namenode hdfs dfs -mkdir -p /user/spark/curated_data/parquet/peak_traffic
docker exec -it namenode hdfs dfs -mkdir -p /user/spark/curated_data/parquet/traffic_volume

docker exec -it namenode hdfs dfs -chmod -R 777 /user/spark/
docker exec -it namenode hdfs dfs -chmod -R 777 /user/spark/output/frames
docker exec -it namenode hdfs dfs -chmod -R 777 /user/spark/checkpoints/delta_streaming
docker exec -it namenode hdfs dfs -chmod -R 777 /user/spark/clean_data/delta/enriched_metadata
docker exec -it namenode hdfs dfs -chmod -R 777 /user/spark/checkpoints/postgres
docker exec -it namenode hdfs dfs -chmod -R 777 /user/spark/badrecords/raw_metadata
docker exec -it namenode hdfs dfs -chmod -R 777 /user/spark/badrecords/enriched_metadata
docker exec -it namenode hdfs dfs -chmod -R 777 /user/spark/curated_data/parquet/peak_traffic
docker exec -it namenode hdfs dfs -chmod -R 777 /user/spark/curated_data/parquet/traffic_volume

---

### **Step 3: Create TimescaleDB Table**

Execute `hypertable_postgres_script` to initialize the target table.

**Connection details:**

* **User:** postgres
* **Password:** postgres
* **Database:** traffic_db
* **Table:** traffic_metadata

This script prepares the database for storing YOLO-enriched metadata.

---

### **Step 4: Create Kafka Topic**

Access Kafka container and create the topic:

```bash
docker exec -it kafka /bin/bash
kafka-topics --create --topic raw_metadata --bootstrap-server kafka:29092 --partitions 1 --replication-factor 1
```

---

### **Step 5: Stream Metadata to Kafka**

Execute script `dockerfile.kafka-scripts` to internally run `stream_metadata_kafka_1.py`

The `stream_metadata_kafka_1.py` script:

* Reads CCTV video frames using **OpenCV**.
* Stores frames in **HDFS**.
* Sends metadata (with HDFS frame path) to **Kafka** in **Avro** format (Schema Registry).

Run:

```bash
docker compose --profile kafka up -d kafka-script
```

---

### **Step 6: YOLO Enrichment with Spark Streaming**

Execute spark `yolo_enrichment_sparkStreaming_2.py` script:

* Reads Avro messages from Kafka.
* Runs YOLO model for vehicle detection.
* Saves results to Delta Lake (partitioned by date/location).
* Writes to Postgres TimescaleDB for time-series analysis.

Run the script inside Spark master:

```bash
docker exec -it spark-master bash

/opt/bitnami/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.driver.extraJavaOptions="-Duser.home=/tmp" \
  --conf spark.executor.extraJavaOptions="-Duser.home=/tmp" \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.4,org.postgresql:postgresql:42.6.0,io.delta:delta-core_2.12:2.2.0,org.apache.spark:spark-avro_2.12:3.3.4 \
  /opt/bitnami/spark/scripts/yolo_enrichment_sparkStreaming_2.py
```

---

### **Step 7: Wait for YOLO Enrichment Completion**

Let Step 6 (Kafka streaming) finish processing all frames before running Airflow DAG.
For testing purposes, you can manually stop the Spark job once processing is complete.

---

### **Step 8: Trigger Airflow DAG**

The Airflow DAG `run_kafka_spark` is scheduled **daily** (`catchup=False`, `retries=1`).
It triggers `transformation_spark_3.py` which performs aggregation on the enriched data.

To trigger manually:

1. Open **Airflow UI** (check your mapped port in docker-compose).
2. Search for DAG: **`run_kafka_spark`**
3. Click **Trigger DAG**.

This DAG creates Parquet outputs in HDFS:

* `/user/spark/curated_data/parquet/peak_traffic`
* `/user/spark/curated_data/parquet/traffic_volume`

---

### **Step 9: Validate Aggregations**

Run the Spark script `test_parquet_aggregations.py` to view Parquet file results.

```bash
docker exec -it spark-master bash

/opt/bitnami/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.driver.extraJavaOptions="-Duser.home=/tmp" \
  --conf spark.executor.extraJavaOptions="-Duser.home=/tmp" \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.4,org.postgresql:postgresql:42.6.0,io.delta:delta-core_2.12:2.2.0,org.apache.spark:spark-avro_2.12:3.3.4 \
  /opt/bitnami/spark/scripts/test_parquet_aggregations.py
```

---

### **Step 10: Verify Postgres Data**

Open **pgAdmin4** and verify the inserted records:

* Database: `traffic_db`
* Table: `public.traffic_metadata`

You should see YOLO-enriched traffic records (vehicle detections, timestamps, frame paths, etc.).

---

## 📊 Output Summary

| Data Type            | Storage        | Path / Table                                     |
| -------------------- | -------------- | ------------------------------------------------ |
| Raw frames           | HDFS           | `/user/spark/output/frames`                      |
| Raw metadata         | Kafka          | `raw_metadata`                                   |
| Enriched metadata    | Delta Lake     | `/user/spark/clean_data/delta/enriched_metadata` |
| Aggregated analytics | Parquet (HDFS) | `/user/spark/curated_data/parquet/*`             |
| Time-series DB       | TimescaleDB    | `public.traffic_metadata`                        |

---

## 🧠 Key Features

* Real-time video frame ingestion via OpenCV
* YOLOv5 object detection within Spark Structured Streaming
* Delta Lake for incremental updates
* Airflow DAG for orchestration and daily aggregation
* Kafka Avro streaming with Schema Registry
* Time-series analytics using Postgres TimescaleDB

---

## 📁 Technologies Used

* **Apache Kafka** – Streaming metadata pipeline
* **Apache Spark (Structured Streaming)** – Real-time enrichment
* **Apache Airflow** – Workflow orchestration
* **Apache HDFS** – Distributed frame and Delta storage
* **YOLOv5 / OpenCV** – Vehicle detection
* **Postgres (TimescaleDB)** – Time-series analytics
* **Delta Lake** – Storage for incremental and versioned data
* **Docker Compose** – Container orchestration

---

## 🎥 Project Demo — Smart Urban Traffic Intelligence System

Watch the full walkthrough on **Loom**:  
🔗 [https://www.loom.com/share/80f969e601b946a88ff2b87bde608304](https://www.loom.com/share/80f969e601b946a88ff2b87bde608304)

[![Watch the demo on Loom](https://cdn.loom.com/sessions/thumbnails/80f969e601b946a88ff2b87bde608304-with-play.gif)](https://www.loom.com/share/80f969e601b946a88ff2b87bde608304)

### 🕒 Chapters
- `00:00` — Introduction & Project Overview  
- `00:48` — Running Docker Compose (Kafka, Spark, Airflow, Hadoop)  
- `02:10` — Setting up HDFS folders & permissions  
- `04:25` — Creating Kafka topic and schema registry setup  
- `06:05` — Running Kafka producer (`stream_metadata_kafka_1.py`)  
- `09:20` — Spark Streaming with YOLO enrichment (`yolo_enrichment_sparkStreaming_2.py`)  
- `13:15` — Airflow DAG trigger (`transformation_spark_3.py`)  
- `15:40` — Aggregated parquet results verification  
- `17:05` — Viewing data in Postgres/TimescaleDB  
- `18:20` — Closing summary and next steps  

---

> 📝 *This demo walks through the entire end-to-end data engineering pipeline — from capturing CCTV frames to YOLO-based enrichment, streaming through Kafka and Spark, orchestration in Airflow, and final analytics in TimescaleDB.*

---
