#Read Avro messages from kafka through Spark streaming followed by YOLO Enrichment. 
#Save the result to Delta lake partitioned by date and location
#Later writing to Postgres TimescaleDB (Postgres extension for time-series analytics)

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, when, udf, to_date, to_timestamp, current_timestamp, lit
from pyspark.sql.avro.functions import from_avro
from pyspark.sql.types import StructType, StructField, StringType, BooleanType, IntegerType, ArrayType, BinaryType
from ultralytics import YOLO
import cv2
import numpy as np
from hdfs import InsecureClient 
import pandas as pd

HDFS_BASE_PATH = "http://namenode:9870"


spark = SparkSession.builder \
    .appName("YOLO_Delta_Streaming") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020") \
    .config("spark.sql.shuffle.partitions", 8) \
    .config("spark.streaming.stopGracefullyOnShutdown", True) \
    .config("spark.executor.memory", "8g") \
    .config("spark.driver.memory", "4g") \
    .config("spark.executor.cores", "4") \
    .getOrCreate()
    
#Avro schema to deserialize the kafka messages
avro_schema = """
{
 "namespace" : "com.example",
 "type" : "record",
 "name" : "RawMetadata",
 "fields":[
     {"name" : "timestamp", "type" : "string"},
     {"name" : "camera_id", "type" : "string"},
     {"name" : "location", "type" : "string"},
     {"name" : "hdfs_path", "type" : "string"}
     ]
 }
"""

# Spark structured streaming: 
#Reading Real-time data from kafka topic. 
#Logging to badrecords/raw_metadata to HDFS for any bad/corrupted AVRO message
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers","kafka:29092") \
    .option("subscribe", 'raw_metadata') \
    .option("startingOffsets","Earliest") \
    .option("badRecordsPath","hdfs://namenode:8020/user/spark/badrecords/raw_metadata") \
    .load()
    

# Strip confluent Avro header. Need to deserialize kafka messages per AVRO schema
def strip_header(value):
    return value[5:] if value is not None else None

strip_udf = udf(strip_header, BinaryType())
df = df.withColumn("value_clean", strip_udf(col("value")))

# Deserialize avro schema
df = df.select(from_avro(col("value_clean"), avro_schema).alias("data")).select("data.*")
    
#Schema for enriched YOLO output
yolo_schema = StructType([
    StructField("timestamp", StringType()),
    StructField("camera_id", StringType()),
    StructField("location", StringType()),
    StructField("vehicle_count", IntegerType()),
    StructField("vehicle_type", ArrayType(StringType())),
    StructField("anomaly", BooleanType()),
    StructField("hdfs_path", StringType())
])
                    
#Broadcasting YOLO model so all executors can reuse it efficiently   
model = YOLO("yolov8n.pt")
broadcast_model = spark.sparkContext.broadcast(model)

def yolo_partition(rows):
    import cv2, numpy as np
    from hdfs import InsecureClient

    client = InsecureClient("http://namenode:9870", user="hdfs")
    model = broadcast_model.value
    object_type = ['person', 'car', 'truck', 'bus', 'motorbike']

    results = []
    for row in rows:
        try:
            with client.read(row.hdfs_path) as f:
                frame_bytes = f.read()
            nparr = np.frombuffer(frame_bytes, np.uint8)
            frame = cv2.imdecode(nparr, cv2.IMREAD_COLOR)
            if frame is not None:
                res = model(frame, verbose=False)
                vehicle_type = [model.names[int(cls)] for cls in res[0].boxes.cls if model.names[int(cls)] in object_type]
                vehicle_count = len(vehicle_type)
            else:
                vehicle_type = []
                vehicle_count = 0
            results.append((row.timestamp, row.camera_id, row.location, vehicle_count, vehicle_type, False, row.hdfs_path))
        except Exception as e:
            print(f"Error is {e}")
            results.append((row.timestamp, row.camera_id, row.location, 0, [], True, row.hdfs_path))
    return iter(results)  
            

# writing enriched stream to Delta file (partitioned by extracted_date, location)
# Writing to Postgres TimescaleDB (Postgres extension for time-series analytics)
# Writing anomaly if vehcile_count is negative or increases more than 5 (for testing)
def write_to_postgres(batch_df, batch_id):
    enriched_df = batch_df.rdd.mapPartitions(yolo_partition).toDF(yolo_schema)
    enriched_df = enriched_df.withColumn("timestamp", when((col("timestamp").isNull()) | (col("timestamp") == ""), current_timestamp()
                                         ).otherwise(to_timestamp(col("timestamp")))
                                        )    
    enriched_df = (enriched_df.withColumn("extracted_date", to_date(col("timestamp")))
                             .withColumn("anomaly", when (((col("vehicle_count") > lit(5)) | (col("vehicle_count") < lit(0))), True)
                                         .otherwise(False))
                             )
    try:                         
        enriched_df.write \
            .format("delta") \
            .mode("append") \
            .partitionBy("extracted_date", "location") \
            .option ("mergeSchema", "true") \
            .option("path", "hdfs://namenode:8020/user/spark/clean_data/delta/enriched_metadata") \
            .save()  
    except Exception as e:
        enriched_df = enriched_df.withColumns("error", lit(str(e)))
        enriched_df.write \
            .format("delta") \
            .mode("append") \
            .option("path", "hdfs://namenode:8020/user/spark/badrecords/enriched_metadata") \
            .save()  
        
    enriched_df.write \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://host.docker.internal:5432/traffic_db") \
        .option("dbtable", "public.traffic_metadata") \
        .option("user", "postgres") \
        .option("password", "postgres") \
        .option("driver", "org.postgresql.Driver") \
        .mode("append") \
        .save()

#Using foreachBatch to write micro-batches efficiently
postgres_query = df.writeStream \
    .foreachBatch(write_to_postgres) \
    .option("checkpointLocation", "hdfs://namenode:8020/user/spark/checkpoints/postgres") \
    .start()
    
postgres_query.awaitTermination()

    
