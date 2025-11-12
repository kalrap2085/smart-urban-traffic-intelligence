#Read from delata file and do transformations like windowing, aggregations

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, to_date, hour, desc, sum
HDFS_BASE_PATH = "hdfs://namenode:8020"

spark = SparkSession.builder \
    .appName("sparkTransformation_peak_traffic") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020") \
    .config("spark.sql.shuffle.partitions", 8) \
    .config("spark.streaming.stopGracefullyOnShutdown", True) \
    .config("spark.executor.memory", "8g") \
    .config("spark.driver.memory", "4g") \
    .config("spark.executor.cores", "4") \
    .getOrCreate()
    
df = spark.read \
    .format("delta") \
    .load(f"{HDFS_BASE_PATH}/user/spark/clean_data/delta/enriched_metadata")

# Peak Hours (Vehicle count per hour per location)
peak_traffic = (df
              .groupBy(hour("timestamp").alias("hour_window"), "location")
              .agg(sum("vehicle_count").alias("vehicle_count"))
              .orderBy(desc("hour_window"))
               )

peak_traffic.write \
    .format('parquet') \
    .mode("overwrite")\
    .save(f"{HDFS_BASE_PATH}/user/spark/curated_data/parquet/peak_traffic")
    
#Traffic volumne per location
traffic_volume = (df
                .groupBy("location")
                .agg(sum("vehicle_count").alias("total_vehicles"))
                .orderBy(desc("total_vehicles"))
                )

traffic_volume.write \
    .format('parquet') \
    .mode("overwrite")\
    .save(f"{HDFS_BASE_PATH}/user/spark/curated_data/parquet/traffic_volume")                
                