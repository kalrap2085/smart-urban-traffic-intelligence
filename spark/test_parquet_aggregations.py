#Read from parquet file to show aggregations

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
    
df_vehicle_count = spark.read \
    .format("parquet") \
    .load(f"{HDFS_BASE_PATH}/user/spark/curated_data/parquet/peak_traffic")

# Peak Hours (Vehicle count per hour per location)
df_vehicle_count.show()

df_traffic_volume = spark.read \
    .format('parquet') \
    .load(f"{HDFS_BASE_PATH}/user/spark/curated_data/parquet/traffic_volume")
    
df_traffic_volume.show()