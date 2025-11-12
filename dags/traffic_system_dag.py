#Airflow script to run kafka and spark in their ocntainers

from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {'owner':'airflow',
                'start_date' : datetime(2025,8,26),
                'retries' : 1,
                'retry_delay': timedelta(minutes=5)
    }

with DAG('run_kafka_spark',
         schedule = '@daily',
         default_args = default_args,
         catchup = False
        ) as dag:
    
    spark_transformation_task = BashOperator(task_id = "spark_transformation_task",
                              bash_command = 'docker exec spark-master /opt/bitnami/spark/bin/spark-submit \
                                                                      --master spark://spark-master:7077 \
                                                                      --conf spark.driver.extraJavaOptions="-Duser.home=/tmp" \
                                                                      --conf spark.executor.extraJavaOptions="-Duser.home=/tmp" \
                                                                      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.4,org.postgresql:postgresql:42.6.0,io.delta:delta-core_2.12:2.2.0,org.apache.spark:spark-avro_2.12:3.3.4 \
                                                                      /opt/bitnami/spark/scripts/transformation_spark_3.py')                                                                     
