#!/bin/bash

hdfs dfs -mkdir -p /user/spark/output/
hdfs dfs -mkdir -p /user/spark/checkpoints/
hdfs dfs -chown -R spark:spark /user/spark