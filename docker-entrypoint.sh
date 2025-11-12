#!/bin/bash
set -e

# Create spark group and user if they do not exist
if ! getent group spark >/dev/null; then
    groupadd -g 185 spark
else
    echo "Group spark already exists"
fi

if ! id -u spark >/dev/null 2>&1; then
    useradd -u 185 -g spark -m spark
else
    echo "User spark already exists"
fi

# Wait for HDFS to be available on port 8020
echo "Waiting for HDFS to be ready..."
until nc -z localhost 8020; do
  echo "HDFS not available yet, sleeping 5 seconds..."
  sleep 5
done
echo "HDFS is up, continuing..."

echo "Creating necessary HDFS directories..."
hdfs dfs -mkdir -p /user/spark/output/windturbine
hdfs dfs -mkdir -p /user/spark/checkpoints/windturbine
hdfs dfs -chown -R spark:spark /user/spark

# Then execute original entrypoint with all arguments
exec /entrypoint.sh "$@"