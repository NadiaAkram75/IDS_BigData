#!/bin/bash

# Wait for the NameNode to be ready
echo "Waiting for NameNode to start..."
until hdfs dfsadmin -safemode wait > /dev/null 2>&1; do
  echo "NameNode not ready yet, waiting..."
  sleep 5
done
echo "NameNode is ready."

# Define the required HDFS directories
HDFS_DIRS=(
  /ids/raw
  /ids/processed
  /ids/alerts
  /ids/models
  /ids/checkpoints
)

# Create the directories
for dir in "${HDFS_DIRS[@]}"; do
  if hdfs dfs -test -d "$dir"; then
    echo "Directory $dir already exists."
  else
    echo "Creating HDFS directory: $dir"
    hdfs dfs -mkdir -p "$dir"
    hdfs dfs -chmod 777 "$dir" # Set permissions for easy access from Spark
  fi
done

echo "HDFS setup complete."
