#!/bin/bash

# Navigate to the docker directory
cd ids-project/docker

# Build the custom images (spark-app and kafka-producer)
echo "Building custom Docker images..."
docker-compose build

# Start all services except the spark-app and kafka-producer (they will be started later)
echo "Starting Zookeeper, Kafka, HDFS, and Spark cluster..."
docker-compose up -d zookeeper kafka namenode datanode spark-master spark-worker jupyter-ml

# Wait for HDFS NameNode to be ready before initializing directories
echo "Waiting for HDFS NameNode to be ready..."
sleep 30 # Give some time for NameNode to start

# Initialize HDFS directories
echo "Initializing HDFS directories..."
docker exec namenode /bin/bash -c "hdfs dfs -mkdir -p /ids/raw /ids/processed /ids/alerts /ids/models /ids/checkpoints"
docker exec namenode /bin/bash -c "hdfs dfs -chmod -R 777 /ids"

# Start the Kafka Producer and Spark Streaming Application
echo "Starting Kafka Producer and Spark Streaming Application..."
docker-compose up -d kafka-producer spark-app

echo "All services are starting up. Check logs with 'docker-compose logs -f' in the docker directory."
echo "Jupyter Notebook for ML training is available at http://localhost:8888 (token in logs)."
