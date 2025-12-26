#!/bin/bash

# Build the application and package it into a JAR
echo "Building Spark Streaming application..."
sbt clean assembly

# Define the path to the assembled JAR
JAR_PATH=$(find /app/spark-streaming/target/scala-2.12 -name "IDSStreamingApp-assembly-*.jar" | head -n 1)

if [ -z "$JAR_PATH" ]; then
  echo "Error: Could not find the assembled JAR file."
  exit 1
fi

echo "Found JAR: $JAR_PATH"

# Submit the Spark application to the master
/opt/bitnami/spark/bin/spark-submit \
  --master $SPARK_MASTER \
  --deploy-mode client \
  --class IDSStreamingApp \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1 \
  --conf "spark.driver.extraJavaOptions=-Dlog4j.configuration=file:/app/spark-streaming/log4j.properties" \
  --conf "spark.executor.extraJavaOptions=-Dlog4j.configuration=file:/app/spark-streaming/log4j.properties" \
  --conf "spark.hadoop.fs.defaultFS=hdfs://namenode:9000" \
  --conf "spark.hadoop.dfs.client.use.datanode.hostname=true" \
  --conf "spark.hadoop.dfs.namenode.datanode.registration.ip.hostname.check=false" \
  --conf "spark.sql.streaming.checkpointLocation=hdfs://namenode:9000/ids/checkpoints" \
  $JAR_PATH \
  $KAFKA_BROKER
