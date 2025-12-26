# Intrusion Detection System (IDS) with Spark, Kafka, and HDFS

This project implements a complete, production-ready Intrusion Detection System (IDS) using a modern Big Data and Machine Learning stack. The system is fully containerized with Docker and Docker Compose, enabling real-time network traffic analysis and intrusion detection.

## Project Overview

The IDS is built on a Lambda-like architecture, combining a real-time streaming layer with an offline batch processing layer for model training.

| Component | Technology | Role |
| :--- | :--- | :--- |
| **Data Ingestion** | Apache Kafka | High-throughput message broker for network traffic. |
| **Real-time Processing** | Apache Spark Structured Streaming (Scala) | Consumes Kafka stream, performs feature engineering, loads ML model, and predicts intrusions in real-time. |
| **Storage** | Apache HDFS | Distributed, fault-tolerant storage for raw data, processed data, and alerts. |
| **Offline Training** | Spark MLlib, Jupyter Notebook (PySpark) | Batch training of the Random Forest classifier using the NSL-KDD dataset. |
| **Containerization** | Docker & Docker Compose | Orchestrates all services (Kafka, HDFS, Spark, Jupyter) for easy deployment. |

## Architecture Diagram

The system's data flow and component interactions are visualized below using a Mermaid diagram:

```mermaid
graph TD
    A[NSL-KDD Dataset] -->|Simulates Traffic| B(Kafka Producer);
    B --> C(Kafka Topic: network_traffic);
    C --> D[Spark Structured Streaming App];
    D -->|Loads Model| E(HDFS: /ids/models);
    D -->|Writes Raw Data| F(HDFS: /ids/raw);
    D -->|Writes Processed Data| G(HDFS: /ids/processed);
    D -->|Writes Alerts| H(HDFS: /ids/alerts);
    I[Jupyter/ML Service] -->|Offline Training| J(Spark MLlib);
    J -->|Saves Trained Model| E;
```

## Project Structure

```
ids-project/
├── docker/
│   ├── docker-compose.yml       # Orchestrates all services
│   ├── spark.Dockerfile         # Builds the Spark Streaming application image
│   ├── kafka.Dockerfile         # Builds the Kafka producer image
│   └── hadoop.env               # Environment variables for HDFS
├── spark-streaming/
│   ├── build.sbt                # Scala build definition
│   ├── run-app.sh               # Script to submit the Spark application
│   ├── log4j.properties         # Spark logging configuration
│   └── src/main/scala/IDSStreamingApp.scala # Core Spark Streaming logic
├── kafka/
│   └── producer.scala           # Scala script to simulate network traffic to Kafka
├── ml/
│   ├── download_data.py         # Helper to create dummy NSL-KDD files
│   ├── train_model.py           # Python script for model training (used by notebook)
│   ├── training_notebook.ipynb  # Jupyter Notebook for interactive ML training
│   └── model/                   # Directory for the trained model (local mount)
├── data/
│   └── NSL-KDD/                 # Placeholder for KDDTrain+.txt and KDDTest+.txt
├── scripts/
│   ├── start.sh                 # Script to build, start, and initialize the cluster
│   └── stop.sh                  # Script to stop and clean up the cluster
└── README.md
```

## Setup Instructions

### Prerequisites

1.  Docker
2.  Docker Compose (or Docker Desktop)

### 1. Prepare the Dataset

The project requires the NSL-KDD dataset. For demonstration purposes, a dummy dataset is created.

```bash
# Run the helper script to create dummy data files
python3 ml/download_data.py
```

> **NOTE**: For a real-world test, replace the dummy files in `ids-project/data/NSL-KDD/` with the actual `KDDTrain+.txt` and `KDDTest+.txt` files from the NSL-KDD dataset.

### 2. Start the Cluster

Use the provided `start.sh` script to build the custom images and launch all services.

```bash
# Make the script executable (if not already)
chmod +x scripts/start.sh

# Run the start script
./scripts/start.sh
```

This script performs the following steps:
1.  Builds the `spark-app` and `kafka-producer` images.
2.  Starts Zookeeper, Kafka, HDFS (NameNode, DataNode), and the Spark cluster (Master, Worker).
3.  Initializes the required HDFS directories (`/ids/raw`, `/ids/processed`, `/ids/alerts`, `/ids/models`, `/ids/checkpoints`).
4.  Starts the `kafka-producer` (which begins streaming data).
5.  Starts the `spark-app` (which begins consuming the stream and detecting intrusions).

## Model Training Steps

The real-time IDS application requires a pre-trained model to function.

### 1. Access Jupyter Notebook

The Jupyter/ML service is exposed on port `8888`.

-   **URL**: `http://localhost:8888`
-   The token can be found in the Docker logs for the `jupyter-ml` container.

### 2. Train and Save the Model

1.  Open the `ml/training_notebook.ipynb` file in the Jupyter environment.
2.  Execute the cells sequentially. The notebook handles:
    *   Loading the `KDDTrain+.txt` data.
    *   Performing feature engineering (Label Binarization, Categorical Encoding, Scaling).
    *   Training the **Random Forest Classifier** using Spark MLlib.
    *   Evaluating the model.
    *   **Saving the final `PipelineModel` to HDFS** at `hdfs://namenode:9000/ids/models/ids_rf_model`.

Once the model is saved to HDFS, the running `spark-app` will load it and begin making real-time predictions.

## Streaming Execution Steps

The `spark-app` container automatically runs the `IDSStreamingApp.scala` application upon startup.

### 1. Monitor Logs

You can monitor the real-time activity of the Kafka producer and the Spark application:

```bash
# From the project root directory
cd docker
docker-compose logs -f kafka-producer spark-app
```

The `kafka-producer` logs will show records being sent, and the `spark-app` logs will show the streaming batches being processed.

## Instructions to Inspect Results in HDFS

The Spark Streaming application writes three types of output to HDFS: raw data, processed data, and intrusion alerts.

### 1. Access the HDFS NameNode

The HDFS NameNode Web UI is available at: `http://localhost:9870`

### 2. Inspect Directories

You can use the `docker exec` command on the `namenode` container to inspect the contents of the HDFS directories:

```bash
# Example: List the contents of the alerts directory
docker exec namenode hdfs dfs -ls /ids/alerts

# Example: View the contents of a Parquet file (requires a bit more setup, but listing is enough for verification)
# The output will be a list of Parquet files, confirming data is being written.
```

The key directories to inspect are:

| HDFS Path | Content |
| :--- | :--- |
| `/ids/raw` | Raw JSON messages received from Kafka. |
| `/ids/processed` | Feature-engineered data with prediction results. |
| `/ids/alerts` | Filtered records where an intrusion was detected (`intrusion_prediction = 1.0`). |
| `/ids/models` | The saved Spark MLlib `PipelineModel`. |
| `/ids/checkpoints` | Checkpoint data for Spark Structured Streaming. |

## Cleanup

To stop all services and remove the containers and volumes:

```bash
# Make the script executable (if not already)
chmod +x scripts/stop.sh

# Run the stop script
./scripts/stop.sh
```

This command uses `docker-compose down -v` to ensure all containers are stopped and all associated volumes (including HDFS data) are removed, leaving a clean environment.
