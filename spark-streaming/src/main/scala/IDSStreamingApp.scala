import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.ml.PipelineModel
import org.apache.spark.ml.feature.{VectorAssembler, StringIndexer, OneHotEncoder}

object IDSStreamingApp {

  // Define the schema for the incoming Kafka JSON messages
  val schema = StructType(Array(
    StructField("timestamp", StringType),
    StructField("duration", DoubleType),
    StructField("protocol_type", StringType),
    StructField("service", StringType),
    StructField("flag", StringType),
    StructField("src_bytes", DoubleType),
    StructField("dst_bytes", DoubleType),
    StructField("land", DoubleType),
    StructField("wrong_fragment", DoubleType),
    StructField("urgent", DoubleType),
    StructField("hot", DoubleType),
    StructField("num_failed_logins", DoubleType),
    StructField("logged_in", DoubleType),
    StructField("num_compromised", DoubleType),
    StructField("root_shell", DoubleType),
    StructField("su_attempted", DoubleType),
    StructField("num_root", DoubleType),
    StructField("num_file_creations", DoubleType),
    StructField("num_shells", DoubleType),
    StructField("num_access_files", DoubleType),
    StructField("num_outbound_cmds", DoubleType),
    StructField("is_host_login", DoubleType),
    StructField("is_guest_login", DoubleType),
    StructField("count", DoubleType),
    StructField("srv_count", DoubleType),
    StructField("serror_rate", DoubleType),
    StructField("srv_serror_rate", DoubleType),
    StructField("rerror_rate", DoubleType),
    StructField("srv_rerror_rate", DoubleType),
    StructField("same_srv_rate", DoubleType),
    StructField("diff_srv_rate", DoubleType),
    StructField("srv_diff_host_rate", DoubleType),
    StructField("dst_host_count", DoubleType),
    StructField("dst_host_srv_count", DoubleType),
    StructField("dst_host_same_srv_rate", DoubleType),
    StructField("dst_host_diff_srv_rate", DoubleType),
    StructField("dst_host_same_src_port_rate", DoubleType),
    StructField("dst_host_srv_diff_host_rate", DoubleType),
    StructField("dst_host_serror_rate", DoubleType),
    StructField("dst_host_srv_serror_rate", DoubleType),
    StructField("dst_host_rerror_rate", DoubleType),
    StructField("dst_host_srv_rerror_rate", DoubleType),
    StructField("attack_type", StringType) // This is the original label, kept for raw data storage
  ))

  def main(args: Array[String]): Unit = {
    if (args.length < 1) {
      System.err.println("Usage: IDSStreamingApp <kafka-brokers>")
      System.exit(1)
    }

    val kafkaBrokers = args(0)
    val modelPath = "hdfs://namenode:9000/ids/models/ids_rf_model" // Path where the trained model is saved

    val spark = SparkSession
      .builder
      .appName("IDSStreamingApp")
      .getOrCreate()

    import spark.implicits._

    // 1. Load the pre-trained ML Pipeline Model
    println(s"Attempting to load ML model from: $modelPath")
    val mlModel = try {
      PipelineModel.load(modelPath)
    } catch {
      case e: Exception =>
        println(s"ERROR: Could not load ML model. Ensure it is trained and saved to HDFS at $modelPath. Exception: ${e.getMessage}")
        // In a production system, this would be a fatal error, but for demonstration, we'll exit gracefully.
        spark.stop()
        return
    }
    println("ML Model loaded successfully.")

    // 2. Read from Kafka using Structured Streaming
    val rawStream = spark
      .readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", kafkaBrokers)
      .option("subscribe", "network_traffic")
      .option("startingOffsets", "latest")
      .load()

    // 3. Parse the JSON data
    val parsedStream = rawStream
      .selectExpr("CAST(value AS STRING) as json_payload")
      .select(from_json(col("json_payload"), schema).as("data"))
      .select("data.*")
      .withColumn("raw_kafka_message", col("json_payload")) // Keep raw message for storage

    // 4. Feature Engineering (Replicating the training pipeline steps)
    // The model loaded (mlModel) already contains the feature engineering steps (StringIndexer, OneHotEncoder, VectorAssembler).
    // We just need to apply the loaded PipelineModel to the incoming data.
    val featureEngineeredStream = mlModel.transform(parsedStream)

    // 5. Prediction
    // The loaded PipelineModel will output a 'prediction' column (0 for Normal, 1 for Intrusion)
    val predictionStream = featureEngineeredStream
      .withColumnRenamed("prediction", "intrusion_prediction")
      .withColumn("is_intrusion", when(col("intrusion_prediction") === 1.0, true).otherwise(false))
      .withColumn("prediction_timestamp", current_timestamp())
      .select(
        col("prediction_timestamp"),
        col("intrusion_prediction"),
        col("is_intrusion"),
        col("raw_kafka_message"),
        col("features") // The vector of features used for prediction
      )

    // 6. Define Output Sinks (Write to HDFS)
    val hdfsBase = "hdfs://namenode:9000"

    // --- Sink 1: Raw Data to HDFS
    val rawDataQuery = parsedStream
      .select(col("timestamp"), col("raw_kafka_message"))
      .writeStream
      .format("parquet")
      .option("path", s"$hdfsBase/ids/raw")
      .option("checkpointLocation", s"$hdfsBase/ids/checkpoints/raw_data")
      .outputMode("append")
      .queryName("RawDataWriter")
      .start()

    // --- Sink 2: Processed Data to HDFS
    val processedDataQuery = predictionStream
      .select(col("prediction_timestamp"), col("intrusion_prediction"), col("features"))
      .writeStream
      .format("parquet")
      .option("path", s"$hdfsBase/ids/processed")
      .option("checkpointLocation", s"$hdfsBase/ids/checkpoints/processed_data")
      .outputMode("append")
      .queryName("ProcessedDataWriter")
      .start()

    // --- Sink 3: Intrusion Alerts to HDFS (Filtered Output)
    val alertsQuery = predictionStream
      .filter(col("is_intrusion") === true)
      .select(col("prediction_timestamp"), col("raw_kafka_message"), col("intrusion_prediction"))
      .writeStream
      .format("parquet")
      .option("path", s"$hdfsBase/ids/alerts")
      .option("checkpointLocation", s"$hdfsBase/ids/checkpoints/alerts")
      .outputMode("append")
      .queryName("AlertsWriter")
      .start()

    // Wait for all queries to terminate
    spark.streams.awaitAnyTermination()
  }
}
