import os
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, DoubleType, StringType
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler, StandardScaler
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import MulticlassClassificationEvaluator

# Define the schema for the NSL-KDD dataset (41 features + 1 label)
# The last column is the label (attack type)
NSL_KDD_SCHEMA = StructType([
    StructField("duration", DoubleType(), True),
    StructField("protocol_type", StringType(), True),
    StructField("service", StringType(), True),
    StructField("flag", StringType(), True),
    StructField("src_bytes", DoubleType(), True),
    StructField("dst_bytes", DoubleType(), True),
    StructField("land", DoubleType(), True),
    StructField("wrong_fragment", DoubleType(), True),
    StructField("urgent", DoubleType(), True),
    StructField("hot", DoubleType(), True),
    StructField("num_failed_logins", DoubleType(), True),
    StructField("logged_in", DoubleType(), True),
    StructField("num_compromised", DoubleType(), True),
    StructField("root_shell", DoubleType(), True),
    StructField("su_attempted", DoubleType(), True),
    StructField("num_root", DoubleType(), True),
    StructField("num_file_creations", DoubleType(), True),
    StructField("num_shells", DoubleType(), True),
    StructField("num_access_files", DoubleType(), True),
    StructField("num_outbound_cmds", DoubleType(), True),
    StructField("is_host_login", DoubleType(), True),
    StructField("is_guest_login", DoubleType(), True),
    StructField("count", DoubleType(), True),
    StructField("srv_count", DoubleType(), True),
    StructField("serror_rate", DoubleType(), True),
    StructField("srv_serror_rate", DoubleType(), True),
    StructField("rerror_rate", DoubleType(), True),
    StructField("srv_rerror_rate", DoubleType(), True),
    StructField("same_srv_rate", DoubleType(), True),
    StructField("diff_srv_rate", DoubleType(), True),
    StructField("srv_diff_host_rate", DoubleType(), True),
    StructField("dst_host_count", DoubleType(), True),
    StructField("dst_host_srv_count", DoubleType(), True),
    StructField("dst_host_same_srv_rate", DoubleType(), True),
    StructField("dst_host_diff_srv_rate", DoubleType(), True),
    StructField("dst_host_same_src_port_rate", DoubleType(), True),
    StructField("dst_host_srv_diff_host_rate", DoubleType(), True),
    StructField("dst_host_serror_rate", DoubleType(), True),
    StructField("dst_host_srv_serror_rate", DoubleType(), True),
    StructField("dst_host_rerror_rate", DoubleType(), True),
    StructField("dst_host_srv_rerror_rate", DoubleType(), True),
    StructField("attack_type", StringType(), True) # The label column
])

# List of categorical features
CATEGORICAL_FEATURES = ["protocol_type", "service", "flag"]

# List of numerical features (all others)
NUMERICAL_FEATURES = [f.name for f in NSL_KDD_SCHEMA.fields if f.dataType == DoubleType() and f.name not in CATEGORICAL_FEATURES]

def train_and_save_model(spark: SparkSession, data_path: str, model_save_path: str):
    """
    Loads data, trains a Random Forest model, and saves the full pipeline model.
    """
    print(f"Loading data from: {data_path}")
    
    # Load the data
    df = spark.read.csv(
        data_path,
        schema=NSL_KDD_SCHEMA,
        header=False,
        inferSchema=False
    )

    # 1. Label Transformation: Binary Classification (Normal vs. Attack)
    # Map all non-'normal' attacks to 'attack' (1) and 'normal' to 'normal' (0)
    df = df.withColumn("label_str", 
                       when(col("attack_type") == "normal", "normal")
                       .otherwise("attack"))

    # Index the label column
    label_indexer = StringIndexer(inputCol="label_str", outputCol="label")
    
    # 2. Feature Engineering Pipeline
    
    # A. Categorical Feature Processing (StringIndexer -> OneHotEncoder)
    indexers = [StringIndexer(inputCol=c, outputCol=c+"_index", handleInvalid="keep") for c in CATEGORICAL_FEATURES]
    encoders = [OneHotEncoder(inputCol=c+"_index", outputCol=c+"_vec") for c in CATEGORICAL_FEATURES]
    
    # B. Numerical Feature Processing (StandardScaler)
    # First, assemble numerical features into a single vector
    numerical_assembler = VectorAssembler(inputCols=NUMERICAL_FEATURES, outputCol="numerical_features")
    # Then, scale the numerical features
    scaler = StandardScaler(inputCol="numerical_features", outputCol="scaled_numerical_features", withStd=True, withMean=False)

    # C. Final Feature Vector Assembly
    # Combine all feature vectors (OHE categorical + scaled numerical)
    final_feature_cols = [c + "_vec" for c in CATEGORICAL_FEATURES] + ["scaled_numerical_features"]
    vector_assembler = VectorAssembler(inputCols=final_feature_cols, outputCol="features")

    # 3. Model Definition
    rf = RandomForestClassifier(labelCol="label", featuresCol="features", numTrees=100, seed=42)

    # 4. Create the full Pipeline
    pipeline_stages = indexers + encoders + [numerical_assembler, scaler, vector_assembler, label_indexer, rf]
    pipeline = Pipeline(stages=pipeline_stages)

    # 5. Train the model
    print("Starting model training...")
    model = pipeline.fit(df)
    print("Model training complete.")

    # 6. Evaluate the model (optional, but good practice)
    predictions = model.transform(df)
    evaluator = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="accuracy")
    accuracy = evaluator.evaluate(predictions)
    print(f"Test Accuracy: {accuracy}")

    # 7. Save the full PipelineModel to HDFS
    print(f"Saving model to HDFS at: {model_save_path}")
    model.write().overwrite().save(model_save_path)
    print("Model saved successfully.")

if __name__ == "__main__":
    # Spark Session setup for the Jupyter environment
    spark = SparkSession.builder \
        .appName("IDSModelTrainer") \
        .getOrCreate()

    # Define paths
    data_file = "data/NSL-KDD/KDDTrain+.txt"
    # The model will be saved to the HDFS path that the streaming app is configured to read from
    hdfs_model_path = "hdfs://namenode:9000/ids/models/ids_rf_model"

    # Run the training process
    train_and_save_model(spark, data_file, hdfs_model_path)
    
    # Stop Spark Session
    spark.stop()
