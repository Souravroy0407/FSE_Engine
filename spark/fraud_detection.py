import os
import sys
import logging
from dotenv import load_dotenv

# ─── Windows PySpark Hack ───────────────────────────────────────────────────
# Spark on Windows requires Hadoop native libraries (winutils.exe). 
# We explicitly point it to the local folder where we just downloaded them!
project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
os.environ["HADOOP_HOME"] = os.path.join(project_root, "hadoop")
os.environ["hadoop.home.dir"] = os.path.join(project_root, "hadoop")
# Ensure the JVM can find hadoop.dll by adding the bin directory to the Windows PATH
os.environ["PATH"] = os.path.join(project_root, "hadoop", "bin") + os.pathsep + os.environ.get("PATH", "")

import ctypes

# FORCE PySpark workers to use the Virtual Environment Python instead of 
# the default Windows 'python'. 
# Because your folder 'Code Playground' has a space, PySpark's internal Windows .cmd 
# scripts will crash if we use quotes, AND they will crash if we use spaces.
# The ultimate fix: Get the Windows "Short Path" (8.3 format) which has no spaces (e.g. CODEPL~1)!
buffer = ctypes.create_unicode_buffer(1024)
ctypes.windll.kernel32.GetShortPathNameW(sys.executable, buffer, 1024)
short_python_path = buffer.value

os.environ["PYSPARK_PYTHON"] = short_python_path
os.environ["PYSPARK_DRIVER_PYTHON"] = short_python_path

# FORCE Java 21 Compatibility for PySpark (Arrow memory management)
# By setting this directly in JDK_JAVA_OPTIONS, we bypass PySpark's argument parser 
# and explicitly instruct the Java Virtual Machine to open its internal memory modules.
os.environ["JDK_JAVA_OPTIONS"] = (
    "--add-opens=java.base/java.lang=ALL-UNNAMED "
    "--add-opens=java.base/java.nio=ALL-UNNAMED "
    "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED "
    "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED "
    "--add-opens=java.base/java.util=ALL-UNNAMED "
    "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED "
    "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED "
    "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED "
    "--add-opens=java.base/sun.security.action=ALL-UNNAMED "
    "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED "
    "-Dio.netty.tryReflectionSetAccessible=true"
)

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, current_timestamp
from pyspark.sql.types import StructType, StringType, DoubleType, IntegerType
import pandas as pd
from sklearn.ensemble import IsolationForest
from scipy import stats
from codecarbon import EmissionsTracker

# ─── Logging Setup ──────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logger = logging.getLogger("FraudEngine")

# ─── Configuration ──────────────────────────────────────────────────────────
# Load the unified .env file from the generator directory
env_path = os.path.join(os.path.dirname(__file__), "..", "generator", ".env")
load_dotenv(dotenv_path=env_path)

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
SASL_USERNAME = os.getenv("KAFKA_SASL_USERNAME")
SASL_PASSWORD = os.getenv("KAFKA_SASL_PASSWORD")
TOPIC = "transactions-topic"

if not BOOTSTRAP_SERVERS:
    logger.error("Missing KAFKA_BOOTSTRAP_SERVERS in .env file.")
    sys.exit(1)

# ─── Machine Learning (foreachBatch) ────────────────────────────────────────
def process_micro_batch(df_epoch, epoch_id):
    """
    This function processes the streaming micro-batch dynamically.
    It completely bypasses Java 21 Arrow/Memory crashes by converting the
    small micro-batch to Pandas, scoring it, and printing anomalies.
    """
    row_count = df_epoch.count()
    if row_count < 2:
        logger.info(f"Batch {epoch_id} size ({row_count}) too small for IsolationForest. Waiting for more data...")
        return
        
    logger.info(f"Batch {epoch_id}: Processing {row_count} new transactions...")
    
    # Safely convert to local Pandas DataFrame for ML scoring
    pdf = df_epoch.toPandas()
    
    X = pdf['amount'].values.reshape(-1, 1)
    model = IsolationForest(contamination=0.05, random_state=42)
    model.fit(X)
    
    pdf['is_fraud_anomaly'] = model.predict(X)
    
    # Filter anomalies
    anomalies = pdf[pdf['is_fraud_anomaly'] == -1]
    normal = pdf[pdf['is_fraud_anomaly'] == 1]
    
    if len(anomalies) > 0:
        logger.warning(f"🚨 FRAUD DETECTED IN BATCH {epoch_id}! 🚨")
        print(anomalies[['transaction_id', 'amount', 'currency', 'location']].to_string(index=False))
        
        if len(normal) > 0:
            stat, p_value = stats.ttest_ind(anomalies['amount'], normal['amount'], equal_var=False)
            logger.info(f"Batch {epoch_id} Statistical Test (T-test) on amounts: p-value = {p_value:.4f}")
            if p_value < 0.05:
                logger.info(f"Batch {epoch_id} Result: Significant difference between normal and anomalous amounts (p-value < 0.05).")
            else:
                logger.info(f"Batch {epoch_id} Result: No significant difference in amounts (p-value >= 0.05).")
        
        print("-" * 60)
    else:
        logger.info(f"Batch {epoch_id}: No anomalies detected.")

def main():
    tracker = EmissionsTracker(project_name="FSE_Fraud_Engine")
    tracker.start()
    
    logger.info("Initializing Local PySpark Session...")
    
    # Initialize Spark Session with Kafka Connector
    # We use version 3.5.1 of spark-sql-kafka to match our PySpark requirement
    spark = (SparkSession.builder
             .appName("FSE_Fraud_Engine")
             .master("local[*]")  # Run locally using all logical cores
             .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1")
             .getOrCreate())
    
    spark.sparkContext.setLogLevel("WARN")

    logger.info(f"Connecting to Redpanda Cloud: {BOOTSTRAP_SERVERS}")

    # Set up the Kafka Structured Stream
    stream_reader = (spark.readStream
              .format("kafka")
              .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
              .option("subscribe", TOPIC)
              .option("startingOffsets", "latest")) # Only read new messages

    if SASL_USERNAME and SASL_PASSWORD:
        stream_reader = stream_reader \
              .option("kafka.security.protocol", "SASL_SSL") \
              .option("kafka.sasl.mechanism", "SCRAM-SHA-256") \
              .option("kafka.sasl.jaas.config", f'org.apache.kafka.common.security.scram.ScramLoginModule required username="{SASL_USERNAME}" password="{SASL_PASSWORD}";')

    df_raw = stream_reader.load()

    # Define the JSON schema matching what our DataGenerator creates
    schema = (StructType()
              .add("transaction_id", StringType())
              .add("user_id", StringType())
              .add("amount", DoubleType())
              .add("currency", StringType())
              .add("timestamp", StringType())
              .add("ip_address", StringType())
              .add("location", StringType()))

    # Parse the binary 'value' column into proper structured columns
    df_parsed = (df_raw
                 .selectExpr("CAST(value AS STRING) as json_payload")
                 .select(from_json(col("json_payload"), schema).alias("data"))
                 .select("data.*")
                 .withColumn("processing_time", current_timestamp()))

    logger.info("Applying IsolationForest Machine Learning Model...")
    
    logger.info("Starting local streaming query to console...")

    # Write the streaming results to the console using foreachBatch
    query = (df_parsed.writeStream
             .trigger(processingTime="10 seconds")
             .foreachBatch(process_micro_batch)
             .start())

    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        logger.info("Stopping stream...")
        query.stop()
        logger.info("Stream stopped cleanly.")
    finally:
        emissions = tracker.stop()
        if emissions is not None:
            logger.info(f"Total Carbon Emissions: {emissions:.6f} kg CO2eq")
        else:
            logger.info("Could not determine carbon emissions.")

if __name__ == "__main__":
    main()
