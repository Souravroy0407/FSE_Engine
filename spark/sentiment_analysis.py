import os
import sys
import logging
import ctypes
from dotenv import load_dotenv

# ─── Windows PySpark Hack ───────────────────────────────────────────────────
# Spark on Windows requires Hadoop native libraries (winutils.exe). 
project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
os.environ["HADOOP_HOME"] = os.path.join(project_root, "hadoop")
os.environ["hadoop.home.dir"] = os.path.join(project_root, "hadoop")
os.environ["PATH"] = os.path.join(project_root, "hadoop", "bin") + os.pathsep + os.environ.get("PATH", "")

# FORCE PySpark workers to use the Virtual Environment Python cleanly (8.3 short path)
buffer = ctypes.create_unicode_buffer(1024)
ctypes.windll.kernel32.GetShortPathNameW(sys.executable, buffer, 1024)
short_python_path = buffer.value

os.environ["PYSPARK_PYTHON"] = short_python_path
os.environ["PYSPARK_DRIVER_PYTHON"] = short_python_path

# FORCE Java 21 Compatibility for PySpark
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
from pyspark.sql.types import StructType, StringType, IntegerType, LongType
import pandas as pd
from transformers import pipeline

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | SentimentEngine | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logger = logging.getLogger(__name__)

# Initialize the HuggingFace NLP pipeline globally so it isn't repeatedly loaded
# We use DistilBERT, an optimized, fast model perfect for streaming edge-computing.
nlp_pipeline = pipeline("sentiment-analysis", model="distilbert-base-uncased-finetuned-sst-2-english")

load_dotenv(os.path.join(project_root, "generator", ".env"))

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
KAFKA_USERNAME = os.getenv("KAFKA_SASL_USERNAME")
KAFKA_PASSWORD = os.getenv("KAFKA_SASL_PASSWORD")

if not all([KAFKA_BOOTSTRAP_SERVERS, KAFKA_USERNAME, KAFKA_PASSWORD]):
    logger.error("Missing KAFKA credentials in .env file.")
    sys.exit(1)

# ─── Machine Learning (foreachBatch NLP) ───────────────────────────────────
def process_micro_batch(df_epoch, epoch_id):
    """
    Processes the PySpark micro-batch by translating to Pandas, scoring text 
    sentiment securely via HuggingFace DistilBERT, and outputting the insights.
    """
    row_count = df_epoch.count()
    if row_count == 0:
        return
        
    logger.info(f"Batch {epoch_id}: Processing {row_count} new customer reviews...")
    
    # Safely convert to local Pandas DataFrame for ML scoring (Bypassing Java 21 Arrow limits)
    pdf = df_epoch.toPandas()
    
    # Run the HuggingFace pipeline on the review texts
    reviews = pdf['review_text'].tolist()
    
    try:
        # NLP Pipeline returns a list of dicts: e.g., [{'label': 'POSITIVE', 'score': 0.99}]
        predictions = nlp_pipeline(reviews)
        
        # Unpack the DistilBERT predictions into specific dataframe columns
        pdf['sentiment_label'] = [pred['label'] for pred in predictions]
        pdf['sentiment_confidence'] = [round(pred['score'], 4) for pred in predictions]
        
        # Display the categorized reviews beautifully in the console
        output_df = pdf[['review_id', 'product_id', 'rating', 'sentiment_label', 'sentiment_confidence', 'review_text']]
        print(f"\n--- BATCH {epoch_id} SENTIMENT SCORES ---")
        print(output_df.to_string(index=False))
        print("-" * 80)
        
    except Exception as e:
        logger.error(f"Failed to process sentiment for batch: {e}")

def main():
    logger.info("Initializing Local PySpark Session for NLP Engine...")

    spark = (SparkSession.builder
             .appName("Sentiment Engine")
             .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1")
             .master("local[*]")
             .getOrCreate())

    spark.sparkContext.setLogLevel("WARN")

    # Define the JSON Schema matching generator/generators.py ReviewGenerator
    schema = StructType() \
        .add("review_id", StringType()) \
        .add("user_id", StringType()) \
        .add("product_id", StringType()) \
        .add("review_text", StringType()) \
        .add("rating", IntegerType()) \
        .add("timestamp", LongType())

    logger.info(f"Connecting to Redpanda Cloud on topic 'fse_reviews'...")

    # SASL/SCRAM Connection directly to Redpanda Cloud
    df_raw = (spark.readStream
              .format("kafka")
              .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
              .option("subscribe", "fse_reviews")
              .option("startingOffsets", "latest")
              .option("kafka.security.protocol", "SASL_SSL")
              .option("kafka.sasl.mechanism", "SCRAM-SHA-256")
              .option("kafka.sasl.jaas.config", 
                      f'org.apache.kafka.common.security.scram.ScramLoginModule required username="{KAFKA_USERNAME}" password="{KAFKA_PASSWORD}";')
              .load())

    # Parse the binary 'value' column into proper structured columns
    df_parsed = (df_raw
                 .selectExpr("CAST(value AS STRING) as json_payload")
                 .select(from_json(col("json_payload"), schema).alias("data"))
                 .select("data.*")
                 .withColumn("processing_time", current_timestamp()))

    logger.info("Starting local streaming query (Trigger: 10s)...")

    # Write the streaming results to the console using foreachBatch
    query = (df_parsed.writeStream
             .trigger(processingTime="10 seconds")
             .foreachBatch(process_micro_batch)
             .start())

    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        logger.info("Streaming manually stopped by user.")
        query.stop()

if __name__ == "__main__":
    main()
