import os
import time
import logging
import sys
from dotenv import load_dotenv

from kafka_client import KafkaProducerClient
from generators import TransactionGenerator, ReviewGenerator

# Configure structured, professional logging
# This makes stdout highly readable and allows for easy cloud observability integration
logging.basicConfig(
    stream=sys.stdout,
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logger = logging.getLogger("DataProducer")

# Load environment variables (Redpanda credentials)
load_dotenv()

# Redpanda Kafka topic names
TRANSACTIONS_TOPIC = "transactions-topic"
REVIEWS_TOPIC = "reviews-topic"

def main():
    logger.info("=========================================")
    logger.info(" Starting Phase 1: Custom Data Generator ")
    logger.info("=========================================")
    
    # Initialize Redpanda Kafka Client
    try:
        producer = KafkaProducerClient()
    except Exception as e:
        logger.error("Data generator failed to start due to Kafka client error. Exiting.")
        return

    # Initialize Generators
    txn_gen = TransactionGenerator()
    rev_gen = ReviewGenerator()

    # Load sleep interval (Redpanda Trial has no strict daily limit)
    try:
        sleep_interval = float(os.getenv("SLEEP_INTERVAL_SECONDS", 18.0))
    except ValueError:
        sleep_interval = 18.0
        
    logger.info(f"Producing cycle: Wake up, push 2 messages, sleep for {sleep_interval}s.")
    logger.info("Press Ctrl+C to stop.")
    logger.info("=========================================")

    try:
        while True:
            # 1. Generate & Queue Transaction
            txn_payload = txn_gen.generate()
            producer.produce_message(
                topic=TRANSACTIONS_TOPIC,
                key=txn_payload["user_id"], # Logical partitioning
                value=txn_payload
            )
            logger.info(f"-> Queued Transaction: {txn_payload['transaction_id']}")

            # 2. Generate & Queue Review
            rev_payload = rev_gen.generate()
            producer.produce_message(
                topic=REVIEWS_TOPIC,
                key=rev_payload["product_id"], 
                value=rev_payload
            )
            logger.info(f"-> Queued Review: {rev_payload['review_id']}")

            # 3. Sleep
            # Pushing faster since Redpanda trial doesn't have a 10k msg/day limit.
            time.sleep(sleep_interval)

    except KeyboardInterrupt:
        logger.warning("KeyboardInterrupt (Ctrl+C) received. Initiating graceful shutdown...")
    except Exception as e:
        logger.error(f"Unexpected error in generating loop: {e}", exc_info=True)
    finally:
        # Crucial for Data Engineering: NEVER exit with data pending in local memory buffers.
        # This blocks until all outstanding messages are delivered to Redpanda.
        producer.flush()
        logger.info("Shutdown complete. All data strictly pushed to Redpanda Kafka.")

if __name__ == "__main__":
    main()
