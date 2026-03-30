import os
import json
import logging
from confluent_kafka import Producer

# Configure module-level logger
logger = logging.getLogger(__name__)

class KafkaProducerClient:
    """
    A robust wrapper around confluent_kafka.Producer.
    Includes connection logic for Redpanda Cloud Serverless Kafka and delivery reports.
    """
    def __init__(self):
        bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
        sasl_username = os.getenv("KAFKA_SASL_USERNAME")
        sasl_password = os.getenv("KAFKA_SASL_PASSWORD")

        if not all([bootstrap_servers, sasl_username, sasl_password]):
            logger.error("Missing Kafka credentials in environment variables.")
            raise ValueError(
                "Ensure KAFKA_BOOTSTRAP_SERVERS, KAFKA_SASL_USERNAME, "
                "and KAFKA_SASL_PASSWORD are set in the .env file."
            )

        conf = {
            'bootstrap.servers': bootstrap_servers,
            'security.protocol': 'SASL_SSL',
            'sasl.mechanisms': 'SCRAM-SHA-256', # Redpanda typically supports SCRAM-SHA-256
            'sasl.username': sasl_username,
            'sasl.password': sasl_password,
            # Let the producer retry automatically a few times before failing
            'retries': 3,
            'client.id': 'python-fraud-generator'
        }

        logger.info("Initializing Kafka Producer...")
        try:
            self.producer = Producer(conf)
            logger.info("Kafka Producer initialized successfully.")
        except Exception as e:
            logger.error(f"Failed to create producer: {e}", exc_info=True)
            raise

    def delivery_report(self, err, msg):
        """ Callback triggered by Kafka once a message has been successfully produced or failed. """
        if err is not None:
            logger.error(f"Message delivery failed for topic {msg.topic()} [{msg.partition()}]: {err}")
        else:
            logger.debug(f"Message delivered to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}")

    def produce_message(self, topic: str, key: str, value: dict):
        """ Asynchronously produce a message to the specified topic. """
        try:
            # Produce the message
            self.producer.produce(
                topic=topic,
                key=key.encode('utf-8') if key else None,
                value=json.dumps(value).encode('utf-8'),
                callback=self.delivery_report
            )
            # Trigger any available delivery report callbacks from previous produce() calls
            self.producer.poll(0)
            logger.debug(f"Pushed message to local buffer for topic: {topic}")
            
        except BufferError:
            logger.warning("Local Kafka producer queue is full. Blocking until space is available...")
            self.producer.poll(1)
            # Recursive retry
            self.produce_message(topic, key, value)
        except Exception as e:
            logger.error(f"Exception while queuing message for topic {topic}: {e}", exc_info=True)

    def flush(self):
        """ Ensure all messages in buffer are sent to Kafka before shutdown. """
        logger.info("Flushing Kafka Producer buffer (ensuring zero data loss)...")
        # Blocks until all messages are delivered
        self.producer.flush()
        logger.info("Kafka buffer flushed cleanly.")
