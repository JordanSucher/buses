from kafka import KafkaProducer
from kafka.errors import KafkaError, KafkaTimeoutError
import time
import json
import logging

class KafkaProducerWrapper:
    def __init__(self, kafka_broker, topic):
        self.kafka_broker = kafka_broker
        self.topic = topic
        self.logger = logging.getLogger(__name__)
        self.producer = None
        self.connect_to_kafka()

    def connect_to_kafka(self):
        """Attempts to initialize Kafka producer with retries"""
        retries = 5
        for attempt in range(retries):
            try:
                self.producer = KafkaProducer(
                    bootstrap_servers=self.kafka_broker,
                    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                    key_serializer=str.encode
                )
                self.logger.info("Connected to Kafka successfully.")
                return
            except Exception as e:
                self.logger.warning(f"Kafka connection failed (attempt {attempt + 1}): {e}")
                time.sleep(2 ** attempt)  # Exponential backoff
        self.logger.error("Kafka connection failed after retries. Running in degraded mode.")

    def send(self, key, value):
        """Attempts to send a message, with reconnection logic if necessary"""
        if not self.producer:
            self.logger.warning("Kafka producer is not initialized. Attempting to reconnect...")
            self.connect_to_kafka()

        try:
            future = self.producer.send(self.topic, key=key, value=value)
            future.get(timeout=10)  # Blocking call to ensure message delivery
            self.logger.info(f"Message sent to {self.topic} for key {key}")
        except KafkaTimeoutError:
            self.logger.error("Kafka timeout. Message not delivered.")
        except KafkaError as e:
            self.logger.error(f"Kafka error: {e}")
            self.connect_to_kafka()  # Reconnect on failure

    def flush(self):
        """Ensures all messages are sent before shutdown"""
        if self.producer:
            self.producer.flush()
