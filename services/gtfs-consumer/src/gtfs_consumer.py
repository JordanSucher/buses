from dataclasses import dataclass
import json
import logging
import os
import time
from typing import Optional
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from google.transit.gtfs_realtime_pb2 import FeedMessage
from kafka import KafkaProducer
from kafka_producer import KafkaProducerWrapper
from dotenv import load_dotenv
import hashlib
from prometheus_client import start_http_server, Counter, Histogram

# Load environment variables from .env file
load_dotenv()

# Counter for total GTFS events processed
gtfs_events_total = Counter("gtfs_events_total", "Total number of GTFS events processed")

# Histogram for GTFS message processing time
gtfs_processing_time = Histogram("gtfs_processing_time_seconds", "Time taken to process each GTFS event")

# Counter for GTFS parsing errors
gtfs_parse_errors_total = Counter("gtfs_parse_errors_total", "Total number of GTFS parsing errors", ["error_type"])

# Counter for GTFS fetch failures
gtfs_fetch_failures_total = Counter("gtfs_fetch_failures_total", "Total number of GTFS feed fetch failures")

# Counter for Kafka produce failures
gtfs_kafka_produce_failures_total = Counter("gtfs_kafka_produce_failures_total", "Total number of failed Kafka message publishes")

# Counter for positions skipped because the vehicle hasn't reported since the last poll
gtfs_unchanged_skipped_total = Counter("gtfs_unchanged_skipped_total", "Vehicle positions skipped because their timestamp had not changed")

# Start the Prometheus metrics server on port 8003
start_http_server(8003)

@dataclass
class Config:
    """Configuration for GTFS consumer"""
    feed_url: str 
    api_key: str
    kafka_broker: str
    kafka_topic: str
    poll_interval: int = 5
    
    @classmethod
    def from_env(cls):
        """Load config from environment variables"""

        base_url = os.getenv('GTFS_FEED_URL', 'https://gtfsrt.prod.obanyc.com/vehiclePositions')
        api_key = os.getenv('GTFS_API_KEY', '')

        # Ensure API key is appended correctly
        if '?' in base_url:
            url_with_key = f"{base_url}&key={api_key}"
        else:
            url_with_key = f"{base_url}?key={api_key}"

        return cls(
            feed_url=url_with_key,
            api_key=os.getenv('GTFS_API_KEY', ''),
            kafka_broker=os.getenv('KAFKA_BROKER', 'kafka:9092'),
            kafka_topic=os.getenv('KAFKA_TOPIC', 'raw.transit.vehicle_positions'),
            poll_interval=int(os.getenv('POLL_INTERVAL', '5'))
        )

class GTFSConsumer:
    def __init__(self, config: Config):
        self.config = config
        self.logger = logging.getLogger(__name__)
        
        # Set up HTTP session with retries
        self.session = requests.Session()
        retries = Retry(total=3, backoff_factor=0.5)
        self.session.mount('http://', HTTPAdapter(max_retries=retries))
        self.session.mount('https://', HTTPAdapter(max_retries=retries))
        
        # Set up Kafka producer
        self.producer = KafkaProducerWrapper(self.config.kafka_broker, self.config.kafka_topic)

        # The MTA feed only refreshes about every 30s, but we poll every few
        # seconds; ~70% of vehicles are unchanged between polls. Remember each
        # vehicle's last report time and only publish new positions.
        self.last_timestamp = {}

    def fetch_feed(self) -> FeedMessage:
        """Fetch and parse GTFS realtime feed"""
        headers = {'x-api-key': self.config.api_key} if self.config.api_key else {}
        try:
            response = self.session.get(self.config.feed_url, headers=headers, timeout=10)
            response.raise_for_status()
            
            feed = FeedMessage()
            feed.ParseFromString(response.content)
            return feed
        except requests.RequestException as e:
            gtfs_fetch_failures_total.inc()
            self.logger.error(f"Failed to fetch GTFS feed: {e}")
            return None

    def should_send_trip(self, trip_id: str, sample_percentage: int = 10) -> bool:
        """
        Returns True if the given trip_id should be processed,
        based on a deterministic hash-based sampling.
        
        :param trip_id: The trip identifier from the update.
        :param sample_percentage: The percentage of trips to include (0-100).
        """
        # Compute an MD5 hash of the trip_id
        hash_value = hashlib.md5(trip_id.encode('utf-8')).hexdigest()
        # Convert the hexadecimal hash to an integer
        hash_int = int(hash_value, 16)
        # Use modulus to select a sample: if the value modulo 100 is less than sample_percentage,
        # we process this trip.
        return (hash_int % 100) < sample_percentage


    def process_vehicle_updates(self, feed: FeedMessage):
        """Extract vehicle positions and send to Kafka"""
        for entity in feed.entity:
            if entity.HasField('vehicle'):
                vehicle = entity.vehicle
                
                if not vehicle.vehicle.id:
                    gtfs_parse_errors_total.labels(error_type="missing_vehicle_id").inc()
                    self.logger.error(f"Parse Error: Missing vehicle ID - Data: {entity}")
                    continue  


                if not vehicle.trip.trip_id:
                    gtfs_parse_errors_total.labels(error_type="missing_trip_id").inc()
                    self.logger.error(f"Parse Error: Missing trip ID - Data: {entity}")
                    continue  # Skip malformed updates

               # if not self.should_send_trip(vehicle.trip.trip_id, 30):
               #     continue # Sample x% of trips for debugging

                if self.last_timestamp.get(vehicle.vehicle.id) == vehicle.timestamp:
                    gtfs_unchanged_skipped_total.inc()
                    continue
                self.last_timestamp[vehicle.vehicle.id] = vehicle.timestamp

                start_time = time.time()

                # Convert to a flat dict for easier processing
                update = {
                    'id': vehicle.vehicle.id,
                    'timestamp': vehicle.timestamp,
                    'trip_id': vehicle.trip.trip_id,
                    'route_id': vehicle.trip.route_id,
                    'latitude': vehicle.position.latitude,
                    'longitude': vehicle.position.longitude,
                    'bearing': vehicle.position.bearing,
                    'speed': vehicle.position.speed if vehicle.position.HasField('speed') else None,
                    'stop_id': vehicle.stop_id if vehicle.HasField('stop_id') else None,
                    'current_status': vehicle.current_status if vehicle.HasField('current_status') else None
                }

                gtfs_events_total.inc()

                try:
                    self.producer.send(vehicle.vehicle.id, update)
                    self.logger.info(f"Sent vehicle position update for {vehicle.vehicle.id}")
                except Exception as e:
                    gtfs_kafka_produce_failures_total.inc()  # Track Kafka failure
                    self.logger.error(f"Failed to send Kafka message: {e}")

                gtfs_processing_time.observe(time.time() - start_time)



    def run(self):
        """Main polling loop"""
        self.logger.info("Starting GTFS consumer...")
        
        while True:
            try:
                feed = self.fetch_feed()
                if feed:
                    self.process_vehicle_updates(feed)
                    self.producer.flush()
                
                time.sleep(self.config.poll_interval)
                
            except Exception as e:
                self.logger.error(f"Error processing feed: {e}", exc_info=True)
                time.sleep(10)  # Brief pause before retry

def main():
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    
    config = Config.from_env()
    consumer = GTFSConsumer(config)
    consumer.run()

if __name__ == "__main__":
    main()
