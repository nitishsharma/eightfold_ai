"""
User Activity Event Producer
Simulates user activities like page views, cart additions, searches, etc.
"""

import json
import time
import random
import logging
import os
import sys
from datetime import datetime
from kafka import KafkaProducer
from typing import Dict, Any

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class UserActivityProducer:
    """Produces user activity events to Kafka"""
    
    def __init__(self, bootstrap_servers: str = None):
        self.bootstrap_servers = bootstrap_servers or os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
        self.topic = 'user_activity'
        self.producer = None
        
    def connect(self, max_retries: int = 5, retry_delay: int = 5):
        """Initialize Kafka producer with retry logic"""
        for attempt in range(max_retries):
            try:
                self.producer = KafkaProducer(
                    bootstrap_servers=self.bootstrap_servers,
                    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                    key_serializer=lambda k: k.encode('utf-8') if k else None,
                    api_version=(0, 10, 1),
                    retry_backoff_ms=100
                )
                logger.info(f"Connected to Kafka at {self.bootstrap_servers}")
                return
            except Exception as e:
                if attempt < max_retries - 1:
                    logger.warning(f"Failed to connect to Kafka (attempt {attempt + 1}/{max_retries}): {e}. Retrying in {retry_delay}s...")
                    time.sleep(retry_delay)
                else:
                    logger.error(f"Failed to connect to Kafka after {max_retries} attempts: {e}")
                    raise
    
    def generate_event(self) -> Dict[str, Any]:
        """Generate a random user activity event"""
        activities = ['page_view', 'add_to_cart', 'remove_from_cart', 'search', 'product_view', 'checkout_start']
        activity = random.choice(activities)
        
        event = {
            'event_type': activity,
            'user_id': f"user_{random.randint(1000, 9999)}",
            'session_id': f"session_{random.randint(10000, 99999)}",
            'timestamp': datetime.utcnow().isoformat(),
            'metadata': {}
        }
        
        if activity == 'add_to_cart':
            event['metadata'] = {
                'product_id': f"prod_{random.randint(1, 100)}",
                'quantity': random.randint(1, 5),
                'price': round(random.uniform(10.0, 500.0), 2)
            }
        elif activity == 'product_view':
            event['metadata'] = {
                'product_id': f"prod_{random.randint(1, 100)}",
                'category': random.choice(['electronics', 'clothing', 'books', 'home'])
            }
        elif activity == 'search':
            event['metadata'] = {
                'query': random.choice(['laptop', 'shoes', 'book', 'phone', 'headphones']),
                'results_count': random.randint(0, 100)
            }
        
        return event
    
    def produce(self, event: Dict[str, Any]):
        """Send event to Kafka"""
        try:
            key = event.get('user_id', 'unknown')
            future = self.producer.send(self.topic, key=key, value=event)
            future.get(timeout=10)
            logger.debug(f"Sent event: {event['event_type']} for user {event['user_id']}")
        except Exception as e:
            logger.error(f"Failed to send event: {e}")
    
    def run(self, interval: float = 1.0, test_mode: bool = False):
        """Continuously produce events"""
        self.connect()
        
        if test_mode:
            logger.info("Running in test mode - producing 10 events")
            try:
                for i in range(10):
                    event = self.generate_event()
                    self.produce(event)
                    time.sleep(0.5)
                # Flush to ensure all messages are sent before closing
                if self.producer:
                    self.producer.flush(timeout=10)
                logger.info("Test mode complete")
            finally:
                # Ensure producer is properly closed
                if self.producer:
                    self.producer.close(timeout=10)
            return
        
        logger.info(f"Starting user activity producer (interval: {interval}s)")
        try:
            while True:
                event = self.generate_event()
                self.produce(event)
                time.sleep(interval)
        except KeyboardInterrupt:
            logger.info("Stopping producer...")
        finally:
            if self.producer:
                self.producer.close()


if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument('--test', action='store_true', help='Run in test mode')
    parser.add_argument('--interval', type=float, default=1.0, help='Event production interval in seconds')
    args = parser.parse_args()
    
    producer = UserActivityProducer()
    producer.run(interval=args.interval, test_mode=args.test)

