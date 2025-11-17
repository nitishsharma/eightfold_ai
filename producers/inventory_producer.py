"""
Inventory Event Producer
Simulates inventory changes like stock updates, low stock alerts, etc.
"""

import json
import time
import random
import logging
import os
from datetime import datetime
from kafka import KafkaProducer
from typing import Dict, Any

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class InventoryProducer:
    """Produces inventory events to Kafka"""
    
    def __init__(self, bootstrap_servers: str = None):
        self.bootstrap_servers = bootstrap_servers or os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
        self.topic = 'inventory'
        self.producer = None
        # Track product stock levels
        self.product_stock = {f"prod_{i}": random.randint(0, 100) for i in range(1, 101)}
        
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
        """Generate a random inventory event"""
        event_types = ['stock_update', 'low_stock', 'out_of_stock', 'restock', 'reservation', 'release']
        event_type = random.choice(event_types)
        
        product_id = f"prod_{random.randint(1, 100)}"
        current_stock = self.product_stock.get(product_id, 0)
        
        event = {
            'event_type': event_type,
            'product_id': product_id,
            'timestamp': datetime.utcnow().isoformat(),
            'metadata': {}
        }
        
        if event_type == 'stock_update':
            change = random.randint(-10, 20)
            new_stock = max(0, current_stock + change)
            self.product_stock[product_id] = new_stock
            event['metadata'] = {
                'old_stock': current_stock,
                'new_stock': new_stock,
                'change': change
            }
        elif event_type == 'low_stock':
            new_stock = random.randint(1, 10)
            self.product_stock[product_id] = new_stock
            event['metadata'] = {
                'current_stock': new_stock,
                'threshold': 10
            }
        elif event_type == 'out_of_stock':
            self.product_stock[product_id] = 0
            event['metadata'] = {
                'current_stock': 0
            }
        elif event_type == 'restock':
            restock_amount = random.randint(50, 200)
            new_stock = current_stock + restock_amount
            self.product_stock[product_id] = new_stock
            event['metadata'] = {
                'restock_amount': restock_amount,
                'new_stock': new_stock
            }
        elif event_type == 'reservation':
            quantity = random.randint(1, 5)
            event['metadata'] = {
                'quantity': quantity,
                'order_id': f"order_{random.randint(10000, 99999)}"
            }
        elif event_type == 'release':
            quantity = random.randint(1, 3)
            event['metadata'] = {
                'quantity': quantity,
                'order_id': f"order_{random.randint(10000, 99999)}"
            }
        
        return event
    
    def produce(self, event: Dict[str, Any]):
        """Send event to Kafka"""
        try:
            key = event.get('product_id', 'unknown')
            future = self.producer.send(self.topic, key=key, value=event)
            future.get(timeout=10)
            logger.debug(f"Sent event: {event['event_type']} for product {event['product_id']}")
        except Exception as e:
            logger.error(f"Failed to send event: {e}")
    
    def run(self, interval: float = 2.0, test_mode: bool = False):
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
        
        logger.info(f"Starting inventory producer (interval: {interval}s)")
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
    parser.add_argument('--interval', type=float, default=2.0, help='Event production interval in seconds')
    args = parser.parse_args()
    
    producer = InventoryProducer()
    producer.run(interval=args.interval, test_mode=args.test)

