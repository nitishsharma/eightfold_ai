"""
Payment Event Producer
Simulates payment transactions like successful payments, failures, refunds, etc.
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


class PaymentProducer:
    """Produces payment events to Kafka"""
    
    def __init__(self, bootstrap_servers: str = None):
        self.bootstrap_servers = bootstrap_servers or os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
        self.topic = 'payments'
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
        """Generate a random payment event"""
        event_types = ['payment_success', 'payment_failed', 'refund', 'chargeback', 'subscription_renewal']
        event_type = random.choice(event_types)
        
        event = {
            'event_type': event_type,
            'transaction_id': f"txn_{random.randint(100000, 999999)}",
            'user_id': f"user_{random.randint(1000, 9999)}",
            'timestamp': datetime.utcnow().isoformat(),
            'metadata': {}
        }
        
        if event_type == 'payment_success':
            event['metadata'] = {
                'amount': round(random.uniform(10.0, 1000.0), 2),
                'currency': 'USD',
                'payment_method': random.choice(['credit_card', 'debit_card', 'paypal', 'wallet']),
                'order_id': f"order_{random.randint(10000, 99999)}"
            }
        elif event_type == 'payment_failed':
            event['metadata'] = {
                'amount': round(random.uniform(10.0, 1000.0), 2),
                'currency': 'USD',
                'failure_reason': random.choice(['insufficient_funds', 'card_declined', 'expired_card', 'network_error']),
                'order_id': f"order_{random.randint(10000, 99999)}"
            }
        elif event_type == 'refund':
            event['metadata'] = {
                'amount': round(random.uniform(10.0, 500.0), 2),
                'currency': 'USD',
                'original_transaction_id': f"txn_{random.randint(100000, 999999)}",
                'refund_reason': random.choice(['customer_request', 'defective_product', 'wrong_item'])
            }
        elif event_type == 'chargeback':
            event['metadata'] = {
                'amount': round(random.uniform(50.0, 500.0), 2),
                'currency': 'USD',
                'original_transaction_id': f"txn_{random.randint(100000, 999999)}",
                'chargeback_reason': random.choice(['fraud', 'unauthorized', 'product_not_received'])
            }
        elif event_type == 'subscription_renewal':
            event['metadata'] = {
                'amount': round(random.uniform(9.99, 99.99), 2),
                'currency': 'USD',
                'subscription_id': f"sub_{random.randint(1000, 9999)}",
                'billing_cycle': random.choice(['monthly', 'yearly'])
            }
        
        return event
    
    def produce(self, event: Dict[str, Any]):
        """Send event to Kafka"""
        try:
            key = event.get('transaction_id', 'unknown')
            future = self.producer.send(self.topic, key=key, value=event)
            future.get(timeout=10)
            logger.debug(f"Sent event: {event['event_type']} for transaction {event['transaction_id']}")
        except Exception as e:
            logger.error(f"Failed to send event: {e}")
    
    def run(self, interval: float = 3.0, test_mode: bool = False):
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
        
        logger.info(f"Starting payment producer (interval: {interval}s)")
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
    parser.add_argument('--interval', type=float, default=3.0, help='Event production interval in seconds')
    args = parser.parse_args()
    
    producer = PaymentProducer()
    producer.run(interval=args.interval, test_mode=args.test)

