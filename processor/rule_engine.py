"""
Rule Engine
Main event processing engine that consumes events from Kafka topics
and executes applicable rules.
"""

import json
import os
import logging
import signal
import sys
import time
from kafka import KafkaConsumer
from typing import Dict, Any, List
from processor.rule_loader import RuleLoader

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class RuleEngine:
    """Main rule execution engine"""
    
    def __init__(self):
        self.bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
        self.rule_loader = RuleLoader()
        self.rules = {}
        self.consumers = {}
        self.running = False
        
    def load_rules(self):
        """Load all rules from registry"""
        logger.info("Loading rules...")
        self.rules = self.rule_loader.load_rules()
        
        if not self.rules:
            logger.warning("No rules loaded. Check rule_registry.json configuration.")
        
    def create_consumer(self, topic: str, max_retries: int = 5, retry_delay: int = 5) -> KafkaConsumer:
        """Create a Kafka consumer for a topic with retry logic"""
        for attempt in range(max_retries):
            try:
                consumer = KafkaConsumer(
                    topic,
                    bootstrap_servers=self.bootstrap_servers,
                    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                    key_deserializer=lambda k: k.decode('utf-8') if k else None,
                    auto_offset_reset='latest',
                    enable_auto_commit=True,
                    group_id=f'rule_engine_{topic}',
                    consumer_timeout_ms=1000,  # Timeout for polling
                    api_version=(0, 10, 1)
                )
                logger.info(f"Created consumer for topic: {topic}")
                return consumer
            except Exception as e:
                if attempt < max_retries - 1:
                    logger.warning(f"Failed to create consumer for {topic} (attempt {attempt + 1}/{max_retries}): {e}. Retrying in {retry_delay}s...")
                    time.sleep(retry_delay)
                else:
                    logger.error(f"Failed to create consumer for {topic} after {max_retries} attempts: {e}")
                    raise
    
    def process_event(self, topic: str, event: Dict[str, Any]):
        """Process a single event through all applicable rules"""
        rules = self.rules.get(topic, [])
        
        if not rules:
            logger.debug(f"No rules configured for topic: {topic}")
            return
        
        for rule in rules:
            try:
                # Get rule name (handle both Python and YAML rules)
                rule_name = rule.id if hasattr(rule, 'id') else rule.__class__.__name__
                logger.debug(f"Executing rule {rule_name} on event: {event.get('event_type', 'unknown')}")
                result = rule.process(event)
                if result:
                    logger.info(f"Rule {rule_name} executed successfully for event {event.get('event_type')}")
                else:
                    logger.debug(f"Rule {rule_name} did not trigger for event {event.get('event_type')}")
            except Exception as e:
                rule_name = rule.id if hasattr(rule, 'id') else rule.__class__.__name__
                logger.error(f"Error executing rule {rule_name}: {e}", exc_info=True)
    
    def consume_topic(self, topic: str):
        """Consume events from a single topic"""
        consumer = self.create_consumer(topic)
        
        logger.info(f"Starting to consume from topic: {topic}")
        
        try:
            while self.running:
                message_pack = consumer.poll(timeout_ms=1000)
                
                for topic_partition, messages in message_pack.items():
                    for message in messages:
                        try:
                            event = message.value
                            logger.debug(f"Received event from {topic}: {event.get('event_type', 'unknown')}")
                            self.process_event(topic, event)
                        except Exception as e:
                            logger.error(f"Error processing message: {e}", exc_info=True)
                            
        except Exception as e:
            logger.error(f"Error consuming from topic {topic}: {e}", exc_info=True)
        finally:
            consumer.close()
            logger.info(f"Stopped consuming from topic: {topic}")
    
    def start(self):
        """Start the rule engine"""
        self.load_rules()
        
        if not self.rules:
            logger.error("No rules to process. Exiting.")
            return
        
        self.running = True
        
        # Start consuming from all configured topics
        import threading
        
        threads = []
        for topic in self.rules.keys():
            thread = threading.Thread(target=self.consume_topic, args=(topic,), daemon=True)
            thread.start()
            threads.append(thread)
            logger.info(f"Started consumer thread for topic: {topic}")
        
        logger.info("Rule engine started. Waiting for events...")
        
        # Wait for all threads
        try:
            for thread in threads:
                thread.join()
        except KeyboardInterrupt:
            logger.info("Received shutdown signal...")
            self.stop()
    
    def stop(self):
        """Stop the rule engine"""
        logger.info("Stopping rule engine...")
        self.running = False


def signal_handler(sig, frame):
    """Handle shutdown signals"""
    logger.info("Received interrupt signal")
    sys.exit(0)


if __name__ == '__main__':
    # Register signal handlers
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    engine = RuleEngine()
    try:
        engine.start()
    except Exception as e:
        logger.error(f"Fatal error: {e}", exc_info=True)
        sys.exit(1)

