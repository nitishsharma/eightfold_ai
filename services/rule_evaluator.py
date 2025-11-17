"""
Rule Evaluator Service
Independently scalable service that evaluates rules against events.
Publishes rule matches to action queue for action executors to process.
"""

import json
import os
import logging
import signal
import sys
import time
from kafka import KafkaConsumer, KafkaProducer
from typing import Dict, Any
from processor.rule_loader import RuleLoader

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class RuleEvaluator:
    """Service that evaluates rules against events"""
    
    def __init__(self):
        self.bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
        self.rule_loader = RuleLoader()
        self.rules = {}
        self.consumers = {}
        self.producer = None
        self.action_queue_topic = os.getenv('ACTION_QUEUE_TOPIC', 'action_queue')
        self.running = False
        self.instance_id = os.getenv('INSTANCE_ID', f'evaluator_{os.getpid()}')
        
    def load_rules(self):
        """Load all rules from registry"""
        logger.info(f"[{self.instance_id}] Loading rules...")
        self.rules = self.rule_loader.load_rules()
        
        if not self.rules:
            logger.warning(f"[{self.instance_id}] No rules loaded. Check rule_registry.json configuration.")
    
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
                    group_id=f'rule_evaluator_{topic}_{self.instance_id}',
                    consumer_timeout_ms=1000,
                    api_version=(0, 10, 1)
                )
                logger.info(f"[{self.instance_id}] Created consumer for topic: {topic}")
                return consumer
            except Exception as e:
                if attempt < max_retries - 1:
                    logger.warning(f"[{self.instance_id}] Failed to create consumer for {topic} (attempt {attempt + 1}/{max_retries}): {e}. Retrying in {retry_delay}s...")
                    time.sleep(retry_delay)
                else:
                    logger.error(f"[{self.instance_id}] Failed to create consumer for {topic} after {max_retries} attempts: {e}")
                    raise
    
    def create_producer(self, max_retries: int = 5, retry_delay: int = 5):
        """Create Kafka producer for publishing rule matches"""
        for attempt in range(max_retries):
            try:
                self.producer = KafkaProducer(
                    bootstrap_servers=self.bootstrap_servers,
                    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                    key_serializer=lambda k: k.encode('utf-8') if k else None,
                    api_version=(0, 10, 1),
                    retry_backoff_ms=100
                )
                logger.info(f"[{self.instance_id}] Created producer for action queue")
                return
            except Exception as e:
                if attempt < max_retries - 1:
                    logger.warning(f"[{self.instance_id}] Failed to create producer (attempt {attempt + 1}/{max_retries}): {e}. Retrying in {retry_delay}s...")
                    time.sleep(retry_delay)
                else:
                    logger.error(f"[{self.instance_id}] Failed to create producer after {max_retries} attempts: {e}")
                    raise
    
    def evaluate_rules(self, topic: str, event: Dict[str, Any]):
        """Evaluate all rules for a topic against an event"""
        rules = self.rules.get(topic, [])
        
        if not rules:
            logger.debug(f"[{self.instance_id}] No rules configured for topic: {topic}")
            return
        
        for rule in rules:
            try:
                # Get rule name
                rule_name = rule.id if hasattr(rule, 'id') else rule.__class__.__name__
                
                # For declarative rules, evaluate conditions directly without executing actions
                # This allows us to separate evaluation from execution
                if hasattr(rule, 'evaluate_conditions_only'):
                    # Declarative rule - evaluate conditions only
                    conditions_met = rule.evaluate_conditions_only(event)
                    
                    if conditions_met:
                        # Conditions met, publish to action queue
                        self.publish_rule_match(topic, rule, event, rule_name)
                        logger.info(f"[{self.instance_id}] Rule {rule_name} matched for event {event.get('event_type', 'unknown')}")
                    else:
                        logger.debug(f"[{self.instance_id}] Rule {rule_name} conditions not met for event {event.get('event_type', 'unknown')}")
                elif hasattr(rule, 'condition_evaluator') and hasattr(rule, 'conditions'):
                    # Fallback for declarative rules without evaluate_conditions_only method
                    if not rule.enabled:
                        logger.debug(f"[{self.instance_id}] Rule {rule_name} is disabled, skipping")
                        continue
                    
                    conditions_met = rule.condition_evaluator.evaluate_conditions(rule.conditions, event)
                    
                    if conditions_met:
                        # Conditions met, publish to action queue
                        self.publish_rule_match(topic, rule, event, rule_name)
                        logger.info(f"[{self.instance_id}] Rule {rule_name} matched for event {event.get('event_type', 'unknown')}")
                    else:
                        logger.debug(f"[{self.instance_id}] Rule {rule_name} conditions not met for event {event.get('event_type', 'unknown')}")
                else:
                    # Python rule - use existing process method but intercept actions
                    # For now, we'll let it process but try to extract actions
                    result = rule.process(event)
                    
                    if result:
                        # Rule matched, publish to action queue
                        # Note: Python rules execute actions directly, so we log this
                        logger.info(f"[{self.instance_id}] Python rule {rule_name} executed (actions run inline)")
                        # We could still publish for monitoring, but actions already executed
                        # self.publish_rule_match(topic, rule, event, rule_name)
                    
            except Exception as e:
                rule_name = rule.id if hasattr(rule, 'id') else rule.__class__.__name__
                logger.error(f"[{self.instance_id}] Error evaluating rule {rule_name}: {e}", exc_info=True)
    
    def publish_rule_match(self, topic: str, rule: Any, event: Dict[str, Any], rule_name: str):
        """Publish rule match to action queue"""
        try:
            # Extract rule configuration
            if hasattr(rule, 'actions'):
                # Declarative rule
                actions = rule.actions
                rule_id = rule.id
                rule_priority = getattr(rule, 'priority', 0)
            elif hasattr(rule, '_config'):
                # Declarative rule with config
                rule_config = rule._config
                actions = rule_config.get('actions', [])
                rule_id = rule_config.get('id', rule_name)
                rule_priority = rule_config.get('priority', 0)
            else:
                # Python rule - create a generic action that logs
                # In production, Python rules should be migrated to YAML or
                # should publish their own action messages
                actions = [{'type': 'log', 'message': f'Rule {rule_name} matched', 'event_type': event.get('event_type')}]
                rule_id = rule_name
                rule_priority = 0
            
            # Create action queue message
            action_message = {
                'rule_id': rule_id,
                'rule_name': rule_name,
                'priority': rule_priority,
                'source_topic': topic,
                'event': event,
                'actions': actions,
                'evaluated_by': self.instance_id,
                'timestamp': event.get('timestamp')
            }
            
            # Publish to action queue
            key = f"{rule_id}_{event.get('event_type', 'unknown')}"
            future = self.producer.send(self.action_queue_topic, key=key, value=action_message)
            future.get(timeout=10)
            
            logger.debug(f"[{self.instance_id}] Published rule match to action queue: {rule_id}")
            
        except Exception as e:
            logger.error(f"[{self.instance_id}] Error publishing rule match: {e}", exc_info=True)
    
    def consume_topic(self, topic: str):
        """Consume events from a single topic"""
        consumer = self.create_consumer(topic)
        
        logger.info(f"[{self.instance_id}] Starting to consume from topic: {topic}")
        
        try:
            while self.running:
                message_pack = consumer.poll(timeout_ms=1000)
                
                for topic_partition, messages in message_pack.items():
                    for message in messages:
                        try:
                            event = message.value
                            logger.debug(f"[{self.instance_id}] Received event from {topic}: {event.get('event_type', 'unknown')}")
                            self.evaluate_rules(topic, event)
                        except Exception as e:
                            logger.error(f"[{self.instance_id}] Error processing message: {e}", exc_info=True)
                            
        except Exception as e:
            logger.error(f"[{self.instance_id}] Error consuming from topic {topic}: {e}", exc_info=True)
        finally:
            consumer.close()
            logger.info(f"[{self.instance_id}] Stopped consuming from topic: {topic}")
    
    def start(self):
        """Start the rule evaluator service"""
        self.load_rules()
        
        if not self.rules:
            logger.error(f"[{self.instance_id}] No rules to process. Exiting.")
            return
        
        self.create_producer()
        self.running = True
        
        # Start consuming from all configured topics
        import threading
        
        threads = []
        for topic in self.rules.keys():
            thread = threading.Thread(target=self.consume_topic, args=(topic,), daemon=True)
            thread.start()
            threads.append(thread)
            logger.info(f"[{self.instance_id}] Started consumer thread for topic: {topic}")
        
        logger.info(f"[{self.instance_id}] Rule evaluator started. Waiting for events...")
        
        # Wait for all threads
        try:
            for thread in threads:
                thread.join()
        except KeyboardInterrupt:
            logger.info(f"[{self.instance_id}] Received shutdown signal...")
            self.stop()
    
    def stop(self):
        """Stop the rule evaluator service"""
        logger.info(f"[{self.instance_id}] Stopping rule evaluator...")
        self.running = False
        if self.producer:
            self.producer.flush(timeout=10)
            self.producer.close()


def signal_handler(sig, frame):
    """Handle shutdown signals"""
    logger.info("Received interrupt signal")
    sys.exit(0)


if __name__ == '__main__':
    # Register signal handlers
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    evaluator = RuleEvaluator()
    try:
        evaluator.start()
    except Exception as e:
        logger.error(f"Fatal error: {e}", exc_info=True)
        sys.exit(1)

