"""
Action Executor Service
Independently scalable service that executes actions from the action queue.
Consumes rule matches and executes their actions.
"""

import json
import os
import logging
import signal
import sys
import time
from kafka import KafkaConsumer
from typing import Dict, Any
from processor.action_executor import ActionExecutor

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class ActionExecutorService:
    """Service that executes actions from the action queue"""
    
    def __init__(self):
        self.bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
        self.action_queue_topic = os.getenv('ACTION_QUEUE_TOPIC', 'action_queue')
        self.consumer = None
        self.action_executor = ActionExecutor()
        self.running = False
        self.instance_id = os.getenv('INSTANCE_ID', f'executor_{os.getpid()}')
        
    def create_consumer(self, max_retries: int = 5, retry_delay: int = 5) -> KafkaConsumer:
        """Create a Kafka consumer for action queue with retry logic"""
        for attempt in range(max_retries):
            try:
                consumer = KafkaConsumer(
                    self.action_queue_topic,
                    bootstrap_servers=self.bootstrap_servers,
                    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                    key_deserializer=lambda k: k.decode('utf-8') if k else None,
                    auto_offset_reset='latest',
                    enable_auto_commit=True,
                    group_id=f'action_executor_{self.instance_id}',
                    consumer_timeout_ms=1000,
                    api_version=(0, 10, 1)
                )
                logger.info(f"[{self.instance_id}] Created consumer for action queue")
                return consumer
            except Exception as e:
                if attempt < max_retries - 1:
                    logger.warning(f"[{self.instance_id}] Failed to create consumer (attempt {attempt + 1}/{max_retries}): {e}. Retrying in {retry_delay}s...")
                    time.sleep(retry_delay)
                else:
                    logger.error(f"[{self.instance_id}] Failed to create consumer after {max_retries} attempts: {e}")
                    raise
    
    def execute_actions(self, action_message: Dict[str, Any]):
        """Execute actions from a rule match"""
        try:
            rule_id = action_message.get('rule_id')
            rule_name = action_message.get('rule_name')
            actions = action_message.get('actions', [])
            event = action_message.get('event', {})
            evaluated_by = action_message.get('evaluated_by', 'unknown')
            
            logger.info(f"[{self.instance_id}] Executing {len(actions)} actions for rule {rule_id} (evaluated by {evaluated_by})")
            
            # Execute all actions
            success = self.action_executor.execute_actions(actions, event)
            
            if success:
                logger.info(f"[{self.instance_id}] Successfully executed actions for rule {rule_id}")
            else:
                logger.warning(f"[{self.instance_id}] Some actions failed for rule {rule_id}")
            
            return success
            
        except Exception as e:
            logger.error(f"[{self.instance_id}] Error executing actions: {e}", exc_info=True)
            return False
    
    def start(self):
        """Start the action executor service"""
        self.consumer = self.create_consumer()
        self.running = True
        
        logger.info(f"[{self.instance_id}] Action executor started. Waiting for actions...")
        
        try:
            while self.running:
                message_pack = self.consumer.poll(timeout_ms=1000)
                
                for topic_partition, messages in message_pack.items():
                    for message in messages:
                        try:
                            action_message = message.value
                            logger.debug(f"[{self.instance_id}] Received action message for rule: {action_message.get('rule_id', 'unknown')}")
                            self.execute_actions(action_message)
                        except Exception as e:
                            logger.error(f"[{self.instance_id}] Error processing action message: {e}", exc_info=True)
                            
        except Exception as e:
            logger.error(f"[{self.instance_id}] Error consuming from action queue: {e}", exc_info=True)
        finally:
            if self.consumer:
                self.consumer.close()
            logger.info(f"[{self.instance_id}] Stopped action executor")
    
    def stop(self):
        """Stop the action executor service"""
        logger.info(f"[{self.instance_id}] Stopping action executor...")
        self.running = False
        if self.consumer:
            self.consumer.close()


def signal_handler(sig, frame):
    """Handle shutdown signals"""
    logger.info("Received interrupt signal")
    sys.exit(0)


if __name__ == '__main__':
    # Register signal handlers
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    executor = ActionExecutorService()
    try:
        executor.start()
    except Exception as e:
        logger.error(f"Fatal error: {e}", exc_info=True)
        sys.exit(1)

