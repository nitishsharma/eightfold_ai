"""
Cart Reminder Rule
Sends a reminder email 24 hours after a user adds an item to cart.
"""

import logging
from datetime import datetime, timedelta
from typing import Dict, Any
import sys
import os

# Add parent directory to path to import utils
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
from utils.action_mock import ActionMock

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class Rule:
    """Rule that schedules a reminder when item is added to cart"""
    
    def __init__(self):
        self.action_mock = ActionMock()
        logger.info("Cart Reminder Rule initialized")
    
    def process(self, event: Dict[str, Any]) -> bool:
        """
        Process user activity events.
        Triggers when event_type is 'add_to_cart'
        """
        try:
            # Check if this is an add_to_cart event
            if event.get('event_type') != 'add_to_cart':
                return False
            
            user_id = event.get('user_id')
            metadata = event.get('metadata', {})
            product_id = metadata.get('product_id')
            quantity = metadata.get('quantity', 1)
            
            if not user_id or not product_id:
                logger.warning(f"Missing required fields in event: {event}")
                return False
            
            # Schedule reminder for 24 hours later
            # In production, this would use a task scheduler (Celery, etc.)
            # For now, we'll mock it
            reminder_time = datetime.utcnow() + timedelta(hours=24)
            
            logger.info(f"User {user_id} added {quantity} of product {product_id} to cart. Scheduling reminder for {reminder_time}")
            
            # Mock scheduling a task
            self.action_mock.schedule_task(
                task_name='cart_reminder',
                delay_seconds=86400,  # 24 hours
                payload={
                    'user_id': user_id,
                    'product_id': product_id,
                    'quantity': quantity,
                    'reminder_time': reminder_time.isoformat()
                }
            )
            
            # In a real system, the scheduled task would send the email after 24 hours
            # For demonstration, we'll also log what the email would contain
            email_subject = "Don't forget your cart items!"
            email_body = f"Hi! You added {quantity} item(s) to your cart 24 hours ago. Complete your purchase now!"
            
            logger.info(f"[SCHEDULED] Email will be sent to user {user_id} at {reminder_time}: {email_subject}")
            
            return True
            
        except Exception as e:
            logger.error(f"Error processing cart reminder rule: {e}", exc_info=True)
            return False

