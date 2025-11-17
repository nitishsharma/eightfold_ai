"""
Low Stock Alert Rule
Sends an alert when inventory stock falls below a threshold.
"""

import logging
from typing import Dict, Any
import sys
import os

# Add parent directory to path to import utils
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
from utils.action_mock import ActionMock

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class Rule:
    """Rule that alerts when inventory is low"""
    
    def __init__(self, threshold: int = 10):
        self.threshold = threshold
        self.action_mock = ActionMock()
        logger.info(f"Low Stock Alert Rule initialized with threshold: {threshold}")
    
    def process(self, event: Dict[str, Any]) -> bool:
        """
        Process inventory events.
        Triggers when stock is low or out of stock.
        """
        try:
            event_type = event.get('event_type')
            product_id = event.get('product_id')
            metadata = event.get('metadata', {})
            
            if not product_id:
                logger.warning(f"Missing product_id in event: {event}")
                return False
            
            # Check for low stock or out of stock events
            if event_type == 'low_stock':
                current_stock = metadata.get('current_stock', 0)
                
                if current_stock <= self.threshold:
                    logger.warning(f"Low stock alert for product {product_id}: {current_stock} units remaining")
                    
                    # Send alert email to inventory manager
                    email_subject = f"Low Stock Alert: Product {product_id}"
                    email_body = f"Product {product_id} has only {current_stock} units in stock. Please restock soon."
                    
                    self.action_mock.send_email(
                        to='inventory-manager@example.com',
                        subject=email_subject,
                        body=email_body
                    )
                    
                    # Also send push notification
                    self.action_mock.send_push_notification(
                        user_id='inventory-manager',
                        title='Low Stock Alert',
                        message=f"Product {product_id} is running low: {current_stock} units"
                    )
                    
                    return True
                    
            elif event_type == 'out_of_stock':
                logger.error(f"Out of stock alert for product {product_id}")
                
                # Send urgent alert
                email_subject = f"URGENT: Out of Stock - Product {product_id}"
                email_body = f"Product {product_id} is now out of stock. Immediate action required!"
                
                self.action_mock.send_email(
                    to='inventory-manager@example.com',
                    subject=email_subject,
                    body=email_body
                )
                
                # Send SMS for urgent alerts
                self.action_mock.send_sms(
                    to='+1234567890',
                    message=f"URGENT: Product {product_id} is out of stock!"
                )
                
                return True
            
            return False
            
        except Exception as e:
            logger.error(f"Error processing low stock alert rule: {e}", exc_info=True)
            return False

