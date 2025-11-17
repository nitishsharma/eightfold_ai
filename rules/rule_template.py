"""
Rule Template
Copy this file to create a new rule. Follow the structure below.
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
    """
    Rule class template.
    
    Rules must:
    1. Have a class named 'Rule'
    2. Implement a process(event) method that returns bool
    3. Return True if rule executed, False otherwise
    """
    
    def __init__(self):
        """Initialize rule with any configuration needed"""
        self.action_mock = ActionMock()
        logger.info("Rule initialized")
    
    def process(self, event: Dict[str, Any]) -> bool:
        """
        Process an event.
        
        Args:
            event: Dictionary containing event data with keys:
                - event_type: Type of event (e.g., 'add_to_cart', 'payment_success')
                - timestamp: ISO format timestamp
                - metadata: Additional event-specific data
        
        Returns:
            bool: True if rule executed successfully, False otherwise
        """
        try:
            # 1. Check if this event type should trigger the rule
            event_type = event.get('event_type')
            if event_type != 'your_target_event_type':
                return False
            
            # 2. Extract required data from event
            # user_id = event.get('user_id')
            # metadata = event.get('metadata', {})
            
            # 3. Implement your business logic here
            # if some_condition:
            #     # Do something
            #     pass
            
            # 4. Trigger actions using action_mock
            # self.action_mock.send_email(to='user@example.com', subject='...', body='...')
            # self.action_mock.send_sms(to='+1234567890', message='...')
            # self.action_mock.send_push_notification(user_id='...', title='...', message='...')
            # self.action_mock.schedule_task(task_name='...', delay_seconds=3600, payload={...})
            
            # 5. Log important information
            logger.info(f"Rule executed for event: {event_type}")
            
            return True
            
        except Exception as e:
            logger.error(f"Error processing rule: {e}", exc_info=True)
            return False

