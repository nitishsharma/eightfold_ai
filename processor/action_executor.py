"""
Action Executor
Executes actions based on action type and configuration.
"""

import logging
from typing import Dict, Any, List
import sys
import os

# Add parent directory to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
from utils.action_mock import ActionMock

logger = logging.getLogger(__name__)


class ActionExecutor:
    """Executes actions based on configuration"""
    
    def __init__(self):
        self.action_mock = ActionMock()
        # Template storage (in production, load from files/database)
        self.templates = {
            'high_value_purchase': {
                'subject': 'High Value Purchase Alert',
                'body': 'A purchase of ${data.amount} was made. Please review for fraud.'
            },
            'low_stock': {
                'subject': 'Low Stock Alert',
                'body': 'Product ${product_id} has only ${metadata.current_stock} units remaining.'
            },
            'cart_reminder': {
                'subject': "Don't forget your cart items!",
                'body': 'You added items to your cart. Complete your purchase now!'
            }
        }
    
    def _render_template(self, template: str, event: Dict[str, Any]) -> str:
        """
        Simple template rendering using string substitution.
        Supports ${field.path} syntax.
        """
        try:
            result = template
            # Find all ${...} patterns
            import re
            pattern = r'\$\{([^}]+)\}'
            
            def replace(match):
                field_path = match.group(1)
                from processor.condition_evaluator import ConditionEvaluator
                value = ConditionEvaluator.get_nested_value(event, field_path)
                return str(value) if value is not None else ''
            
            result = re.sub(pattern, replace, result)
            return result
        except Exception as e:
            logger.error(f"Error rendering template: {e}")
            return template
    
    def execute_action(self, action: Dict[str, Any], event: Dict[str, Any]) -> bool:
        """
        Execute a single action.
        
        Args:
            action: Action dictionary with type and configuration
            event: Event data dictionary
        
        Returns:
            bool: True if action executed successfully
        """
        try:
            action_type = action.get('type')
            
            if action_type == 'email':
                return self._execute_email(action, event)
            elif action_type == 'sms':
                return self._execute_sms(action, event)
            elif action_type == 'webhook':
                return self._execute_webhook(action, event)
            elif action_type == 'push_notification':
                return self._execute_push(action, event)
            elif action_type == 'schedule_task':
                return self._execute_schedule(action, event)
            elif action_type == 'log':
                # Log action (for Python rules that don't have explicit actions)
                message = action.get('message', 'Rule matched')
                logger.info(f"[LOG ACTION] {message}")
                return True
            else:
                logger.warning(f"Unsupported action type: {action_type}")
                return False
                
        except Exception as e:
            logger.error(f"Error executing action: {e}", exc_info=True)
            return False
    
    def _execute_email(self, action: Dict[str, Any], event: Dict[str, Any]) -> bool:
        """Execute email action"""
        template_name = action.get('template')
        recipients = action.get('recipients', [])
        
        if not recipients:
            logger.warning("Email action has no recipients")
            return False
        
        # Get template or use defaults
        if template_name and template_name in self.templates:
            template = self.templates[template_name]
            subject = self._render_template(template['subject'], event)
            body = self._render_template(template['body'], event)
        else:
            subject = action.get('subject', 'Notification')
            body = action.get('body', 'You have a new notification.')
            subject = self._render_template(subject, event)
            body = self._render_template(body, event)
        
        # Send to all recipients
        for recipient in recipients:
            self.action_mock.send_email(
                to=recipient,
                subject=subject,
                body=body
            )
        
        return True
    
    def _execute_sms(self, action: Dict[str, Any], event: Dict[str, Any]) -> bool:
        """Execute SMS action"""
        recipients = action.get('recipients', [])
        message = action.get('message', '')
        
        if not recipients:
            logger.warning("SMS action has no recipients")
            return False
        
        message = self._render_template(message, event)
        
        for recipient in recipients:
            self.action_mock.send_sms(
                to=recipient,
                message=message
            )
        
        return True
    
    def _execute_webhook(self, action: Dict[str, Any], event: Dict[str, Any]) -> bool:
        """Execute webhook action"""
        url = action.get('url')
        
        if not url:
            logger.warning("Webhook action has no URL")
            return False
        
        # Build payload
        payload = action.get('payload', {})
        if not payload:
            # Default: send entire event
            payload = event
        else:
            # Render template values in payload
            rendered_payload = {}
            for key, value in payload.items():
                if isinstance(value, str):
                    rendered_payload[key] = self._render_template(value, event)
                else:
                    rendered_payload[key] = value
        
        self.action_mock.trigger_webhook(url, rendered_payload)
        return True
    
    def _execute_push(self, action: Dict[str, Any], event: Dict[str, Any]) -> bool:
        """Execute push notification action"""
        user_id = action.get('user_id')
        title = action.get('title', 'Notification')
        message = action.get('message', 'You have a new notification.')
        
        if not user_id:
            logger.warning("Push notification action has no user_id")
            return False
        
        title = self._render_template(title, event)
        message = self._render_template(message, event)
        
        self.action_mock.send_push_notification(
            user_id=user_id,
            title=title,
            message=message
        )
        
        return True
    
    def _execute_schedule(self, action: Dict[str, Any], event: Dict[str, Any]) -> bool:
        """Execute schedule task action"""
        task_name = action.get('task_name', 'scheduled_task')
        delay_seconds = action.get('delay_seconds', 0)
        payload = action.get('payload', event)
        
        self.action_mock.schedule_task(
            task_name=task_name,
            delay_seconds=delay_seconds,
            payload=payload
        )
        
        return True
    
    def execute_actions(self, actions: List[Dict[str, Any]], event: Dict[str, Any]) -> bool:
        """
        Execute multiple actions.
        
        Args:
            actions: List of action dictionaries
            event: Event data dictionary
        
        Returns:
            bool: True if all actions executed successfully
        """
        if not actions:
            return True
        
        results = []
        for action in actions:
            result = self.execute_action(action, event)
            results.append(result)
        
        return all(results)

