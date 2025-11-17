"""
Mocked external action handlers for rules.
In production, these would interact with real services (email, SMS, APIs, etc.)
"""

import logging
from datetime import datetime
from typing import Dict, Any

logger = logging.getLogger(__name__)


class ActionMock:
    """Mocked action handler for external services"""
    
    @staticmethod
    def send_email(to: str, subject: str, body: str) -> bool:
        """Mock email sending"""
        logger.info(f"[MOCK EMAIL] To: {to}, Subject: {subject}, Body: {body[:50]}...")
        return True
    
    @staticmethod
    def send_sms(to: str, message: str) -> bool:
        """Mock SMS sending"""
        logger.info(f"[MOCK SMS] To: {to}, Message: {message[:50]}...")
        return True
    
    @staticmethod
    def send_push_notification(user_id: str, title: str, message: str) -> bool:
        """Mock push notification"""
        logger.info(f"[MOCK PUSH] User: {user_id}, Title: {title}, Message: {message[:50]}...")
        return True
    
    @staticmethod
    def update_inventory(product_id: str, quantity: int) -> bool:
        """Mock inventory update"""
        logger.info(f"[MOCK INVENTORY] Product: {product_id}, Quantity: {quantity}")
        return True
    
    @staticmethod
    def trigger_webhook(url: str, payload: Dict[str, Any]) -> bool:
        """Mock webhook trigger"""
        logger.info(f"[MOCK WEBHOOK] URL: {url}, Payload: {payload}")
        return True
    
    @staticmethod
    def schedule_task(task_name: str, delay_seconds: int, payload: Dict[str, Any]) -> bool:
        """Mock task scheduling (e.g., for delayed reminders)"""
        logger.info(f"[MOCK SCHEDULE] Task: {task_name}, Delay: {delay_seconds}s, Payload: {payload}")
        return True

