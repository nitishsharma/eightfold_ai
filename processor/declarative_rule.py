"""
Declarative Rule
Represents a rule defined in YAML format.
"""

import logging
from typing import Dict, Any, List
from processor.condition_evaluator import ConditionEvaluator
from processor.action_executor import ActionExecutor

logger = logging.getLogger(__name__)


class DeclarativeRule:
    """Represents a declarative rule from YAML configuration"""
    
    def __init__(self, rule_config: Dict[str, Any]):
        """
        Initialize rule from configuration.
        
        Args:
            rule_config: Rule configuration dictionary from YAML
        """
        self._config = rule_config  # Store original config for reference
        self.id = rule_config.get('id')
        self.name = rule_config.get('name', self.id)
        self.priority = rule_config.get('priority', 0)
        self.enabled = rule_config.get('enabled', True)
        self.conditions = rule_config.get('conditions', [])
        self.actions = rule_config.get('actions', [])
        self.topic = rule_config.get('topic')  # Optional topic override
        
        self.condition_evaluator = ConditionEvaluator()
        self.action_executor = ActionExecutor()
        
        logger.info(f"Initialized declarative rule: {self.name} (id: {self.id}, priority: {self.priority})")
    
    def process(self, event: Dict[str, Any]) -> bool:
        """
        Process an event through this rule.
        For use in legacy processor - executes actions inline.
        For new architecture, use evaluate_conditions() instead.
        
        Args:
            event: Event data dictionary
        
        Returns:
            bool: True if rule executed, False otherwise
        """
        try:
            # Check if rule is enabled
            if not self.enabled:
                logger.debug(f"Rule {self.id} is disabled, skipping")
                return False
            
            # Evaluate conditions
            if not self.condition_evaluator.evaluate_conditions(self.conditions, event):
                logger.debug(f"Rule {self.id} conditions not met")
                return False
            
            # Conditions met, execute actions
            logger.info(f"Rule {self.id} ({self.name}) triggered for event {event.get('event_type', 'unknown')}")
            
            # Execute all actions
            success = self.action_executor.execute_actions(self.actions, event)
            
            if success:
                logger.info(f"Rule {self.id} executed successfully")
            else:
                logger.warning(f"Rule {self.id} executed with some action failures")
            
            return success
            
        except Exception as e:
            logger.error(f"Error processing rule {self.id}: {e}", exc_info=True)
            return False
    
    def evaluate_conditions_only(self, event: Dict[str, Any]) -> bool:
        """
        Evaluate only conditions without executing actions.
        Used by rule evaluator service.
        
        Args:
            event: Event data dictionary
        
        Returns:
            bool: True if conditions are met, False otherwise
        """
        if not self.enabled:
            return False
        return self.condition_evaluator.evaluate_conditions(self.conditions, event)

