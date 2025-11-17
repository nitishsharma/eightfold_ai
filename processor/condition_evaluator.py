"""
Condition Evaluator
Evaluates conditions against event data based on operators.
"""

import logging
from typing import Dict, Any, List
from operator import eq, ne, gt, ge, lt, le, contains

logger = logging.getLogger(__name__)


class ConditionEvaluator:
    """Evaluates conditions against event data"""
    
    # Operator mapping
    OPERATORS = {
        'equals': eq,
        'not_equals': ne,
        'greater_than': gt,
        'greater_than_or_equal': ge,
        'less_than': lt,
        'less_than_or_equal': le,
        'contains': lambda a, b: contains(str(a), str(b)) if a is not None else False,
        'in': lambda a, b: a in b if isinstance(b, (list, tuple)) else False,
        'not_in': lambda a, b: a not in b if isinstance(b, (list, tuple)) else True,
    }
    
    @staticmethod
    def get_nested_value(data: Dict[str, Any], field_path: str) -> Any:
        """
        Get nested value from dictionary using dot notation.
        Example: 'data.amount' -> data['data']['amount']
        """
        keys = field_path.split('.')
        value = data
        
        for key in keys:
            if isinstance(value, dict):
                value = value.get(key)
            elif isinstance(value, list) and key.isdigit():
                try:
                    value = value[int(key)]
                except (IndexError, ValueError):
                    return None
            else:
                return None
            
            if value is None:
                return None
        
        return value
    
    @classmethod
    def evaluate_condition(cls, condition: Dict[str, Any], event: Dict[str, Any]) -> bool:
        """
        Evaluate a single condition against an event.
        
        Args:
            condition: Condition dict with type, field, operator, value
            event: Event data dictionary
        
        Returns:
            bool: True if condition matches, False otherwise
        """
        try:
            condition_type = condition.get('type', 'simple')
            
            if condition_type != 'simple':
                logger.warning(f"Unsupported condition type: {condition_type}")
                return False
            
            field = condition.get('field')
            operator_name = condition.get('operator')
            expected_value = condition.get('value')
            
            if not field or not operator_name:
                logger.warning(f"Invalid condition: missing field or operator")
                return False
            
            # Get actual value from event
            actual_value = cls.get_nested_value(event, field)
            
            # Get operator function
            operator_func = cls.OPERATORS.get(operator_name)
            if not operator_func:
                logger.warning(f"Unsupported operator: {operator_name}")
                return False
            
            # Evaluate condition
            result = operator_func(actual_value, expected_value)
            
            logger.debug(f"Condition: {field} {operator_name} {expected_value} -> {actual_value} = {result}")
            return result
            
        except Exception as e:
            logger.error(f"Error evaluating condition: {e}", exc_info=True)
            return False
    
    @classmethod
    def evaluate_conditions(cls, conditions: List[Dict[str, Any]], event: Dict[str, Any]) -> bool:
        """
        Evaluate multiple conditions (AND logic - all must be true).
        
        Args:
            conditions: List of condition dictionaries
            event: Event data dictionary
        
        Returns:
            bool: True if all conditions match, False otherwise
        """
        if not conditions:
            return True
        
        for condition in conditions:
            if not cls.evaluate_condition(condition, event):
                return False
        
        return True

