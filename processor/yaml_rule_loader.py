"""
YAML Rule Loader
Loads declarative rules from YAML files.
"""

import os
import yaml
import logging
from typing import Dict, List, Any, Optional
from pathlib import Path
from processor.declarative_rule import DeclarativeRule

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class YAMLRuleLoader:
    """Loads declarative rules from YAML files"""
    
    def __init__(self, rules_dir: str = None):
        self.rules_dir = Path(rules_dir or os.getenv('RULES_DIR', '/app/rules'))
        self.rules = {}  # topic -> list of rule instances
    
    def _load_yaml_rule(self, rule_file: Path) -> Optional[DeclarativeRule]:
        """
        Load a single rule from YAML file.
        
        Args:
            rule_file: Path to YAML rule file
        
        Returns:
            DeclarativeRule instance or None if error
        """
        try:
            with open(rule_file, 'r') as f:
                rule_config = yaml.safe_load(f)
            
            if not rule_config:
                logger.warning(f"Empty rule file: {rule_file}")
                return None
            
            # Support both single rule and list of rules
            if isinstance(rule_config, list):
                # Multiple rules in one file
                rules = []
                for config in rule_config:
                    rule = DeclarativeRule(config)
                    rules.append(rule)
                return rules
            else:
                # Single rule
                rule = DeclarativeRule(rule_config)
                return rule
                
        except yaml.YAMLError as e:
            logger.error(f"Error parsing YAML file {rule_file}: {e}")
            return None
        except Exception as e:
            logger.error(f"Error loading rule from {rule_file}: {e}", exc_info=True)
            return None
    
    def load_rules_from_directory(self) -> Dict[str, List[DeclarativeRule]]:
        """
        Load all YAML rules from the rules directory.
        Rules are organized by topic based on filename or directory structure.
        
        Returns:
            Dictionary mapping topic names to lists of rules
        """
        self.rules = {}
        
        # Look for .yaml and .yml files
        yaml_files = list(self.rules_dir.glob('*.yaml')) + list(self.rules_dir.glob('*.yml'))
        
        for yaml_file in yaml_files:
            logger.info(f"Loading rule from {yaml_file.name}")
            rule_or_rules = self._load_yaml_rule(yaml_file)
            
            if rule_or_rules is None:
                continue
            
            # Handle both single rule and list of rules
            rules_list = rule_or_rules if isinstance(rule_or_rules, list) else [rule_or_rules]
            
            for rule in rules_list:
                # Determine topic from rule config or filename
                # Check if rule config has topic field
                rule_config = getattr(rule, '_config', {}) if hasattr(rule, '_config') else {}
                topic = rule_config.get('topic')
                
                if not topic:
                    # Try to infer from filename (e.g., user_activity_rule.yaml -> user_activity)
                    topic = yaml_file.stem.replace('_rule', '').replace('rule_', '').replace('_declarative', '')
                    # Common topic names
                    if 'user' in topic.lower() or 'activity' in topic.lower() or 'cart' in topic.lower():
                        topic = 'user_activity'
                    elif 'inventory' in topic.lower() or 'stock' in topic.lower():
                        topic = 'inventory'
                    elif 'payment' in topic.lower() or 'purchase' in topic.lower():
                        topic = 'payments'
                
                if topic not in self.rules:
                    self.rules[topic] = []
                
                self.rules[topic].append(rule)
                logger.info(f"Loaded rule {rule.id} ({rule.name}) for topic {topic}")
        
        # Sort rules by priority (higher priority first)
        for topic in self.rules:
            self.rules[topic].sort(key=lambda r: r.priority, reverse=True)
        
        total_rules = sum(len(rules) for rules in self.rules.values())
        logger.info(f"Loaded {total_rules} declarative rules across {len(self.rules)} topics")
        
        return self.rules
    
    def load_rules_from_registry(self, registry: Dict[str, List[str]]) -> Dict[str, List[DeclarativeRule]]:
        """
        Load rules based on registry configuration.
        Registry maps topics to rule file names (without extension).
        
        Args:
            registry: Dictionary mapping topics to rule file names
        
        Returns:
            Dictionary mapping topics to rule instances
        """
        self.rules = {}
        
        for topic, rule_files in registry.items():
            self.rules[topic] = []
            
            for rule_file_name in rule_files:
                # Try .yaml and .yml extensions
                rule_file = self.rules_dir / f"{rule_file_name}.yaml"
                if not rule_file.exists():
                    rule_file = self.rules_dir / f"{rule_file_name}.yml"
                
                if not rule_file.exists():
                    logger.warning(f"Rule file not found: {rule_file}")
                    continue
                
                rule_or_rules = self._load_yaml_rule(rule_file)
                
                if rule_or_rules is None:
                    continue
                
                # Handle both single rule and list of rules
                rules_list = rule_or_rules if isinstance(rule_or_rules, list) else [rule_or_rules]
                
                for rule in rules_list:
                    self.rules[topic].append(rule)
                    logger.info(f"Mapped rule {rule.id} to topic {topic}")
        
        # Sort rules by priority
        for topic in self.rules:
            self.rules[topic].sort(key=lambda r: r.priority, reverse=True)
        
        total_rules = sum(len(rules) for rules in self.rules.values())
        logger.info(f"Loaded {total_rules} declarative rules from registry")
        
        return self.rules
    
    def get_rules_for_topic(self, topic: str) -> List[DeclarativeRule]:
        """Get all rule instances for a given topic"""
        return self.rules.get(topic, [])
    
    def list_rules(self) -> Dict[str, List[str]]:
        """List all loaded rules by topic"""
        return {
            topic: [rule.id for rule in rules]
            for topic, rules in self.rules.items()
        }

