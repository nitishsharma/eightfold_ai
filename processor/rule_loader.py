"""
Rule Loader
Dynamically loads Python rule modules and YAML declarative rules from the rules directory.
"""

import os
import json
import importlib.util
import logging
from typing import Dict, List, Any, Optional
from pathlib import Path

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class RuleLoader:
    """Loads and manages rule modules dynamically"""
    
    def __init__(self, rules_dir: str = None, registry_path: str = None):
        self.rules_dir = Path(rules_dir or os.getenv('RULES_DIR', '/app/rules'))
        self.registry_path = registry_path or os.getenv('RULE_REGISTRY_PATH', '/app/config/rule_registry.json')
        self.registry = self._load_registry()
        self.rules = {}  # topic -> list of rule instances
        
    def _load_registry(self) -> Dict[str, List[str]]:
        """Load rule registry configuration"""
        try:
            with open(self.registry_path, 'r') as f:
                registry = json.load(f)
            logger.info(f"Loaded rule registry from {self.registry_path}")
            return registry
        except FileNotFoundError:
            logger.error(f"Registry file not found: {self.registry_path}")
            return {}
        except json.JSONDecodeError as e:
            logger.error(f"Invalid JSON in registry: {e}")
            return {}
    
    def _load_rule_module(self, rule_name: str) -> Optional[Any]:
        """Dynamically load a rule module"""
        rule_file = self.rules_dir / f"{rule_name}.py"
        
        if not rule_file.exists():
            logger.warning(f"Rule file not found: {rule_file}")
            return None
        
        try:
            spec = importlib.util.spec_from_file_location(rule_name, rule_file)
            if spec is None or spec.loader is None:
                logger.error(f"Failed to create spec for {rule_name}")
                return None
            
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            
            # Look for a Rule class in the module
            if hasattr(module, 'Rule'):
                rule_class = module.Rule
                rule_instance = rule_class()
                logger.info(f"Loaded rule: {rule_name}")
                return rule_instance
            else:
                logger.error(f"Rule class not found in {rule_name}.py")
                return None
                
        except Exception as e:
            logger.error(f"Error loading rule {rule_name}: {e}")
            return None
    
    def load_rules(self) -> Dict[str, List[Any]]:
        """Load all rules based on registry configuration (supports both Python and YAML)"""
        self.rules = {}
        
        # Try loading YAML rules first
        try:
            from processor.yaml_rule_loader import YAMLRuleLoader
            yaml_loader = YAMLRuleLoader(self.rules_dir)
            yaml_rules = yaml_loader.load_rules_from_registry(self.registry)
            
            # Merge YAML rules
            for topic, rules in yaml_rules.items():
                if topic not in self.rules:
                    self.rules[topic] = []
                self.rules[topic].extend(rules)
        except Exception as e:
            logger.debug(f"YAML rule loading failed or no YAML rules found: {e}")
        
        # Load Python rules (backward compatibility)
        for topic, rule_names in self.registry.items():
            if topic not in self.rules:
                self.rules[topic] = []
            
            for rule_name in rule_names:
                # Skip if already loaded as YAML
                if any(hasattr(r, 'id') and r.id == rule_name for r in self.rules.get(topic, [])):
                    continue
                
                rule_instance = self._load_rule_module(rule_name)
                if rule_instance:
                    self.rules[topic].append(rule_instance)
                    logger.info(f"Mapped Python rule {rule_name} to topic {topic}")
        
        logger.info(f"Loaded {sum(len(rules) for rules in self.rules.values())} rules across {len(self.rules)} topics")
        return self.rules
    
    def get_rules_for_topic(self, topic: str) -> List[Any]:
        """Get all rule instances for a given topic"""
        return self.rules.get(topic, [])
    
    def list_rules(self) -> Dict[str, List[str]]:
        """List all loaded rules by topic"""
        result = {}
        for topic, rules in self.rules.items():
            rule_names = []
            for rule in rules:
                # Handle both Python rules and YAML declarative rules
                if hasattr(rule, 'id'):
                    # YAML declarative rule
                    rule_names.append(rule.id)
                else:
                    # Python rule
                    rule_names.append(rule.__class__.__name__)
            result[topic] = rule_names
        return result
    
    def reload_registry(self):
        """Reload registry and rules (useful for hot-reloading)"""
        self.registry = self._load_registry()
        return self.load_rules()

