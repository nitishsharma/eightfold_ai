# Rules Guide: Where Rules Are Defined and How to Edit Them

## Rule Locations

### 1. Rule Files Location
**Directory:** `rules/`

All rule Python files are stored in the `rules/` directory:
```
rules/
├── cart_reminder_rule.py      # Cart reminder rule
├── low_stock_alert_rule.py    # Inventory alert rule
└── rule_template.py           # Template for new rules
```

### 2. Rule Registry Location
**File:** `config/rule_registry.json`

This file maps rules to Kafka topics:
```json
{
  "user_activity": ["cart_reminder_rule"],
  "inventory": ["low_stock_alert_rule"],
  "payments": []
}
```

---

## How to Access Rules

### View Rules Locally

**List all rules:**
```bash
ls -la rules/
```

**View a specific rule:**
```bash
cat rules/cart_reminder_rule.py
# or
cat rules/low_stock_alert_rule.py
```

**View rule registry:**
```bash
cat config/rule_registry.json
```

### View Rules in Docker Container

**List rules in container:**
```bash
docker-compose exec processor ls -la /app/rules/
```

**View a rule in container:**
```bash
docker-compose exec processor cat /app/rules/cart_reminder_rule.py
```

**View rule registry in container:**
```bash
docker-compose exec processor cat /app/config/rule_registry.json
```

---

## How to Edit Existing Rules

### Method 1: Edit Locally (Recommended)

**1. Edit the rule file directly:**
```bash
# Edit with your preferred editor
vim rules/cart_reminder_rule.py
# or
code rules/cart_reminder_rule.py  # VS Code
# or
nano rules/cart_reminder_rule.py
```

**2. Changes are automatically reflected** (because of volume mounts in docker-compose.yml)

**3. Restart processor to reload:**
```bash
docker-compose restart processor
```

**4. Verify rule reloaded:**
```bash
docker-compose logs processor | grep "Loaded rule"
```

### Method 2: Edit via Docker Exec

**Edit directly in container:**
```bash
docker-compose exec processor vi /app/rules/cart_reminder_rule.py
```

**Note:** Changes made this way will be lost when container restarts (unless volumes are used).

---

## Example: Editing Cart Reminder Rule

**Current behavior:** Sends reminder after 24 hours

**To change reminder time to 12 hours:**

1. **Edit the rule:**
```bash
vim rules/cart_reminder_rule.py
```

2. **Change line 49:**
```python
# Change from:
reminder_time = datetime.utcnow() + timedelta(hours=24)

# To:
reminder_time = datetime.utcnow() + timedelta(hours=12)
```

3. **Change line 56:**
```python
# Change from:
delay_seconds=86400,  # 24 hours

# To:
delay_seconds=43200,  # 12 hours
```

4. **Restart processor:**
```bash
docker-compose restart processor
```

5. **Verify:**
```bash
docker-compose logs processor | grep "Cart Reminder Rule initialized"
```

---

## Example: Editing Low Stock Alert Rule

**Current behavior:** Alerts when stock <= 10

**To change threshold to 20:**

1. **Edit the rule:**
```bash
vim rules/low_stock_alert_rule.py
```

2. **Change line 22:**
```python
# Change from:
def __init__(self, threshold: int = 10):

# To:
def __init__(self, threshold: int = 20):
```

3. **Restart processor:**
```bash
docker-compose restart processor
```

---

## How to Add a New Rule

### Step 1: Create Rule File

**Use the template:**
```bash
cp rules/rule_template.py rules/my_new_rule.py
```

**Or create from scratch:**
```bash
cat > rules/my_new_rule.py << 'EOF'
"""
My New Rule
Description of what this rule does.
"""

import logging
from typing import Dict, Any
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
from utils.action_mock import ActionMock

logger = logging.getLogger(__name__)

class Rule:
    def __init__(self):
        self.action_mock = ActionMock()
        logger.info("My New Rule initialized")
    
    def process(self, event: Dict[str, Any]) -> bool:
        try:
            # Your rule logic here
            event_type = event.get('event_type')
            
            if event_type == 'your_target_event':
                # Do something
                logger.info("Rule triggered!")
                return True
            
            return False
        except Exception as e:
            logger.error(f"Error processing rule: {e}", exc_info=True)
            return False
EOF
```

### Step 2: Register Rule in Registry

**Edit `config/rule_registry.json`:**
```bash
vim config/rule_registry.json
```

**Add your rule to the appropriate topic:**
```json
{
  "user_activity": ["cart_reminder_rule", "my_new_rule"],
  "inventory": ["low_stock_alert_rule"],
  "payments": ["my_new_rule"]
}
```

### Step 3: Restart Processor

```bash
docker-compose restart processor
```

### Step 4: Verify Rule Loaded

```bash
docker-compose logs processor | grep "my_new_rule"
```

**Expected output:**
```
INFO - Loaded rule: my_new_rule
INFO - Mapped rule my_new_rule to topic user_activity
```

---

## Rule Structure

Every rule must follow this structure:

```python
class Rule:
    def __init__(self):
        # Initialize rule
        pass
    
    def process(self, event: Dict[str, Any]) -> bool:
        """
        Process an event.
        
        Args:
            event: Dictionary with event data
        
        Returns:
            bool: True if rule executed, False otherwise
        """
        # Your logic here
        return True
```

**Required:**
- Class must be named `Rule` (capital R)
- Must have `process(event)` method
- Must return `bool`

---

## Rule Registry Format

**File:** `config/rule_registry.json`

**Format:**
```json
{
  "topic_name": ["rule_file_name_without_py"],
  "another_topic": ["rule1", "rule2"]
}
```

**Example:**
```json
{
  "user_activity": ["cart_reminder_rule"],
  "inventory": ["low_stock_alert_rule"],
  "payments": ["payment_failure_rule", "refund_rule"]
}
```

**Rules are mapped by:**
- **Key:** Kafka topic name
- **Value:** Array of rule file names (without `.py` extension)

---

## Making Changes Take Effect

### Hot Reload (Automatic)

**Rules are mounted as volumes**, so file changes are visible immediately. However, you need to restart the processor to reload:

```bash
docker-compose restart processor
```

### Verify Changes

**Check rule loaded:**
```bash
docker-compose logs processor | grep "Loaded rule"
```

**Test rule execution:**
```bash
# Watch logs
docker-compose logs -f processor | grep "your_rule_name"
```

**Trigger test event:**
```bash
docker-compose run --rm processor python -m producers.user_activity_producer --test
```

---

## Available Actions in Rules

Rules can use these mocked actions (from `utils/action_mock.py`):

```python
from utils.action_mock import ActionMock

action = ActionMock()

# Send email
action.send_email(to='user@example.com', subject='...', body='...')

# Send SMS
action.send_sms(to='+1234567890', message='...')

# Send push notification
action.send_push_notification(user_id='...', title='...', message='...')

# Schedule task
action.schedule_task(task_name='...', delay_seconds=3600, payload={...})

# Update inventory
action.update_inventory(product_id='...', quantity=10)

# Trigger webhook
action.trigger_webhook(url='...', payload={...})
```

---

## Best Practices

1. **Test rules locally first** before deploying
2. **Use descriptive rule names** that indicate what they do
3. **Add logging** to track rule execution
4. **Handle errors gracefully** with try/except
5. **Return False** if rule shouldn't trigger (don't raise exceptions)
6. **Document your rules** with docstrings

---

## Troubleshooting

### Rule Not Loading

**Check:**
1. Rule file exists: `ls rules/your_rule.py`
2. Class is named `Rule`: `grep "class Rule" rules/your_rule.py`
3. Rule is in registry: `cat config/rule_registry.json | grep your_rule`
4. No syntax errors: `docker-compose exec processor python -c "import sys; sys.path.insert(0, '/app'); from rules.your_rule import Rule"`

### Rule Not Executing

**Check:**
1. Events are being consumed: `docker-compose logs processor | grep "Received event"`
2. Event type matches rule condition
3. Rule returns `True` when it should trigger
4. Check rule logs: `docker-compose logs processor | grep "your_rule"`

### Changes Not Taking Effect

**Solution:**
```bash
# Restart processor
docker-compose restart processor

# Verify
docker-compose logs processor | grep "Loaded rule"
```

---

## Quick Reference

**View all rules:**
```bash
ls rules/*.py
```

**Edit a rule:**
```bash
vim rules/cart_reminder_rule.py
docker-compose restart processor
```

**Add new rule:**
```bash
# 1. Create rule file
cp rules/rule_template.py rules/new_rule.py

# 2. Edit rule file
vim rules/new_rule.py

# 3. Add to registry
vim config/rule_registry.json

# 4. Restart
docker-compose restart processor
```

**Check rule status:**
```bash
docker-compose logs processor | grep "Loaded rule"
```

