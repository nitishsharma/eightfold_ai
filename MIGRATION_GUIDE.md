# Migration Guide: Python Rules to Declarative YAML Rules

This guide helps you migrate from Python-based rules to declarative YAML rules.

## Overview

The system now supports both:
- **Python rules** (legacy): `rules/*.py` files
- **YAML declarative rules** (new): `rules/*.yaml` files

Both formats can coexist. YAML rules are recommended for easier configuration.

## Quick Comparison

### Python Rule (Old)

```python
class Rule:
    def process(self, event):
        if event.get('event_type') != 'add_to_cart':
            return False
        
        user_id = event.get('user_id')
        # ... logic ...
        return True
```

### YAML Rule (New)

```yaml
id: cart_reminder
conditions:
  - type: "simple"
    field: "event_type"
    operator: "equals"
    value: "add_to_cart"
actions:
  - type: "schedule_task"
    task_name: "cart_reminder"
    delay_seconds: 86400
```

## Migration Steps

### Step 1: Identify Rule Logic

Extract from your Python rule:
- **Conditions**: What events trigger the rule?
- **Actions**: What happens when triggered?

### Step 2: Create YAML Rule

Convert conditions to YAML format:

**Python:**
```python
if event.get('event_type') == 'payment_success' and event.get('metadata', {}).get('amount', 0) > 500:
```

**YAML:**
```yaml
conditions:
  - type: "simple"
    field: "event_type"
    operator: "equals"
    value: "payment_success"
  - type: "simple"
    field: "metadata.amount"
    operator: "greater_than"
    value: 500
```

### Step 3: Convert Actions

**Python:**
```python
self.action_mock.send_email(
    to='admin@example.com',
    subject='Alert',
    body=f'Amount: {amount}'
)
```

**YAML:**
```yaml
actions:
  - type: "email"
    recipients: ["admin@example.com"]
    subject: "Alert"
    body: "Amount: ${metadata.amount}"
```

### Step 4: Update Registry

Change from Python file name to YAML file name:

**Before:**
```json
{
  "payments": ["payment_rule"]
}
```

**After:**
```json
{
  "payments": ["payment_rule"]  # Now points to payment_rule.yaml
}
```

### Step 5: Test

1. Restart processor: `docker-compose restart processor`
2. Verify rule loads: `docker-compose logs processor | grep "Loaded rule"`
3. Test execution: Trigger events and check logs

## Example Migrations

### Example 1: Cart Reminder

**Python (cart_reminder_rule.py):**
```python
class Rule:
    def process(self, event):
        if event.get('event_type') != 'add_to_cart':
            return False
        # Schedule reminder...
        return True
```

**YAML (cart_reminder_declarative.yaml):**
```yaml
id: cart_reminder_declarative
name: "Cart Reminder (24 hours)"
conditions:
  - type: "simple"
    field: "event_type"
    operator: "equals"
    value: "add_to_cart"
actions:
  - type: "schedule_task"
    task_name: "cart_reminder"
    delay_seconds: 86400
```

### Example 2: Low Stock Alert

**Python (low_stock_alert_rule.py):**
```python
class Rule:
    def process(self, event):
        if event.get('event_type') == 'low_stock':
            stock = event.get('metadata', {}).get('current_stock', 0)
            if stock <= 10:
                # Send alert...
                return True
        return False
```

**YAML (low_stock_declarative.yaml):**
```yaml
id: low_stock_declarative
name: "Low Stock Alert"
conditions:
  - type: "simple"
    field: "event_type"
    operator: "equals"
    value: "low_stock"
  - type: "simple"
    field: "metadata.current_stock"
    operator: "less_than_or_equal"
    value: 10
actions:
  - type: "email"
    template: "low_stock"
    recipients: ["inventory-manager@example.com"]
```

## When to Keep Python Rules

Keep Python rules for:
- Complex business logic that's hard to express declaratively
- Custom data transformations
- Integration with external libraries
- Complex conditional logic beyond simple operators

## Benefits of YAML Rules

1. **No code required**: Non-developers can create rules
2. **Version control friendly**: Easy to review and diff
3. **Faster iteration**: No need to restart for syntax errors
4. **Self-documenting**: Structure makes intent clear
5. **Easier testing**: Can validate YAML structure

## Rollback

To rollback to Python rules:
1. Update `config/rule_registry.json` to point to `.py` files
2. Remove or disable YAML rules
3. Restart processor

Both formats can coexist, so you can migrate gradually.

