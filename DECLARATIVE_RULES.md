# Declarative Rules Guide

The system now supports declarative YAML-based rules, allowing users to configure rules without writing Python code.

## Rule Format

Rules are defined in YAML files with the following structure:

```yaml
id: rule_identifier
name: "Human Readable Rule Name"
priority: 1
enabled: true
conditions:
  - type: "simple"
    field: "event_type"
    operator: "equals"
    value: "payment_success"
  - type: "simple"
    field: "metadata.amount"
    operator: "greater_than"
    value: 500
actions:
  - type: "email"
    template: "high_value_purchase"
    recipients: ["fraud-team@company.com"]
  - type: "webhook"
    url: "https://api.company.com/fraud/analyze"
```

## Rule Fields

### Required Fields

- **id**: Unique identifier for the rule (used in registry)
- **name**: Human-readable name for the rule
- **conditions**: List of conditions that must be met
- **actions**: List of actions to execute when conditions are met

### Optional Fields

- **priority**: Integer (default: 0). Higher priority rules execute first
- **enabled**: Boolean (default: true). Set to false to disable rule

## Conditions

### Condition Types

Currently supports:
- **simple**: Basic field comparison

### Supported Operators

- `equals`: Field equals value
- `not_equals`: Field does not equal value
- `greater_than`: Field is greater than value
- `greater_than_or_equal`: Field is greater than or equal to value
- `less_than`: Field is less than value
- `less_than_or_equal`: Field is less than or equal to value
- `contains`: Field contains value (string)
- `in`: Field value is in list
- `not_in`: Field value is not in list

### Field Paths

Use dot notation to access nested fields:
- `event_type`: Top-level field
- `metadata.amount`: Nested field
- `data.user.id`: Deeply nested field

### Example Conditions

```yaml
conditions:
  # Simple equality
  - type: "simple"
    field: "event_type"
    operator: "equals"
    value: "add_to_cart"
  
  # Numeric comparison
  - type: "simple"
    field: "metadata.amount"
    operator: "greater_than"
    value: 100
  
  # String contains
  - type: "simple"
    field: "metadata.product_name"
    operator: "contains"
    value: "premium"
  
  # In list
  - type: "simple"
    field: "user_id"
    operator: "in"
    value: ["user_1", "user_2", "user_3"]
```

## Actions

### Supported Action Types

#### Email Action

```yaml
- type: "email"
  template: "template_name"  # Optional: use predefined template
  recipients: ["email1@example.com", "email2@example.com"]
  # OR
  subject: "Custom Subject"  # Optional: custom subject
  body: "Custom Body"       # Optional: custom body
```

#### SMS Action

```yaml
- type: "sms"
  recipients: ["+1234567890", "+0987654321"]
  message: "Your message here with ${field.path} template"
```

#### Webhook Action

```yaml
- type: "webhook"
  url: "https://api.example.com/webhook"
  payload:
    transaction_id: "${transaction_id}"
    amount: "${metadata.amount}"
    custom_field: "static_value"
```

#### Push Notification Action

```yaml
- type: "push_notification"
  user_id: "user_123"
  title: "Notification Title"
  message: "Notification message with ${field.path}"
```

#### Schedule Task Action

```yaml
- type: "schedule_task"
  task_name: "reminder_task"
  delay_seconds: 86400  # 24 hours
  payload:
    user_id: "${user_id}"
    product_id: "${metadata.product_id}"
```

### Template Variables

Actions support template variables using `${field.path}` syntax:

```yaml
actions:
  - type: "email"
    subject: "Order ${transaction_id} confirmed"
    body: "User ${user_id} made a purchase of ${metadata.amount}"
    recipients: ["admin@example.com"]
```

## Example Rules

### High Value Purchase Alert

```yaml
id: high_value_purchase_alert
name: "Alert on High Value Purchases"
priority: 1
enabled: true
conditions:
  - type: "simple"
    field: "event_type"
    operator: "equals"
    value: "payment_success"
  - type: "simple"
    field: "metadata.amount"
    operator: "greater_than"
    value: 500
actions:
  - type: "email"
    template: "high_value_purchase"
    recipients: ["fraud-team@company.com"]
  - type: "webhook"
    url: "https://api.company.com/fraud/analyze"
    payload:
      transaction_id: "${transaction_id}"
      amount: "${metadata.amount}"
```

### Cart Reminder

```yaml
id: cart_reminder
name: "Cart Reminder (24 hours)"
priority: 2
enabled: true
conditions:
  - type: "simple"
    field: "event_type"
    operator: "equals"
    value: "add_to_cart"
actions:
  - type: "schedule_task"
    task_name: "cart_reminder"
    delay_seconds: 86400
    payload:
      user_id: "${user_id}"
      product_id: "${metadata.product_id}"
      quantity: "${metadata.quantity}"
```

### Low Stock Alert

```yaml
id: low_stock_alert
name: "Low Stock Alert"
priority: 1
enabled: true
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
  - type: "push_notification"
    user_id: "inventory-manager"
    title: "Low Stock Alert"
    message: "Product ${product_id} is running low: ${metadata.current_stock} units"
```

## Creating Rules

### Step 1: Create YAML File

Create a file in the `rules/` directory:

```bash
vim rules/my_new_rule.yaml
```

### Step 2: Define Rule

```yaml
id: my_new_rule
name: "My New Rule"
priority: 1
enabled: true
conditions:
  - type: "simple"
    field: "event_type"
    operator: "equals"
    value: "target_event"
actions:
  - type: "email"
    recipients: ["admin@example.com"]
    subject: "Event occurred"
    body: "Event ${event_type} happened"
```

### Step 3: Register Rule

Add to `config/rule_registry.json`:

```json
{
  "user_activity": ["my_new_rule"],
  ...
}
```

### Step 4: Restart Processor

```bash
docker-compose restart processor
```

## Rule Registry

Rules are registered in `config/rule_registry.json`:

```json
{
  "topic_name": ["rule_id_1", "rule_id_2"],
  "another_topic": ["rule_id_3"]
}
```

- **Key**: Kafka topic name
- **Value**: Array of rule IDs (YAML file name without extension)

## Priority

Rules are executed in priority order (higher priority first):

- Priority 1: Executes first
- Priority 0: Default priority
- Priority -1: Executes last

## Enabling/Disabling Rules

Set `enabled: false` to disable a rule without deleting it:

```yaml
id: my_rule
enabled: false  # Rule will not execute
...
```

## Backward Compatibility

The system supports both:
- **YAML declarative rules** (new format)
- **Python rules** (legacy format)

Both can coexist. YAML rules are loaded first, then Python rules.

## Troubleshooting

### Rule Not Loading

1. Check YAML syntax: `yamllint rules/your_rule.yaml`
2. Verify rule ID matches registry entry
3. Check processor logs: `docker-compose logs processor | grep "Loaded rule"`

### Rule Not Executing

1. Verify conditions match event structure
2. Check field paths are correct (use dot notation)
3. Ensure rule is enabled: `enabled: true`
4. Check processor logs for condition evaluation

### Template Variables Not Working

1. Verify field path exists in event
2. Use `${field.path}` syntax (not `$field.path`)
3. Check event structure matches expected format

## Best Practices

1. **Use descriptive IDs**: `high_value_purchase_alert` not `rule1`
2. **Set appropriate priorities**: Critical rules should have higher priority
3. **Test conditions**: Verify field paths match actual event structure
4. **Use templates**: Define reusable email templates
5. **Document rules**: Add comments in YAML for complex conditions
6. **Version control**: Keep rule files in version control

