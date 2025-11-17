# Implementation Plan: Real-Time Event Processing System

## Overview
This document outlines the step-by-step implementation plan for the event processing system.

## Architecture Components

### 1. Event Sources (Producers)
- **User Activity Producer**: Simulates user interactions (page views, cart additions, searches)
- **Inventory Producer**: Simulates inventory changes (stock updates, low stock, restocks)
- **Payment Producer**: Simulates payment transactions (success, failure, refunds)

### 2. Message Broker
- **Apache Kafka**: Handles high-throughput event streaming
- Topics: `user_activity`, `inventory`, `payments`

### 3. Rule Engine
- **Rule Loader**: Dynamically loads Python rule modules
- **Rule Processor**: Consumes events and executes applicable rules
- **Rule Registry**: Maps rules to Kafka topics via JSON configuration

### 4. Rules
- User-defined Python classes that process events
- Each rule implements a `process(event)` method
- Rules can trigger mocked external actions (email, SMS, webhooks, etc.)

## Implementation Steps

### Step 1: Infrastructure Setup ✅
- [x] Create Docker Compose configuration
- [x] Set up Kafka and Zookeeper services
- [x] Configure Python environment with dependencies

**Testing:**
```bash
docker-compose up -d zookeeper kafka
# Wait 10-15 seconds
docker-compose exec kafka kafka-topics --list --bootstrap-server localhost:9092
```

### Step 2: Event Producers ✅
- [x] Implement user activity producer
- [x] Implement inventory producer
- [x] Implement payment producer
- [x] Add test mode for each producer

**Testing:**
```bash
# Test each producer individually
docker-compose run --rm processor python -m producers.user_activity_producer --test
docker-compose run --rm processor python -m producers.inventory_producer --test
docker-compose run --rm processor python -m producers.payment_producer --test
```

### Step 3: Rule Infrastructure ✅
- [x] Create rule loader for dynamic module loading
- [x] Implement rule registry system
- [x] Create action mocking utilities

**Testing:**
```bash
docker-compose exec processor python -c "
from processor.rule_loader import RuleLoader
loader = RuleLoader()
loader.load_rules()
print(loader.list_rules())
"
```

### Step 4: Rule Engine ✅
- [x] Implement Kafka consumer for event processing
- [x] Create rule execution framework
- [x] Add error handling and logging

**Testing:**
```bash
# Start processor and monitor logs
docker-compose up processor
docker-compose logs -f processor
```

### Step 5: Sample Rules ✅
- [x] Create cart reminder rule (24-hour reminder)
- [x] Create low stock alert rule
- [x] Configure rules in registry

**Testing:**
```bash
# Trigger events and watch rules execute
docker-compose run --rm processor python -m producers.user_activity_producer --test
# Check logs for rule execution
docker-compose logs processor | grep "Rule executed"
```

### Step 6: Integration Testing ✅
- [x] End-to-end event flow testing
- [x] Rule execution verification
- [x] Performance monitoring setup

**Testing:**
```bash
# Start all services
docker-compose up -d

# Monitor all logs
docker-compose logs -f

# Verify rule executions
docker-compose logs processor | grep "executed successfully"
```

## How to Add New Rules

### Example: Payment Failure Alert Rule

1. **Create rule file** (`rules/payment_failure_alert_rule.py`):
```python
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
    
    def process(self, event: Dict[str, Any]) -> bool:
        if event.get('event_type') != 'payment_failed':
            return False
        
        user_id = event.get('user_id')
        metadata = event.get('metadata', {})
        reason = metadata.get('failure_reason')
        
        logger.warning(f"Payment failed for user {user_id}: {reason}")
        
        # Send alert
        self.action_mock.send_email(
            to=f"{user_id}@example.com",
            subject="Payment Failed",
            body=f"Your payment failed due to: {reason}"
        )
        
        return True
```

2. **Update rule registry** (`config/rule_registry.json`):
```json
{
  "user_activity": ["cart_reminder_rule"],
  "inventory": ["low_stock_alert_rule"],
  "payments": ["payment_failure_alert_rule"]
}
```

3. **Restart processor**:
```bash
docker-compose restart processor
```

## Performance Considerations

### Scalability
- Kafka supports horizontal scaling with multiple partitions
- Multiple processor instances can run in parallel (different consumer groups)
- Rules are stateless and can be scaled independently

### High Throughput
- Kafka handles millions of events per hour
- Rule execution is asynchronous and non-blocking
- Consider batching for very high volumes

### Monitoring
- Log all rule executions
- Track event processing latency
- Monitor Kafka consumer lag
- Alert on rule execution failures

## Future Enhancements

1. **Rule Hot-Reloading**: Automatically reload rules when files change
2. **Rule Versioning**: Support multiple versions of rules
3. **Rule Metrics**: Track rule execution statistics
4. **Rule Testing Framework**: Unit test framework for rules
5. **Real Action Handlers**: Replace mocks with actual service integrations
6. **Rule UI**: Web interface for rule management
7. **Event Schema Validation**: Validate events against schemas
8. **Dead Letter Queue**: Handle failed rule executions

