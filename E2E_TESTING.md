# End-to-End Testing Guide

This guide walks you through comprehensive end-to-end testing of the event processing system.

> **Note:** For testing the new scalable architecture with independent rule evaluators and action executors, see [SCALING_TESTING_PLAN.md](SCALING_TESTING_PLAN.md)

## Prerequisites

- Docker and Docker Compose installed
- All services should be stopped initially for clean testing

## Step 1: Clean Start

**Stop any running services:**
```bash
docker-compose down
```

**Start all services:**
```bash
docker-compose up -d
```

**Wait for services to be ready (30-60 seconds):**
```bash
# Check all services are running
docker-compose ps

# Wait until Kafka is healthy
docker-compose ps kafka
# Should show: STATUS: Up X seconds (healthy)
```

---

## Step 2: Verify System Initialization

**Check all services are running:**
```bash
docker-compose ps
```

**Expected output:**
```
NAME                          STATUS
eightfold_ai-kafka-1          Up (healthy)
eightfold_ai-zookeeper-1      Up
eightfold_ai-processor-1      Up
eightfold_ai-user_activity_producer-1    Up
eightfold_ai-inventory_producer-1        Up
eightfold_ai-payment_producer-1          Up
```

**Verify rules are loaded:**
```bash
docker-compose logs processor | grep "Loaded rule"
```

**Expected:**
```
INFO - Loaded rule: cart_reminder_rule
INFO - Loaded rule: low_stock_alert_rule
INFO - Loaded {X} rules across {Y} topics
```

**Verify consumers are created:**
```bash
docker-compose logs processor | grep "Created consumer"
```

**Expected:**
```
INFO - Created consumer for topic: user_activity
INFO - Created consumer for topic: inventory
```

---

## Step 3: Test Event Production

**Check producers are generating events:**
```bash
# Watch producer logs
docker-compose logs -f user_activity_producer | head -20
```

**Expected:**
```
INFO - Connected to Kafka at kafka:9092
INFO - Starting user activity producer (interval: 1.0s)
```

**Verify events are being sent:**
```bash
# Check Kafka topics
docker-compose exec kafka kafka-topics --list --bootstrap-server localhost:9092
```

**Expected topics:**
```
__consumer_offsets
inventory
payments
user_activity
```

**Check message counts in topics:**
```bash
docker-compose exec kafka kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 \
  --topic user_activity
```

---

## Step 4: Test Event Consumption

**Monitor processor consuming events:**
```bash
# Watch processor logs in real-time
docker-compose logs -f processor
```

**In another terminal, check for consumed events:**
```bash
docker-compose logs processor | grep "Received event" | tail -10
```

**Expected:**
```
DEBUG - Received event from user_activity: add_to_cart
DEBUG - Received event from inventory: low_stock
DEBUG - Received event from payments: payment_success
```

---

## Step 5: Test Rule Execution

### Test Cart Reminder Rule

**Trigger cart events and watch for rule execution:**
```bash
# Monitor for cart reminder rule
docker-compose logs -f processor | grep -E "(cart|reminder|add_to_cart)"
```

**Expected output when rule triggers:**
```
INFO - User user_XXXX added X of product prod_XX to cart. Scheduling reminder for ...
INFO - [MOCK SCHEDULE] Task: cart_reminder, Delay: 86400s
INFO - Rule Rule executed successfully for event add_to_cart
```

**Verify rule execution count:**
```bash
docker-compose logs processor | grep "cart_reminder_rule" | grep "executed successfully" | wc -l
```

### Test Low Stock Alert Rule

**Monitor for inventory alerts:**
```bash
docker-compose logs -f processor | grep -E "(low_stock|out_of_stock|Low Stock Alert)"
```

**Expected output:**
```
WARNING - Low stock alert for product prod_XX: X units remaining
INFO - [MOCK EMAIL] To: inventory-manager@example.com, Subject: Low Stock Alert
INFO - [MOCK PUSH] User: inventory-manager, Title: Low Stock Alert
INFO - Rule Rule executed successfully for event low_stock
```

**For out-of-stock:**
```
ERROR - Out of stock alert for product prod_XX
INFO - [MOCK EMAIL] To: inventory-manager@example.com, Subject: URGENT: Out of Stock
INFO - [MOCK SMS] To: +1234567890, Message: URGENT: Product prod_XX is out of stock!
```

---

## Step 6: Complete E2E Test Scenario

### Scenario: User adds item to cart → Reminder scheduled

**1. Monitor the complete flow:**
```bash
# Terminal 1: Watch all logs
docker-compose logs -f | grep -E "(add_to_cart|cart_reminder|MOCK SCHEDULE)"
```

**2. Wait for a cart event (or trigger manually):**
```bash
# Terminal 2: Send test events
docker-compose run --rm processor python -m producers.user_activity_producer --test
```

**3. Verify the complete flow:**
- ✓ Event produced: Check producer logs
- ✓ Event consumed: Check processor logs for "Received event"
- ✓ Rule executed: Check for "Rule executed successfully"
- ✓ Action triggered: Check for "[MOCK SCHEDULE]"

### Scenario: Inventory goes low → Alert sent

**1. Monitor inventory flow:**
```bash
docker-compose logs -f processor | grep -E "(low_stock|MOCK EMAIL|MOCK PUSH)"
```

**2. Wait for low stock event (or check logs for existing ones):**
```bash
docker-compose logs processor | grep "low_stock" | tail -5
```

**3. Verify:**
- ✓ Event consumed
- ✓ Rule executed
- ✓ Email/Push notification mocked

---

## Step 7: Performance Testing

### Test High Volume

**Monitor system under load:**
```bash
# Terminal 1: Watch rule execution rate
watch -n 1 'docker-compose logs processor | grep "Rule.*executed successfully" | tail -20 | wc -l'
```

**Check message throughput:**
```bash
# Count events in last minute
docker-compose logs processor | grep "Received event" | tail -60 | wc -l
```

**Monitor resource usage:**
```bash
docker stats --no-stream
```

### Test Rule Execution Rate

**Count rule executions over time:**
```bash
# Total rule executions
docker-compose logs processor | grep "Rule.*executed successfully" | wc -l

# Rule executions in last 5 minutes
docker-compose logs processor --since 5m | grep "Rule.*executed successfully" | wc -l
```

---

## Step 8: Verify Data Flow

### Check Kafka Consumer Groups

**List consumer groups:**
```bash
docker-compose exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --list
```

**Check consumer lag:**
```bash
docker-compose exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --group rule_engine_user_activity
```

**Expected:** Low or zero lag indicates healthy consumption

### Verify Event Types Being Processed

**Check what event types are being processed:**
```bash
docker-compose logs processor | grep "Received event" | \
  grep -oP "event_type': '\K[^']+" | sort | uniq -c
```

**Expected output:**
```
   5 add_to_cart
   3 low_stock
   2 out_of_stock
   4 payment_success
```

---

## Step 9: Test Rule Registry Changes

### Test Adding a New Rule

**1. Create a test rule:**
```bash
# Create a simple test rule
cat > rules/test_rule.py << 'EOF'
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
        if event.get('event_type') == 'page_view':
            logger.info(f"Test rule triggered for page_view")
            return True
        return False
EOF
```

**2. Update rule registry:**
```bash
# Edit config/rule_registry.json to add test_rule to user_activity
```

**3. Restart processor:**
```bash
docker-compose restart processor
```

**4. Verify rule loads:**
```bash
docker-compose logs processor | grep "test_rule"
```

---

## Step 10: Comprehensive E2E Test Script

**Run this complete test:**
```bash
#!/bin/bash
echo "=== E2E Test Suite ==="

echo "1. Checking services..."
docker-compose ps

echo "2. Checking Kafka topics..."
docker-compose exec kafka kafka-topics --list --bootstrap-server localhost:9092

echo "3. Checking rules loaded..."
docker-compose logs processor | grep "Loaded rule"

echo "4. Checking rule executions (last 1 minute)..."
docker-compose logs processor --since 1m | grep "Rule.*executed successfully" | wc -l

echo "5. Checking consumer groups..."
docker-compose exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --list

echo "6. Recent rule executions:"
docker-compose logs processor --since 1m | grep "Rule.*executed successfully" | tail -5

echo "=== E2E Test Complete ==="
```

Save as `test_e2e.sh` and run:
```bash
chmod +x test_e2e.sh
./test_e2e.sh
```

---

## Step 11: Validate Expected Behavior

### Expected Metrics (after 5 minutes of running)

- **Events produced:** 100+ events across all topics
- **Rules executed:** 10+ rule executions
- **Consumer lag:** 0 or very low
- **No errors:** Check `docker-compose logs | grep -i error`

### Expected Log Patterns

**Producer logs:**
```
INFO - Connected to Kafka at kafka:9092
INFO - Starting [producer_name] producer
```

**Processor logs:**
```
INFO - Loading rules...
INFO - Loaded rule: [rule_name]
INFO - Created consumer for topic: [topic_name]
INFO - Rule [rule_name] executed successfully for event [event_type]
```

**No errors:**
- No connection errors
- No rule loading errors
- No execution errors

---

## Step 12: Cleanup and Verification

**Stop all services:**
```bash
docker-compose down
```

**Verify cleanup:**
```bash
docker-compose ps
# Should show no services
```

**Optional: Clean volumes (removes all data):**
```bash
docker-compose down -v
```

---

## Quick E2E Test Commands

**One-liner to check system health:**
```bash
docker-compose ps && \
echo "--- Rules Loaded ---" && \
docker-compose logs processor | grep "Loaded rule" && \
echo "--- Recent Executions ---" && \
docker-compose logs processor --since 1m | grep "executed successfully" | tail -5
```

**Monitor everything:**
```bash
docker-compose logs -f | grep -E "(executed successfully|MOCK|ERROR)"
```

**Count total activity:**
```bash
echo "Events consumed: $(docker-compose logs processor | grep 'Received event' | wc -l)" && \
echo "Rules executed: $(docker-compose logs processor | grep 'executed successfully' | wc -l)" && \
echo "Actions triggered: $(docker-compose logs processor | grep 'MOCK' | wc -l)"
```

---

## Troubleshooting E2E Tests

**If rules aren't executing:**
1. Check events are being consumed: `docker-compose logs processor | grep "Received event"`
2. Verify rule conditions match events
3. Check rule registry mapping

**If no events:**
1. Check producers are running: `docker-compose ps`
2. Check producer logs: `docker-compose logs user_activity_producer`
3. Verify Kafka topics exist

**If consumer lag is high:**
1. Check processor is running: `docker-compose ps processor`
2. Check processor logs for errors
3. Restart processor: `docker-compose restart processor`

---

## Success Criteria

✅ **System is healthy if:**
- All 6 services are running
- Rules are loaded successfully
- Events are being produced and consumed
- Rules are executing (check logs)
- No errors in logs
- Consumer lag is low/zero
- Actions are being triggered (MOCK logs present)

Your E2E test is successful when you see:
- Continuous event production
- Event consumption by processor
- Rule executions
- Mocked actions being triggered
- No errors in any service logs

