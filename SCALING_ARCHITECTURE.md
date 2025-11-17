# Scalable Architecture: Independent Rule and Action Services

## Architecture Overview

The system has been redesigned to support independent scaling of rule evaluation and action execution:

```
Event Producers → Kafka Topics → Rule Evaluators → Action Queue → Action Executors
```

### Components

1. **Rule Evaluator Service** (`services/rule_evaluator.py`)
   - Consumes events from Kafka topics
   - Evaluates rules against events
   - Publishes rule matches to action queue
   - **Independently scalable** - can run multiple instances

2. **Action Executor Service** (`services/action_executor.py`)
   - Consumes from action queue
   - Executes actions (email, SMS, webhook, etc.)
   - **Independently scalable** - can run multiple instances

3. **Action Queue** (Kafka topic: `action_queue`)
   - Decouples rule evaluation from action execution
   - Allows independent scaling

## Message Flow

1. **Event Production**: Producers send events to topics (`user_activity`, `inventory`, `payments`)
2. **Rule Evaluation**: Rule evaluators consume events and evaluate rules
3. **Action Queue**: When rules match, evaluators publish to `action_queue`
4. **Action Execution**: Action executors consume from `action_queue` and execute actions

## Scaling

### Scale Rule Evaluators

```bash
# Scale to 3 rule evaluator instances
docker-compose up -d --scale rule_evaluator=3
```

Each instance:
- Consumes from the same topics
- Uses different consumer group (per instance)
- Evaluates all rules independently
- Publishes matches to action queue

### Scale Action Executors

```bash
# Scale to 5 action executor instances
docker-compose up -d --scale action_executor=5
```

Each instance:
- Consumes from `action_queue` topic
- Uses same consumer group (load balancing)
- Executes actions in parallel

## Configuration

### Environment Variables

**Rule Evaluator:**
- `KAFKA_BOOTSTRAP_SERVERS`: Kafka connection
- `RULE_REGISTRY_PATH`: Path to rule registry
- `RULES_DIR`: Directory containing rules
- `ACTION_QUEUE_TOPIC`: Topic for action queue (default: `action_queue`)
- `INSTANCE_ID`: Unique identifier for this instance

**Action Executor:**
- `KAFKA_BOOTSTRAP_SERVERS`: Kafka connection
- `ACTION_QUEUE_TOPIC`: Topic for action queue (default: `action_queue`)
- `INSTANCE_ID`: Unique identifier for this instance

## Action Queue Message Format

```json
{
  "rule_id": "high_value_purchase_alert",
  "rule_name": "Alert on High Value Purchases",
  "priority": 1,
  "source_topic": "payments",
  "event": {
    "event_type": "payment_success",
    "transaction_id": "txn_123",
    "metadata": {
      "amount": 600
    }
  },
  "actions": [
    {
      "type": "email",
      "template": "high_value_purchase",
      "recipients": ["fraud-team@company.com"]
    }
  ],
  "evaluated_by": "evaluator_1",
  "timestamp": "2025-11-17T12:00:00Z"
}
```

## Benefits

1. **Independent Scaling**: Scale rule evaluation and action execution separately
2. **Better Resource Utilization**: Allocate resources based on workload
3. **Fault Isolation**: Failures in one service don't affect the other
4. **Performance**: Parallel processing of rules and actions
5. **Monitoring**: Separate metrics for evaluation and execution

## Monitoring

### Rule Evaluator Metrics
- Events consumed per second
- Rules evaluated per second
- Rule matches published to action queue
- Evaluation latency

### Action Executor Metrics
- Actions consumed from queue
- Actions executed per second
- Action execution latency
- Action failures

### Action Queue Metrics
- Queue depth (messages waiting)
- Consumer lag
- Throughput

