# Quick Start: Scalable Architecture

## Overview

The system now supports independent scaling of:
- **Rule Evaluators**: Evaluate rules against events
- **Action Executors**: Execute actions from the action queue

## Architecture

```
Events → Rule Evaluators → Action Queue → Action Executors
```

## Quick Start

### 1. Start Services

**Default (1 evaluator, 1 executor):**
```bash
docker-compose up -d
```

**Scaled (3 evaluators, 5 executors):**
```bash
docker-compose up -d --scale rule_evaluator=3 --scale action_executor=5
```

### 2. Verify Services

```bash
docker-compose ps | grep -E "(rule_evaluator|action_executor)"
```

### 3. Monitor

**Rule evaluators:**
```bash
docker-compose logs -f rule_evaluator
```

**Action executors:**
```bash
docker-compose logs -f action_executor
```

### 4. Test

```bash
./test_scaling.sh
```

## Scaling Commands

**Scale rule evaluators:**
```bash
docker-compose up -d --scale rule_evaluator=5
```

**Scale action executors:**
```bash
docker-compose up -d --scale action_executor=10
```

**Scale both:**
```bash
docker-compose up -d --scale rule_evaluator=3 --scale action_executor=5
```

## Monitoring

**Check action queue:**
```bash
docker-compose exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --all-groups | grep action_queue
```

**Check rule evaluation rate:**
```bash
docker-compose logs rule_evaluator --since 1m | grep "matched" | wc -l
```

**Check action execution rate:**
```bash
docker-compose logs action_executor --since 1m | grep "executed" | wc -l
```

## Documentation

- [SCALING_ARCHITECTURE.md](SCALING_ARCHITECTURE.md) - Architecture details
- [SCALING_TESTING_PLAN.md](SCALING_TESTING_PLAN.md) - Complete testing guide

