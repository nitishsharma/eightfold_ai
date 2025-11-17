# Testing Plan: Scalable Architecture

This testing plan covers the new scalable architecture with independent rule evaluators and action executors.

## Architecture Overview

```
Event Producers → Kafka Topics → Rule Evaluators → Action Queue → Action Executors
```

## Test Stages

### Stage 1: Basic Service Startup and Verification

**1.1 Start all services:**
```bash
docker-compose down
docker-compose up -d
```

**1.2 Verify services are running:**
```bash
docker-compose ps
```

**Expected services:**
- `rule_evaluator` (1 instance)
- `action_executor` (1 instance)
- `kafka`, `zookeeper`
- Event producers

**1.3 Check service logs:**
```bash
# Rule evaluator
docker-compose logs rule_evaluator | head -20

# Action executor
docker-compose logs action_executor | head -20
```

**Expected:**
- Rule evaluator: "Rule evaluator started. Waiting for events..."
- Action executor: "Action executor started. Waiting for actions..."

**1.4 Verify rules are loaded:**
```bash
docker-compose logs rule_evaluator | grep "Loaded rule"
```

**Expected:** Rules loaded successfully

---

### Stage 2: Single Instance Testing

**2.1 Test event flow with single instances:**

**Monitor rule evaluator:**
```bash
docker-compose logs -f rule_evaluator | grep -E "(matched|evaluated)"
```

**Monitor action executor:**
```bash
docker-compose logs -f action_executor | grep -E "(Executing|executed)"
```

**Trigger test events:**
```bash
docker-compose run --rm processor python -m producers.user_activity_producer --test
```

**2.2 Verify end-to-end flow:**
1. Events produced → Check producer logs
2. Events consumed by evaluator → Check evaluator logs for "Received event"
3. Rules matched → Check evaluator logs for "Rule X matched"
4. Actions published → Check evaluator logs for "Published rule match"
5. Actions consumed → Check executor logs for "Received action message"
6. Actions executed → Check executor logs for "Successfully executed actions"

**2.3 Check action queue:**
```bash
# List topics
docker-compose exec kafka kafka-topics --list --bootstrap-server localhost:9092

# Should see: action_queue

# Check consumer groups
docker-compose exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --list

# Should see: action_executor_executor_1
```

---

### Stage 3: Rule Evaluator Scaling Test

**3.1 Scale rule evaluators:**
```bash
docker-compose up -d --scale rule_evaluator=3
```

**3.2 Verify multiple instances:**
```bash
docker-compose ps | grep rule_evaluator
```

**Expected:** 3 instances running

**3.3 Check instance IDs:**
```bash
docker-compose logs rule_evaluator | grep "instance_id\|INSTANCE_ID" | head -10
```

**3.4 Test load distribution:**
```bash
# Generate high volume of events
for i in {1..100}; do
  docker-compose run --rm processor python -m producers.user_activity_producer --test
done
```

**3.5 Monitor all evaluators:**
```bash
# Terminal 1
docker-compose logs -f rule_evaluator | grep "matched"

# Terminal 2 - Check individual instances
docker-compose logs rule_evaluator | grep "evaluator_1.*matched" | wc -l
docker-compose logs rule_evaluator | grep "evaluator_2.*matched" | wc -l
docker-compose logs rule_evaluator | grep "evaluator_3.*matched" | wc -l
```

**Expected:** All instances processing events

**3.6 Check consumer groups:**
```bash
docker-compose exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --all-groups | grep rule_evaluator
```

**Expected:** Multiple consumer groups (one per evaluator instance)

---

### Stage 4: Action Executor Scaling Test

**4.1 Scale action executors:**
```bash
docker-compose up -d --scale action_executor=5
```

**4.2 Verify multiple instances:**
```bash
docker-compose ps | grep action_executor
```

**Expected:** 5 instances running

**4.3 Test action execution distribution:**
```bash
# Generate events that trigger actions
docker-compose run --rm processor python -m producers.user_activity_producer --test
docker-compose run --rm processor python -m producers.inventory_producer --test
```

**4.4 Monitor action execution:**
```bash
# Watch all executors
docker-compose logs -f action_executor | grep "Executing actions"

# Count actions per instance
docker-compose logs action_executor | grep "executor_1.*Executing" | wc -l
docker-compose logs action_executor | grep "executor_2.*Executing" | wc -l
# ... etc
```

**4.5 Check action queue consumer group:**
```bash
docker-compose exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --group action_executor_executor_1
```

**Expected:** All executors share same consumer group (load balancing)

**4.6 Check action queue lag:**
```bash
docker-compose exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --all-groups | grep action_executor
```

**Expected:** Low or zero lag (all actions being processed)

---

### Stage 5: Combined Scaling Test

**5.1 Scale both services:**
```bash
docker-compose up -d --scale rule_evaluator=3 --scale action_executor=5
```

**5.2 Verify all instances:**
```bash
docker-compose ps | grep -E "(rule_evaluator|action_executor)"
```

**5.3 Generate high load:**
```bash
# Run multiple producers in parallel
docker-compose run --rm processor python -m producers.user_activity_producer --test &
docker-compose run --rm processor python -m producers.inventory_producer --test &
docker-compose run --rm processor python -m producers.payment_producer --test &
wait
```

**5.4 Monitor system:**
```bash
# Rule evaluation rate
watch -n 2 'docker-compose logs rule_evaluator --since 10s | grep "matched" | wc -l'

# Action execution rate
watch -n 2 'docker-compose logs action_executor --since 10s | grep "Successfully executed" | wc -l'

# Action queue depth
watch -n 2 'docker-compose exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --all-groups | grep action_queue'
```

**5.5 Check resource usage:**
```bash
docker stats --no-stream | grep -E "(rule_evaluator|action_executor)"
```

---

### Stage 6: Performance and Load Testing

**6.1 Baseline performance (1 evaluator, 1 executor):**
```bash
# Reset
docker-compose up -d --scale rule_evaluator=1 --scale action_executor=1

# Generate events and measure
time docker-compose run --rm processor python -m producers.user_activity_producer --test

# Count throughput
docker-compose logs rule_evaluator --since 1m | grep "matched" | wc -l
docker-compose logs action_executor --since 1m | grep "executed" | wc -l
```

**6.2 Scaled performance (3 evaluators, 5 executors):**
```bash
docker-compose up -d --scale rule_evaluator=3 --scale action_executor=5

# Same test
time docker-compose run --rm processor python -m producers.user_activity_producer --test

# Compare throughput
docker-compose logs rule_evaluator --since 1m | grep "matched" | wc -l
docker-compose logs action_executor --since 1m | grep "executed" | wc -l
```

**6.3 Measure latency:**
```bash
# Time from event to action execution
# Check timestamps in logs
docker-compose logs rule_evaluator | grep "matched" | tail -1
docker-compose logs action_executor | grep "executed" | tail -1
```

---

### Stage 7: Fault Tolerance Testing

**7.1 Test evaluator failure:**
```bash
# Scale to 3 evaluators
docker-compose up -d --scale rule_evaluator=3

# Stop one evaluator
docker-compose stop eightfold_ai-rule_evaluator-1

# Verify others continue
docker-compose logs rule_evaluator | tail -20
```

**7.2 Test executor failure:**
```bash
# Scale to 5 executors
docker-compose up -d --scale action_executor=5

# Stop one executor
docker-compose stop eightfold_ai-action_executor-1

# Verify others continue
docker-compose logs action_executor | tail -20

# Check queue lag (should not increase significantly)
docker-compose exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --group action_executor_executor_1
```

**7.3 Test recovery:**
```bash
# Restart stopped service
docker-compose start eightfold_ai-rule_evaluator-1

# Verify it rejoins
docker-compose logs rule_evaluator | tail -10
```

---

### Stage 8: Action Queue Monitoring

**8.1 Check action queue topic:**
```bash
docker-compose exec kafka kafka-topics --describe \
  --bootstrap-server localhost:9092 \
  --topic action_queue
```

**8.2 Monitor queue depth:**
```bash
# Get message count
docker-compose exec kafka kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 \
  --topic action_queue

# Check consumer lag
docker-compose exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --all-groups | grep action_queue
```

**8.3 Test queue under load:**
```bash
# Generate many events
for i in {1..50}; do
  docker-compose run --rm processor python -m producers.user_activity_producer --test
done

# Monitor queue
watch -n 1 'docker-compose exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --all-groups | grep action_queue'
```

---

### Stage 9: End-to-End Integration Test

**9.1 Complete flow test:**
```bash
# Start with scaled services
docker-compose up -d --scale rule_evaluator=2 --scale action_executor=3

# Monitor all components
docker-compose logs -f | grep -E "(matched|Executing|executed|MOCK)"
```

**9.2 Generate events:**
```bash
docker-compose run --rm processor python -m producers.user_activity_producer --test
docker-compose run --rm processor python -m producers.inventory_producer --test
docker-compose run --rm processor python -m producers.payment_producer --test
```

**9.3 Verify complete flow:**
1. ✓ Events produced
2. ✓ Events consumed by evaluators
3. ✓ Rules evaluated
4. ✓ Matches published to action queue
5. ✓ Actions consumed by executors
6. ✓ Actions executed

**9.4 Check metrics:**
```bash
# Total events processed
docker-compose logs rule_evaluator | grep "Received event" | wc -l

# Total rules matched
docker-compose logs rule_evaluator | grep "matched" | wc -l

# Total actions executed
docker-compose logs action_executor | grep "Successfully executed" | wc -l
```

---

### Stage 10: Scaling Validation

**10.1 Test scaling up:**
```bash
# Start with 1 of each
docker-compose up -d --scale rule_evaluator=1 --scale action_executor=1

# Generate baseline
docker-compose run --rm processor python -m producers.user_activity_producer --test

# Scale up
docker-compose up -d --scale rule_evaluator=3 --scale action_executor=5

# Generate same load
docker-compose run --rm processor python -m producers.user_activity_producer --test

# Compare processing time
```

**10.2 Test scaling down:**
```bash
# Scale down
docker-compose up -d --scale rule_evaluator=1 --scale action_executor=1

# Verify no messages lost
docker-compose exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --all-groups | grep -E "(rule_evaluator|action_executor)"
```

---

## Automated Test Script

Create `test_scaling.sh`:

```bash
#!/bin/bash
echo "=== Scalable Architecture Test Suite ==="

echo "1. Starting services..."
docker-compose up -d --scale rule_evaluator=2 --scale action_executor=3

echo "2. Waiting for services..."
sleep 10

echo "3. Checking services..."
docker-compose ps | grep -E "(rule_evaluator|action_executor)"

echo "4. Testing event flow..."
docker-compose run --rm processor python -m producers.user_activity_producer --test

echo "5. Checking rule evaluation..."
sleep 5
MATCHES=$(docker-compose logs rule_evaluator --since 1m | grep "matched" | wc -l)
echo "   Rules matched: $MATCHES"

echo "6. Checking action execution..."
ACTIONS=$(docker-compose logs action_executor --since 1m | grep "Successfully executed" | wc -l)
echo "   Actions executed: $ACTIONS"

echo "7. Checking action queue..."
docker-compose exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --all-groups | grep action_queue

echo "=== Test Complete ==="
```

---

## Success Criteria

✅ **All tests pass if:**
- Services start successfully
- Rules are loaded and evaluated
- Actions are published to queue
- Actions are consumed and executed
- Scaling works (multiple instances process in parallel)
- No messages lost during scaling
- Queue lag remains low
- System handles failures gracefully

---

## Troubleshooting

**Evaluators not processing:**
- Check rules loaded: `docker-compose logs rule_evaluator | grep "Loaded rule"`
- Check consumer groups: `docker-compose exec kafka kafka-consumer-groups --list`
- Verify topics exist: `docker-compose exec kafka kafka-topics --list`

**Actions not executing:**
- Check action queue: `docker-compose exec kafka kafka-topics --list | grep action_queue`
- Check executor logs: `docker-compose logs action_executor`
- Verify consumer group: `docker-compose exec kafka kafka-consumer-groups --describe --all-groups`

**High queue lag:**
- Scale up executors: `docker-compose up -d --scale action_executor=10`
- Check executor errors: `docker-compose logs action_executor | grep -i error`

