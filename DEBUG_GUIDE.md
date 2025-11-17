# Step-by-Step Debugging Guide

## Overview
This guide walks you through debugging the event processing system step by step.

## Step 1: Verify Docker Services Are Running

**Check all services status:**
```bash
docker-compose ps
```

**Expected output:**
```
NAME                          STATUS
eightfold_ai-kafka-1          Up
eightfold_ai-processor-1      Up
eightfold_ai-zookeeper-1      Up
eightfold_ai-user_activity_producer-1    Up
eightfold_ai-inventory_producer-1        Up
eightfold_ai-payment_producer-1          Up
```

**If services are not running:**
```bash
# Check logs for errors
docker-compose logs kafka
docker-compose logs processor

# Restart services
docker-compose restart
```

---

## Step 2: Verify Kafka is Healthy

**Check Kafka health:**
```bash
docker-compose exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092
```

**Expected:** Should return API version information without errors.

**Check Kafka logs:**
```bash
docker-compose logs kafka | tail -50
```

**Look for:**
- ✓ "Kafka Server started" message
- ✓ No connection errors
- ✗ Any ERROR or FATAL messages

**Verify Kafka configuration:**
```bash
docker-compose exec kafka env | grep KAFKA
```

**Expected:**
- `KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://kafka:9092`
- `KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:9092`

---

## Step 3: Test Network Connectivity

**Test if services can reach Kafka (from processor container):**
```bash
docker-compose exec processor python /app/test_connection.py
```

**Or use inline Python:**
```bash
docker-compose exec processor python -c "
import socket
sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
sock.settimeout(2)
result = sock.connect_ex(('kafka', 9092))
sock.close()
print('✓ Can reach kafka:9092' if result == 0 else '✗ Cannot reach kafka:9092')
"
```

**Expected:** `✓ Can reach kafka:9092`

**If connection fails:**
1. Check if Kafka is running: `docker-compose ps kafka`
2. Check Kafka logs: `docker-compose logs kafka`
3. Verify network: `docker network ls` and `docker network inspect eightfold_ai_default`

---

## Step 4: Verify Environment Variables

**Check processor environment:**
```bash
docker-compose exec processor env | grep KAFKA
```

**Expected:**
```
KAFKA_BOOTSTRAP_SERVERS=kafka:9092
```

**If incorrect:**
- Check `docker-compose.yml` environment section
- Restart the service: `docker-compose restart processor`

**Check producer environments:**
```bash
docker-compose exec user_activity_producer env | grep KAFKA
docker-compose exec inventory_producer env | grep KAFKA
docker-compose exec payment_producer env | grep KAFKA
```

---

## Step 5: Test Producer Connection

**Test user activity producer:**
```bash
docker-compose run --rm processor python -m producers.user_activity_producer --test
```

**Expected output:**
```
INFO - Connected to Kafka at kafka:9092
INFO - Running in test mode - producing 10 events
INFO - Test mode complete
INFO - Closing the Kafka producer with 10 secs timeout.
```

**Look for errors:**
- ✗ `ECONNREFUSED` → Kafka not reachable (go back to Step 3)
- ✗ `Connection timeout` → Kafka not ready (wait 30 seconds, retry)
- ✗ `NoBrokersAvailable` → Wrong bootstrap servers (check Step 4)

**If producer fails:**
1. Check Kafka is ready: `docker-compose logs kafka | grep "started"`
2. Wait 30 seconds and retry
3. Check producer logs: `docker-compose logs user_activity_producer`

---

## Step 6: Verify Kafka Topics Are Created

**List all topics:**
```bash
docker-compose exec kafka kafka-topics --list --bootstrap-server localhost:9092
```

**Expected topics:**
```
__consumer_offsets
inventory
payments
user_activity
```

**If topics are missing:**
- Topics are auto-created when first message is sent
- Run producer test again: `docker-compose run --rm processor python -m producers.user_activity_producer --test`
- Check Kafka logs for topic creation errors

**Check topic details:**
```bash
docker-compose exec kafka kafka-topics --describe --bootstrap-server localhost:9092 --topic user_activity
```

---

## Step 7: Test Rule Loading

**Verify rules are loaded:**
```bash
docker-compose exec processor python -c "
from processor.rule_loader import RuleLoader
loader = RuleLoader()
rules = loader.load_rules()
print('Loaded rules:', loader.list_rules())
print('Total rules:', sum(len(r) for r in rules.values()))
"
```

**Expected output:**
```
Loaded rules: {'user_activity': ['Rule'], 'inventory': ['Rule']}
Total rules: 2
```

**If rules don't load:**
1. Check rule registry: `docker-compose exec processor cat /app/config/rule_registry.json`
2. Verify rule files exist: `docker-compose exec processor ls -la /app/rules/`
3. Check rule syntax: `docker-compose exec processor python -c "import sys; sys.path.insert(0, '/app'); from rules.cart_reminder_rule import Rule; print('Rule OK')"`

**Common issues:**
- Rule class not named `Rule` → Fix class name
- Syntax error in rule → Check Python syntax
- Missing import → Check rule imports

---

## Step 8: Test Rule Execution

**Monitor processor logs in real-time:**
```bash
# Terminal 1: Watch processor logs
docker-compose logs -f processor
```

**In another terminal, trigger events:**
```bash
# Terminal 2: Send test events
docker-compose run --rm processor python -m producers.user_activity_producer --test
```

**Look for in processor logs:**
```
INFO - Received event from user_activity: add_to_cart
INFO - Executing rule Cart Reminder Rule on event: add_to_cart
INFO - Rule Cart Reminder Rule executed successfully for event add_to_cart
INFO - [MOCK SCHEDULE] Task: cart_reminder, Delay: 86400s
```

**If rules don't execute:**
1. Check events are being consumed: Look for "Received event" messages
2. Check rule conditions: Verify event type matches rule logic
3. Check rule logs: Look for rule-specific log messages
4. Verify rule registry mapping: Topic must match in `rule_registry.json`

---

## Step 9: Verify End-to-End Flow

**Start all services:**
```bash
docker-compose up -d
```

**Wait 30 seconds for services to start, then check logs:**
```bash
# Check all services are producing/consuming
docker-compose logs --tail=50 | grep -E "(Connected|Received|executed|Sent event)"
```

**Expected:**
- Producers: "Connected to Kafka"
- Processor: "Loaded rule", "Created consumer"
- Events: "Sent event", "Received event", "Rule executed"

**Monitor continuously:**
```bash
docker-compose logs -f | grep -E "(Rule executed|MOCK)"
```

**Count rule executions:**
```bash
docker-compose logs processor | grep "Rule.*executed successfully" | wc -l
```

---

## Step 10: Performance and Resource Check

**Check resource usage:**
```bash
docker stats --no-stream
```

**Check Kafka consumer lag:**
```bash
docker-compose exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --list
docker-compose exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group rule_engine_user_activity
```

**Check message rates:**
```bash
# Count messages in a topic
docker-compose exec kafka kafka-run-class kafka.tools.GetOffsetShell --broker-list localhost:9092 --topic user_activity
```

---

## Common Issues and Quick Fixes

### Issue: "ECONNREFUSED" or "Connection refused"
**Fix:**
1. Verify Kafka is running: `docker-compose ps kafka`
2. Check Kafka logs: `docker-compose logs kafka`
3. Restart Kafka: `docker-compose restart kafka`
4. Wait 30 seconds and retry

### Issue: "NoBrokersAvailable"
**Fix:**
1. Check environment variable: `docker-compose exec processor env | grep KAFKA_BOOTSTRAP_SERVERS`
2. Should be `kafka:9092` (not `localhost:9092`)
3. Restart service: `docker-compose restart processor`

### Issue: Rules not loading
**Fix:**
1. Check rule registry JSON syntax: `docker-compose exec processor cat /app/config/rule_registry.json | python -m json.tool`
2. Verify rule file exists: `docker-compose exec processor ls /app/rules/`
3. Check rule class name is `Rule`: `docker-compose exec processor grep "class Rule" /app/rules/*.py`

### Issue: Rules not executing
**Fix:**
1. Verify events are being consumed: Check for "Received event" in logs
2. Check rule conditions match events: Review rule `process()` method
3. Verify topic mapping in registry: `docker-compose exec processor cat /app/config/rule_registry.json`

### Issue: Producer timeout warnings
**Fix:**
- Already fixed in code with `flush()` and `close(timeout=10)`
- If still seeing warnings, check Kafka is responsive

### Issue: Services crash on startup
**Fix:**
1. Check logs: `docker-compose logs <service_name>`
2. Verify dependencies: Kafka must be healthy before other services
3. Check health checks: `docker-compose ps` shows health status

---

## Debugging Checklist

Use this checklist when debugging:

- [ ] All Docker services are running (`docker-compose ps`)
- [ ] Kafka is healthy and accessible
- [ ] Network connectivity works (test_connection.py)
- [ ] Environment variables are correct
- [ ] Producers can connect and send events
- [ ] Kafka topics are created
- [ ] Rules are loaded successfully
- [ ] Events are being consumed
- [ ] Rules are executing
- [ ] No errors in logs

---

## Advanced Debugging

### Enable verbose logging:
```bash
# Set log level to DEBUG in producer
docker-compose exec processor python -c "
import logging
logging.basicConfig(level=logging.DEBUG)
"
```

### Inspect Kafka messages:
```bash
# Consume messages from a topic
docker-compose exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic user_activity --from-beginning
```

### Check consumer groups:
```bash
docker-compose exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --list
docker-compose exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --all-groups
```

### Monitor in real-time:
```bash
# Watch all logs
docker-compose logs -f

# Watch specific service
docker-compose logs -f processor

# Filter for specific patterns
docker-compose logs -f | grep -i error
docker-compose logs -f | grep -i "rule executed"
```

---

## Getting Help

If issues persist after following this guide:

1. **Collect logs:**
   ```bash
   docker-compose logs > debug_logs.txt
   ```

2. **Check system resources:**
   ```bash
   docker stats > resource_usage.txt
   ```

3. **Verify configuration:**
   ```bash
   docker-compose config > docker_compose_config.txt
   ```

4. **Review:**
   - `TROUBLESHOOTING.md` for specific error messages
   - `README.md` for setup instructions
   - Service-specific logs for detailed errors

