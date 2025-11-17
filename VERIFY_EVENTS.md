# How to Verify Kafka Events Are Reaching Your Service

This guide shows multiple ways to verify that events from Kafka are being consumed by your processor service.

## Method 1: Check Processor Logs (Easiest)

**Check if events are being received:**
```bash
docker-compose logs processor | grep "Received event"
```

**Watch in real-time:**
```bash
docker-compose logs -f processor | grep "Received event"
```

**Expected output:**
```
DEBUG - Received event from user_activity: add_to_cart
DEBUG - Received event from inventory: low_stock
DEBUG - Received event from payments: payment_success
```

**Count events received:**
```bash
docker-compose logs processor | grep "Received event" | wc -l
```

---

## Method 2: Check Consumer Groups (Most Reliable)

**List all consumer groups:**
```bash
docker-compose exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --list
```

**Expected output:**
```
rule_engine_user_activity
rule_engine_inventory
rule_engine_payments
```

**Check consumer lag (most important metric):**
```bash
# Check lag for user_activity topic
docker-compose exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --group rule_engine_user_activity
```

**Expected output:**
```
GROUP                TOPIC           PARTITION  CURRENT-OFFSET  LAG
rule_engine_user_activity  user_activity  0          1234           0
```

**What to look for:**
- ✓ **LAG = 0**: All messages are being consumed (ideal)
- ⚠ **LAG > 0**: Messages are queued (processor may be slow)
- ✗ **No consumer group**: Processor isn't consuming

**Check all consumer groups at once:**
```bash
docker-compose exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --all-groups
```

---

## Method 3: Check Kafka Topic Offsets

**Check current offsets (messages in topic):**
```bash
# Get offset information for a topic
docker-compose exec kafka kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 \
  --topic user_activity
```

**Expected output:**
```
user_activity:0:1234
```
This shows topic:partition:offset (total messages)

**Compare with consumer offset:**
```bash
# Get consumer offset
docker-compose exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --group rule_engine_user_activity \
  --topic user_activity
```

**If consumer offset < topic offset = messages are being consumed**

---

## Method 4: Monitor Rule Executions (Indirect but Effective)

**If rules are executing, events are definitely being received:**
```bash
docker-compose logs processor | grep "Rule.*executed successfully"
```

**Watch rule executions in real-time:**
```bash
docker-compose logs -f processor | grep "executed successfully"
```

**Count rule executions (indicates events processed):**
```bash
docker-compose logs processor | grep "executed successfully" | wc -l
```

---

## Method 5: Use Kafka Console Consumer (See Raw Messages)

**Consume messages directly from Kafka (bypasses your service):**
```bash
# Consume from beginning
docker-compose exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic user_activity \
  --from-beginning
```

**Consume only new messages:**
```bash
docker-compose exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic user_activity
```

**This shows you what messages are in Kafka, independent of your service.**

---

## Method 6: Check Message Counts

**Count total messages in a topic:**
```bash
# Get high watermark (total messages)
docker-compose exec kafka kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 \
  --topic user_activity \
  --time -1
```

**Compare with consumer position:**
```bash
# Get consumer position
docker-compose exec kafka kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 \
  --topic user_activity \
  --time -2
```

**Difference = messages consumed**

---

## Method 7: Real-Time Monitoring Script

**Create a monitoring script:**
```bash
#!/bin/bash
echo "=== Kafka Event Monitoring ==="
echo ""

echo "1. Consumer Groups:"
docker-compose exec -T kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 --list

echo ""
echo "2. Consumer Lag:"
docker-compose exec -T kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --all-groups | grep -E "GROUP|rule_engine"

echo ""
echo "3. Events received (last 1 min):"
docker-compose logs processor --since 1m | grep "Received event" | wc -l

echo ""
echo "4. Rules executed (last 1 min):"
docker-compose logs processor --since 1m | grep "executed successfully" | wc -l

echo ""
echo "5. Recent events:"
docker-compose logs processor --since 1m | grep "Received event" | tail -3
```

---

## Method 8: Check Processor Status

**Verify processor is running:**
```bash
docker-compose ps processor
```

**Check processor logs for connection:**
```bash
docker-compose logs processor | grep -E "(Created consumer|Connected|Started)"
```

**Expected:**
```
INFO - Created consumer for topic: user_activity
INFO - Created consumer for topic: inventory
INFO - Rule engine started. Waiting for events...
```

---

## Quick Verification Commands

**One-liner to check everything:**
```bash
echo "Consumer Groups:" && \
docker-compose exec -T kafka kafka-consumer-groups --bootstrap-server localhost:9092 --list && \
echo "" && \
echo "Consumer Lag:" && \
docker-compose exec -T kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --all-groups | grep rule_engine && \
echo "" && \
echo "Events received (total):" && \
docker-compose logs processor | grep "Received event" | wc -l
```

**Watch everything in real-time:**
```bash
watch -n 2 'docker-compose logs processor --since 10s | grep -E "(Received event|executed successfully)" | tail -10'
```

---

## Troubleshooting: Events Not Reaching Service

### Issue: No "Received event" messages

**Check 1: Is processor running?**
```bash
docker-compose ps processor
```

**Check 2: Are consumers created?**
```bash
docker-compose logs processor | grep "Created consumer"
```

**Check 3: Are events being produced?**
```bash
docker-compose logs user_activity_producer | tail -20
```

**Check 4: Consumer group exists?**
```bash
docker-compose exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 --list
```

**Check 5: Check for errors:**
```bash
docker-compose logs processor | grep -i error
```

### Issue: High Consumer Lag

**If LAG > 100:**
- Processor may be slow
- Too many events being produced
- Check processor logs for errors

**Solution:**
```bash
# Check processor resource usage
docker stats processor

# Check for errors
docker-compose logs processor | grep -i error
```

### Issue: Consumer Group Not Found

**If no consumer groups exist:**
- Processor hasn't started consuming
- Check processor logs for connection errors
- Verify Kafka is accessible

**Solution:**
```bash
# Restart processor
docker-compose restart processor

# Check logs
docker-compose logs -f processor
```

---

## Best Practices

1. **Monitor consumer lag regularly** - This is the best indicator
2. **Check processor logs** - Look for "Received event" messages
3. **Verify rule executions** - If rules execute, events are definitely being received
4. **Use consumer groups** - Most reliable way to verify consumption

---

## Expected Behavior

**Healthy system:**
- ✓ Consumer groups exist for all topics
- ✓ Consumer lag = 0 or very low (< 10)
- ✓ "Received event" messages in processor logs
- ✓ Rules executing regularly
- ✓ No errors in processor logs

**Unhealthy system:**
- ✗ No consumer groups
- ✗ High consumer lag (> 100)
- ✗ No "Received event" messages
- ✗ Errors in processor logs
- ✗ Processor not running

---

## Quick Test

**Run this to verify events are flowing:**
```bash
# 1. Check consumer groups exist
docker-compose exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 --list | grep rule_engine

# 2. Check lag is low
docker-compose exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --all-groups | grep rule_engine | awk '{print $6}'

# 3. Check events received in last minute
docker-compose logs processor --since 1m | grep "Received event" | wc -l
```

If all three show positive results, events are definitely reaching your service!

