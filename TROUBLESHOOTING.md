# Troubleshooting Guide

## Kafka Connection Issues

### Error: `ECONNREFUSED` or `Connection refused`

**Symptoms:**
```
KafkaConnectionError: 111 ECONNREFUSED
<BrokerConnection node_id=1 host=localhost:9092 <connecting> [IPv6 ('::1', 9092, 0, 0)]>: Closing connection.
```

**Cause:**
- Services inside Docker containers are trying to connect to `localhost:9092`
- Kafka is advertising `localhost:9092` which doesn't work from inside containers
- Need to use Docker service name `kafka:9092` for internal communication

**Solution:**
1. **Restart services** to apply the fixed configuration:
   ```bash
   docker-compose down
   docker-compose up -d
   ```

2. **Verify Kafka configuration:**
   ```bash
   docker-compose exec kafka env | grep KAFKA
   ```
   Should show:
   - `KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://kafka:9092`
   - `KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:9092`

3. **Check if services can reach Kafka:**
   ```bash
   # Option 1: Use the test script
   docker-compose exec processor python /app/test_connection.py
   
   # Option 2: Test using Python inline (ping not available in slim image)
   docker-compose exec processor python -c "
   import socket
   try:
       sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
       sock.settimeout(2)
       result = sock.connect_ex(('kafka', 9092))
       sock.close()
       if result == 0:
           print('✓ Can reach kafka:9092')
       else:
           print('✗ Cannot reach kafka:9092')
   except Exception as e:
       print(f'Error: {e}')
   "
   ```

4. **Verify environment variables:**
   ```bash
   docker-compose exec processor env | grep KAFKA_BOOTSTRAP_SERVERS
   ```
   Should show: `KAFKA_BOOTSTRAP_SERVERS=kafka:9092`

### Services Starting Before Kafka is Ready

**Symptoms:**
- Connection errors on startup
- Services crash and restart

**Solution:**
- Health checks are configured in `docker-compose.yml`
- Services wait for Kafka to be healthy before starting
- If issues persist, increase retry delays in producer/consumer code

### Testing Connection

```bash
# Test Kafka connection from inside a container
docker-compose exec processor python -c "
from kafka import KafkaProducer
import os
import sys

try:
    bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
    print(f'Attempting to connect to {bootstrap_servers}...')
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        api_version=(0, 10, 1),
        request_timeout_ms=5000
    )
    # Try to get metadata to verify connection
    metadata = producer.list_topics(timeout=5)
    print('✓ Connection successful!')
    print(f'Available topics: {list(metadata.topics.keys())}')
    producer.close()
except Exception as e:
    print(f'✗ Connection failed: {e}')
    sys.exit(1)
"
```

## Rule Loading Issues

### Rules Not Loading

**Check:**
1. Rule file exists in `rules/` directory
2. Rule class is named `Rule` (capital R)
3. Rule has `process(event)` method
4. Rule is listed in `config/rule_registry.json`

**Debug:**
```bash
docker-compose exec processor python -c "
from processor.rule_loader import RuleLoader
loader = RuleLoader()
loader.load_rules()
print(loader.list_rules())
"
```

## Event Production Issues

### No Events Being Produced

**Check:**
1. Producer services are running: `docker-compose ps`
2. Producer logs: `docker-compose logs user_activity_producer`
3. Kafka topics exist: `docker-compose exec kafka kafka-topics --list --bootstrap-server localhost:9092`

**Test producer manually:**
```bash
docker-compose run --rm processor python -m producers.user_activity_producer --test
```

## Rule Execution Issues

### Rules Not Executing

**Check:**
1. Events are being consumed: `docker-compose logs processor | grep "Received event"`
2. Rules are loaded: `docker-compose logs processor | grep "Loaded rule"`
3. Rule conditions match events

**Debug:**
```bash
# Watch processor logs in real-time
docker-compose logs -f processor
```

## Performance Issues

### High Latency

- Check Kafka consumer lag
- Monitor system resources: `docker stats`
- Consider increasing Kafka partitions
- Scale processor instances

### Memory Issues

- Increase Docker memory limit
- Check for memory leaks in rules
- Monitor with: `docker stats`

## Common Commands

```bash
# Restart all services
docker-compose restart

# Restart specific service
docker-compose restart processor

# View logs
docker-compose logs -f processor

# Check service status
docker-compose ps

# Clean restart (removes volumes)
docker-compose down -v
docker-compose up -d
```

