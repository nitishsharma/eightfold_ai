# Quick Start Guide

## Prerequisites
- Docker and Docker Compose installed
- 4GB+ RAM available

## Start the System

```bash
# Build and start all services
docker-compose up -d

# View logs
docker-compose logs -f processor
```

## Verify It's Working

1. **Check services are running:**
   ```bash
   docker-compose ps
   ```

2. **Check Kafka topics:**
   ```bash
   docker-compose exec kafka kafka-topics --list --bootstrap-server localhost:9092
   ```

3. **Check rules are loaded:**
   ```bash
   docker-compose logs processor | grep "Loaded rule"
   ```

4. **Watch events being processed:**
   ```bash
   docker-compose logs -f processor | grep "Rule.*executed"
   ```

## Test Individual Components

### Test Producers
```bash
# User activity events
docker-compose run --rm processor python -m producers.user_activity_producer --test

# Inventory events
docker-compose run --rm processor python -m producers.inventory_producer --test

# Payment events
docker-compose run --rm processor python -m producers.payment_producer --test
```

### Test Rule Loading
```bash
docker-compose exec processor python -c "
from processor.rule_loader import RuleLoader
loader = RuleLoader()
loader.load_rules()
print(loader.list_rules())
"
```

## Stop the System

```bash
docker-compose down
```

## Common Issues

**Kafka not ready:**
- Wait 30-60 seconds after starting
- Check: `docker-compose logs kafka`

**Rules not loading:**
- Check `config/rule_registry.json` syntax
- Verify rule files exist in `rules/` directory
- Check processor logs: `docker-compose logs processor`

**No events:**
- Verify producers are running: `docker-compose ps`
- Check producer logs: `docker-compose logs user_activity_producer`

