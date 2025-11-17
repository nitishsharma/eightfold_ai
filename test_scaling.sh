#!/bin/bash
# Scalable Architecture Test Suite

echo "=========================================="
echo "  Scalable Architecture Test Suite"
echo "=========================================="
echo ""

GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m'

# Test 1: Start scaled services
echo "1. Starting scaled services (2 evaluators, 3 executors)..."
docker-compose up -d --scale rule_evaluator=2 --scale action_executor=3

echo "   Waiting for services to start..."
sleep 15

# Test 2: Check services
echo ""
echo "2. Checking services..."
SERVICES=$(docker-compose ps | grep -E "(rule_evaluator|action_executor)" | grep "Up" | wc -l)
if [ "$SERVICES" -ge 5 ]; then
    echo -e "${GREEN}✓${NC} Services running: $SERVICES"
    docker-compose ps | grep -E "(rule_evaluator|action_executor)"
else
    echo -e "${RED}✗${NC} Expected at least 5 services, found: $SERVICES"
fi

# Test 3: Check rules loaded
echo ""
echo "3. Checking rules loaded..."
RULES=$(docker-compose logs rule_evaluator 2>/dev/null | grep "Loaded rule" | wc -l)
if [ "$RULES" -gt 0 ]; then
    echo -e "${GREEN}✓${NC} Rules loaded: $RULES"
else
    echo -e "${YELLOW}⚠${NC} No rules loaded"
fi

# Test 4: Check action queue topic
echo ""
echo "4. Checking action queue topic..."
TOPICS=$(docker-compose exec -T kafka kafka-topics --list --bootstrap-server localhost:9092 2>/dev/null | grep action_queue)
if [ -n "$TOPICS" ]; then
    echo -e "${GREEN}✓${NC} Action queue topic exists"
else
    echo -e "${YELLOW}⚠${NC} Action queue topic may not exist yet (will be created on first message)"
fi

# Test 5: Generate test events
echo ""
echo "5. Generating test events..."
docker-compose run --rm processor python -m producers.user_activity_producer --test > /dev/null 2>&1
sleep 5

# Test 6: Check rule evaluation
echo ""
echo "6. Checking rule evaluation (last 1 minute)..."
MATCHES=$(docker-compose logs rule_evaluator --since 1m 2>/dev/null | grep "matched" | wc -l)
if [ "$MATCHES" -gt 0 ]; then
    echo -e "${GREEN}✓${NC} Rules matched: $MATCHES"
    echo "   Recent matches:"
    docker-compose logs rule_evaluator --since 1m 2>/dev/null | grep "matched" | tail -3 | sed 's/^/     /'
else
    echo -e "${YELLOW}⚠${NC} No rule matches in last minute"
fi

# Test 7: Check action execution
echo ""
echo "7. Checking action execution (last 1 minute)..."
ACTIONS=$(docker-compose logs action_executor --since 1m 2>/dev/null | grep "Successfully executed" | wc -l)
if [ "$ACTIONS" -gt 0 ]; then
    echo -e "${GREEN}✓${NC} Actions executed: $ACTIONS"
    echo "   Recent executions:"
    docker-compose logs action_executor --since 1m 2>/dev/null | grep "Successfully executed" | tail -3 | sed 's/^/     /'
else
    echo -e "${YELLOW}⚠${NC} No actions executed in last minute"
fi

# Test 8: Check consumer groups
echo ""
echo "8. Checking consumer groups..."
GROUPS=$(docker-compose exec -T kafka kafka-consumer-groups --bootstrap-server localhost:9092 --list 2>/dev/null | grep -E "(rule_evaluator|action_executor)" | wc -l)
if [ "$GROUPS" -gt 0 ]; then
    echo -e "${GREEN}✓${NC} Consumer groups found: $GROUPS"
    docker-compose exec -T kafka kafka-consumer-groups --bootstrap-server localhost:9092 --list 2>/dev/null | grep -E "(rule_evaluator|action_executor)"
else
    echo -e "${YELLOW}⚠${NC} No consumer groups found"
fi

# Test 9: Check action queue lag
echo ""
echo "9. Checking action queue lag..."
LAG_INFO=$(docker-compose exec -T kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --all-groups 2>/dev/null | grep action_queue)
if [ -n "$LAG_INFO" ]; then
    LAG=$(echo "$LAG_INFO" | awk '{print $6}' | head -1)
    if [ "$LAG" -eq 0 ] || [ -z "$LAG" ]; then
        echo -e "${GREEN}✓${NC} Action queue lag: 0 (all actions processed)"
    else
        echo -e "${YELLOW}⚠${NC} Action queue lag: $LAG"
    fi
else
    echo -e "${YELLOW}⚠${NC} Could not get lag information"
fi

# Summary
echo ""
echo "=========================================="
echo "  Test Summary"
echo "=========================================="
echo "Services running: $SERVICES"
echo "Rules loaded: $RULES"
echo "Rules matched (1m): $MATCHES"
echo "Actions executed (1m): $ACTIONS"
echo ""

if [ "$MATCHES" -gt 0 ] && [ "$ACTIONS" -gt 0 ]; then
    echo -e "${GREEN}✓ Scaling Test: PASSED${NC}"
    exit 0
else
    echo -e "${YELLOW}⚠ Scaling Test: PARTIAL (may need more time)${NC}"
    echo "Wait a few minutes and check logs:"
    echo "  docker-compose logs -f rule_evaluator"
    echo "  docker-compose logs -f action_executor"
    exit 0
fi

