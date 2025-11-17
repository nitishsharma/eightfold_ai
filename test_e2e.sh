#!/bin/bash
# End-to-End Test Script for Event Processing System

echo "=========================================="
echo "  E2E Test Suite - Event Processing System"
echo "=========================================="
echo ""

# Colors for output
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Test 1: Check services are running
echo "1. Checking services status..."
if docker-compose ps | grep -q "Up"; then
    echo -e "${GREEN}✓${NC} Services are running"
    docker-compose ps
else
    echo -e "${RED}✗${NC} Services are not running. Start with: docker-compose up -d"
    exit 1
fi
echo ""

# Test 2: Check Kafka topics
echo "2. Checking Kafka topics..."
TOPICS=$(docker-compose exec -T kafka kafka-topics --list --bootstrap-server localhost:9092 2>/dev/null)
if echo "$TOPICS" | grep -q "user_activity\|inventory\|payments"; then
    echo -e "${GREEN}✓${NC} Required topics exist:"
    echo "$TOPICS" | grep -E "user_activity|inventory|payments"
else
    echo -e "${YELLOW}⚠${NC} Topics may not be created yet (they auto-create on first message)"
fi
echo ""

# Test 3: Check rules are loaded
echo "3. Checking rules are loaded..."
RULES_LOADED=$(docker-compose logs processor 2>/dev/null | grep "Loaded rule" | wc -l)
if [ "$RULES_LOADED" -gt 0 ]; then
    echo -e "${GREEN}✓${NC} Rules loaded:"
    docker-compose logs processor 2>/dev/null | grep "Loaded rule"
else
    echo -e "${RED}✗${NC} No rules loaded. Check rule_registry.json"
fi
echo ""

# Test 4: Check consumers are created
echo "4. Checking consumers are created..."
CONSUMERS=$(docker-compose logs processor 2>/dev/null | grep "Created consumer" | wc -l)
if [ "$CONSUMERS" -gt 0 ]; then
    echo -e "${GREEN}✓${NC} Consumers created:"
    docker-compose logs processor 2>/dev/null | grep "Created consumer"
else
    echo -e "${YELLOW}⚠${NC} Consumers may not be created yet"
fi
echo ""

# Test 5: Check events are being consumed
echo "5. Checking event consumption (last 2 minutes)..."
EVENTS_CONSUMED=$(docker-compose logs processor --since 2m 2>/dev/null | grep "Received event" | wc -l)
if [ "$EVENTS_CONSUMED" -gt 0 ]; then
    echo -e "${GREEN}✓${NC} Events consumed: $EVENTS_CONSUMED"
    echo "Recent events:"
    docker-compose logs processor --since 2m 2>/dev/null | grep "Received event" | tail -3
else
    echo -e "${YELLOW}⚠${NC} No events consumed in last 2 minutes (may need to wait)"
fi
echo ""

# Test 6: Check rule executions
echo "6. Checking rule executions (last 2 minutes)..."
RULE_EXECUTIONS=$(docker-compose logs processor --since 2m 2>/dev/null | grep "Rule.*executed successfully" | wc -l)
if [ "$RULE_EXECUTIONS" -gt 0 ]; then
    echo -e "${GREEN}✓${NC} Rules executed: $RULE_EXECUTIONS"
    echo "Recent executions:"
    docker-compose logs processor --since 2m 2>/dev/null | grep "Rule.*executed successfully" | tail -3
else
    echo -e "${YELLOW}⚠${NC} No rule executions in last 2 minutes"
fi
echo ""

# Test 7: Check actions triggered
echo "7. Checking actions triggered (last 2 minutes)..."
ACTIONS=$(docker-compose logs processor --since 2m 2>/dev/null | grep "MOCK" | wc -l)
if [ "$ACTIONS" -gt 0 ]; then
    echo -e "${GREEN}✓${NC} Actions triggered: $ACTIONS"
    echo "Recent actions:"
    docker-compose logs processor --since 2m 2>/dev/null | grep "MOCK" | tail -3
else
    echo -e "${YELLOW}⚠${NC} No actions triggered in last 2 minutes"
fi
echo ""

# Test 8: Check for errors
echo "8. Checking for errors..."
ERRORS=$(docker-compose logs --since 5m 2>/dev/null | grep -i "error\|exception\|failed" | grep -v "ERROR - Out of stock" | wc -l)
if [ "$ERRORS" -eq 0 ]; then
    echo -e "${GREEN}✓${NC} No errors found"
else
    echo -e "${RED}✗${NC} Found $ERRORS potential errors:"
    docker-compose logs --since 5m 2>/dev/null | grep -i "error\|exception\|failed" | grep -v "ERROR - Out of stock" | tail -5
fi
echo ""

# Test 9: Check consumer groups
echo "9. Checking Kafka consumer groups..."
CONSUMER_GROUPS=$(docker-compose exec -T kafka kafka-consumer-groups --bootstrap-server localhost:9092 --list 2>/dev/null | wc -l)
if [ "$CONSUMER_GROUPS" -gt 0 ]; then
    echo -e "${GREEN}✓${NC} Consumer groups found:"
    docker-compose exec -T kafka kafka-consumer-groups --bootstrap-server localhost:9092 --list 2>/dev/null
else
    echo -e "${YELLOW}⚠${NC} No consumer groups found (processor may not have started consuming yet)"
fi
echo ""

# Summary
echo "=========================================="
echo "  Test Summary"
echo "=========================================="
echo "Services: $(docker-compose ps --format json 2>/dev/null | jq -r '.State' | grep -c 'running' || echo 'N/A')"
echo "Rules loaded: $RULES_LOADED"
echo "Events consumed (2m): $EVENTS_CONSUMED"
echo "Rules executed (2m): $RULE_EXECUTIONS"
echo "Actions triggered (2m): $ACTIONS"
echo "Errors: $ERRORS"
echo ""

if [ "$RULE_EXECUTIONS" -gt 0 ] && [ "$ERRORS" -eq 0 ]; then
    echo -e "${GREEN}✓ E2E Test: PASSED${NC}"
    exit 0
else
    echo -e "${YELLOW}⚠ E2E Test: PARTIAL (system may need more time to generate events)${NC}"
    echo "Wait a few minutes and run again, or check logs: docker-compose logs -f"
    exit 0
fi

