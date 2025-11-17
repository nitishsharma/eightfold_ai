#!/bin/bash
# Quick script to verify Kafka events are reaching the processor service

echo "=========================================="
echo "  Kafka Event Verification"
echo "=========================================="
echo ""

# Check 1: Consumer Groups
echo "1. Consumer Groups:"
CONSUMER_GROUPS=$(docker-compose exec -T kafka kafka-consumer-groups --bootstrap-server localhost:9092 --list 2>/dev/null | grep rule_engine)
if [ -n "$CONSUMER_GROUPS" ]; then
    echo -e "\033[0;32m✓\033[0m Consumer groups exist:"
    echo "$CONSUMER_GROUPS"
else
    echo -e "\033[0;31m✗\033[0m No consumer groups found"
fi
echo ""

# Check 2: Consumer Lag
echo "2. Consumer Lag (LAG=0 means all messages consumed):"
LAG_INFO=$(docker-compose exec -T kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --all-groups 2>/dev/null | grep rule_engine)
if [ -n "$LAG_INFO" ]; then
    echo "$LAG_INFO" | awk '{printf "  %s: LAG=%s (Offset: %s/%s)\n", $2, $6, $4, $5}'
    TOTAL_LAG=$(echo "$LAG_INFO" | awk '{sum+=$6} END {print sum}')
    if [ "$TOTAL_LAG" -eq 0 ]; then
        echo -e "\033[0;32m✓\033[0m All messages are being consumed (LAG=0)"
    elif [ "$TOTAL_LAG" -lt 10 ]; then
        echo -e "\033[1;33m⚠\033[0m Small lag: $TOTAL_LAG messages (normal)"
    else
        echo -e "\033[0;31m✗\033[0m High lag: $TOTAL_LAG messages (processor may be slow)"
    fi
else
    echo -e "\033[0;31m✗\033[0m Cannot get lag information"
fi
echo ""

# Check 3: Rule Executions (indicates events processed)
echo "3. Rule Executions (last 2 minutes):"
RULE_EXECUTIONS=$(docker-compose logs processor --since 2m 2>/dev/null | grep "executed successfully" | wc -l)
if [ "$RULE_EXECUTIONS" -gt 0 ]; then
    echo -e "\033[0;32m✓\033[0m Rules executed: $RULE_EXECUTIONS"
    echo "  Recent executions:"
    docker-compose logs processor --since 2m 2>/dev/null | grep "executed successfully" | tail -3 | sed 's/^/    /'
else
    echo -e "\033[1;33m⚠\033[0m No rule executions in last 2 minutes"
fi
echo ""

# Check 4: Actions Triggered
echo "4. Actions Triggered (last 2 minutes):"
ACTIONS=$(docker-compose logs processor --since 2m 2>/dev/null | grep "MOCK" | wc -l)
if [ "$ACTIONS" -gt 0 ]; then
    echo -e "\033[0;32m✓\033[0m Actions triggered: $ACTIONS"
else
    echo -e "\033[1;33m⚠\033[0m No actions triggered"
fi
echo ""

# Check 5: Processor Status
echo "5. Processor Status:"
if docker-compose ps processor | grep -q "Up"; then
    echo -e "\033[0;32m✓\033[0m Processor is running"
else
    echo -e "\033[0;31m✗\033[0m Processor is not running"
fi
echo ""

# Summary
echo "=========================================="
echo "  Summary"
echo "=========================================="
if [ -n "$CONSUMER_GROUPS" ] && [ "$RULE_EXECUTIONS" -gt 0 ]; then
    echo -e "\033[0;32m✓ Events ARE reaching your service\033[0m"
    echo "  - Consumer groups active"
    echo "  - Rules executing: $RULE_EXECUTIONS"
    echo "  - Actions triggered: $ACTIONS"
else
    echo -e "\033[1;33m⚠ Events may not be reaching your service\033[0m"
    echo "  Check processor logs: docker-compose logs processor"
fi
echo ""

