#!/bin/bash
set -e

# Aggressive crash test - tries to break the OTLP logger
# Large payloads, extreme concurrency, rapid cycling

CADDY_URL="${CADDY_URL:-http://localhost:8080}"
DURATION="${DURATION:-180}"

echo "========================================"
echo "AGGRESSIVE CRASH TEST"
echo "========================================"
echo "Target: $CADDY_URL"
echo "Duration: ${DURATION}s"
echo "Goal: Try to crash/leak memory in Caddy"
echo "========================================"
echo ""

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

log_test() {
    echo -e "${YELLOW}[TEST]${NC} $1"
}

log_attack() {
    echo -e "${RED}[ATTACK]${NC} $1"
}

log_result() {
    echo -e "${GREEN}[RESULT]${NC} $1"
}

# Generate large payload
generate_large_payload() {
    local size=$1
    python3 -c "import json; print(json.dumps({'data': 'X' * $size, 'nested': {'level1': {'level2': {'level3': 'deep' * 100}}}}))"
}

# Attack 1: Memory bomb - huge payloads
attack_huge_payloads() {
    log_attack "Attack 1: Sending huge payloads (10KB-1MB each)"

    for i in {1..100}; do
        {
            # Vary payload sizes to stress different code paths
            local size=$((RANDOM % 1000000 + 10000))
            curl -s -X POST \
                -H "Content-Type: application/json" \
                -d "{\"huge_data\": \"$(head -c $size </dev/urandom | base64 | tr -d '\n')\"}" \
                "$CADDY_URL/test/huge" >/dev/null 2>&1 &
        }

        # Don't wait - fire as fast as possible
        if [ $((i % 10)) -eq 0 ]; then
            echo -n "."
        fi
    done
    wait
    echo ""
    log_result "Sent 100 huge payloads"
}

# Attack 2: Rapid fire - overwhelming request rate
attack_rapid_fire() {
    log_attack "Attack 2: Rapid fire (1000 req/sec for 10s)"

    local end_time=$(($(date +%s) + 10))
    local count=0

    while [ $(date +%s) -lt $end_time ]; do
        for i in {1..100}; do
            curl -s "$CADDY_URL/test/rapid-$RANDOM" >/dev/null 2>&1 &
            ((count++))
        done
        sleep 0.1
    done
    wait

    log_result "Fired $count requests in 10 seconds"
}

# Attack 3: Connection exhaustion
attack_connection_flood() {
    log_attack "Attack 3: Connection flood (500 concurrent connections)"

    for i in {1..500}; do
        {
            # Hold connections open briefly
            curl -s --max-time 5 "$CADDY_URL/slow" >/dev/null 2>&1
        } &
    done

    sleep 2
    log_result "500 concurrent connections opened"
    wait
}

# Attack 4: Nested JSON bomb
attack_json_bomb() {
    log_attack "Attack 4: Deeply nested JSON (1000 levels deep)"

    # Create deeply nested JSON
    local json="{"
    for i in {1..1000}; do
        json="${json}\"level$i\":{"
    done
    json="${json}\"value\":\"bomb\""
    for i in {1..1000}; do
        json="${json}}"
    done

    for i in {1..50}; do
        {
            curl -s -X POST \
                -H "Content-Type: application/json" \
                -d "$json" \
                "$CADDY_URL/test/nested" >/dev/null 2>&1
        } &
    done
    wait

    log_result "Sent 50 deeply nested JSON payloads"
}

# Attack 5: Binary data
attack_binary_data() {
    log_attack "Attack 5: Binary data flood (non-UTF8)"

    for i in {1..100}; do
        {
            # Random binary data that may break JSON parsing
            head -c 100000 </dev/urandom | curl -s -X POST \
                -H "Content-Type: application/octet-stream" \
                --data-binary @- \
                "$CADDY_URL/test/binary" >/dev/null 2>&1
        } &

        if [ $((i % 10)) -eq 0 ]; then
            echo -n "."
        fi
    done
    wait
    echo ""
    log_result "Sent 100 binary payloads"
}

# Attack 6: Slow loris - slow requests
attack_slow_loris() {
    log_attack "Attack 6: Slow loris attack (slow request bodies)"

    for i in {1..50}; do
        {
            # Send data very slowly
            (
                echo -n "POST /test/slow-post HTTP/1.1\r\n"
                echo -n "Host: localhost\r\n"
                echo -n "Content-Length: 1000000\r\n"
                echo -n "\r\n"
                # Send body slowly
                for j in {1..100}; do
                    echo -n "XXXXXXXXXX"
                    sleep 0.1
                done
            ) | nc -w 15 localhost 8080 >/dev/null 2>&1
        } &
    done

    log_result "Started 50 slow requests"
    sleep 5
    pkill -f "nc -w 15" 2>/dev/null || true
}

# Attack 7: Rapid cycling - simulate continuous rolling updates
attack_rapid_cycling() {
    log_attack "Attack 7: Rapid request cycling (stress WAL/batching)"

    local end_time=$(($(date +%s) + 20))

    while [ $(date +%s) -lt $end_time ]; do
        # Burst of 100 requests
        for i in {1..100}; do
            curl -s "$CADDY_URL/test/cycle-$RANDOM" >/dev/null 2>&1 &
        done
        wait

        # Brief pause
        sleep 0.5
        echo -n "."
    done
    echo ""

    log_result "Completed cycling attack"
}

# Attack 8: Memory leak trigger - specific patterns known to leak
attack_leak_patterns() {
    log_attack "Attack 8: Memory leak trigger patterns"

    # Pattern 1: Many small requests (goroutine leak test)
    log_test "  - Testing goroutine accumulation"
    for i in {1..1000}; do
        curl -s "$CADDY_URL/health" >/dev/null 2>&1 &
    done
    wait

    # Pattern 2: Failed requests (error path leak test)
    log_test "  - Testing error path leaks"
    for i in {1..100}; do
        curl -s "$CADDY_URL/nonexistent-$i" >/dev/null 2>&1 &
    done
    wait

    # Pattern 3: Large headers (header processing leak)
    log_test "  - Testing large header handling"
    for i in {1..50}; do
        {
            local huge_header=$(head -c 8000 </dev/urandom | base64 | tr -d '\n')
            curl -s -H "X-Large-Header: $huge_header" "$CADDY_URL/test/headers" >/dev/null 2>&1
        } &
    done
    wait

    log_result "Completed leak pattern tests"
}

# Attack 9: Connection reset flood
attack_connection_resets() {
    log_attack "Attack 9: Connection reset flood"

    for i in {1..200}; do
        {
            # Connect and immediately close
            timeout 0.1 curl -s "$CADDY_URL/test/reset" >/dev/null 2>&1 || true
        } &
    done
    wait

    log_result "Sent 200 connection resets"
}

# Attack 10: Mixed attack - everything at once
attack_mixed_chaos() {
    log_attack "Attack 10: CHAOS MODE - All attacks simultaneously"

    # Run all attacks in parallel for maximum stress
    attack_huge_payloads &
    attack_rapid_fire &
    attack_json_bomb &
    attack_binary_data &
    attack_leak_patterns &

    wait

    log_result "Chaos mode complete"
}

# Main test sequence
main() {
    local start_time=$(date +%s)

    echo "Starting aggressive crash test..."
    echo ""

    # Phase 1: Individual attacks (first 2 minutes)
    log_test "Phase 1: Individual attacks"
    attack_huge_payloads
    sleep 2

    attack_rapid_fire
    sleep 2

    attack_connection_flood
    sleep 2

    attack_json_bomb
    sleep 2

    attack_binary_data
    sleep 2

    attack_slow_loris
    sleep 2

    attack_rapid_cycling
    sleep 2

    attack_leak_patterns
    sleep 2

    attack_connection_resets
    sleep 2

    # Phase 2: Combined attacks (final minute)
    log_test "Phase 2: Combined chaos"
    attack_mixed_chaos

    local end_time=$(date +%s)
    local duration=$((end_time - start_time))

    echo ""
    echo "========================================"
    echo "CRASH TEST COMPLETE"
    echo "========================================"
    echo "Duration: ${duration}s"
    echo ""
    echo "Check these for issues:"
    echo "1. Memory growth: docker stats --no-stream | grep caddy"
    echo "2. Goroutines: curl http://localhost:2019/metrics | grep go_goroutines"
    echo "3. File descriptors: docker exec <container> ls /proc/self/fd | wc -l"
    echo "4. Service status: docker service ps otlp-test_caddy"
    echo "5. Error logs: docker service logs otlp-test_caddy --tail 100"
    echo ""

    # Quick health check
    if curl -sf "$CADDY_URL/health" >/dev/null 2>&1; then
        log_result "✅ Caddy survived the crash test!"
    else
        log_attack "💥 Caddy may have crashed!"
        exit 1
    fi
}

main
