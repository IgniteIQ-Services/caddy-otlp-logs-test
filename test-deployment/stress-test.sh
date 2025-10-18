#!/bin/bash
set -e

# Stress test script for Caddy OTLP writer memory leak testing
# This script generates high load and monitors for memory leaks

CADDY_URL="${CADDY_URL:-http://localhost:8080}"
DURATION="${DURATION:-300}"  # 5 minutes default
CONCURRENT="${CONCURRENT:-50}"
RPS="${RPS:-100}"

echo "================================"
echo "Caddy OTLP Stress Test"
echo "================================"
echo "Target: $CADDY_URL"
echo "Duration: ${DURATION}s"
echo "Concurrent connections: $CONCURRENT"
echo "Target RPS: $RPS"
echo "================================"

# Check if tools are available
command -v curl >/dev/null 2>&1 || { echo "curl is required but not installed. Aborting." >&2; exit 1; }

# Function to make requests
make_requests() {
    local endpoint=$1
    local duration=$2
    local concurrent=$3

    local count=0
    local errors=0
    local start_time=$(date +%s)
    local end_time=$((start_time + duration))

    echo "Starting requests to $endpoint for ${duration}s with $concurrent concurrent connections..."

    while [ $(date +%s) -lt $end_time ]; do
        # Launch concurrent requests
        for ((i=0; i<concurrent; i++)); do
            {
                response=$(curl -s -o /dev/null -w "%{http_code}" -m 2 "$CADDY_URL$endpoint" 2>/dev/null || echo "000")
                if [ "$response" = "200" ]; then
                    ((count++))
                else
                    ((errors++))
                fi
            } &
        done

        # Wait for batch to complete
        wait

        # Rate limiting
        sleep 0.5

        # Print progress every 10 seconds
        current_time=$(date +%s)
        elapsed=$((current_time - start_time))
        if [ $((elapsed % 10)) -eq 0 ] && [ $elapsed -gt 0 ]; then
            rps=$((count / elapsed))
            echo "  Progress: ${elapsed}s elapsed | Requests: $count | Errors: $errors | RPS: $rps"
        fi
    done

    local total_time=$(($(date +%s) - start_time))
    local avg_rps=$((count / total_time))
    echo "  Completed: $count requests in ${total_time}s (${avg_rps} RPS, $errors errors)"
}

# Function to generate various payload types
stress_with_variety() {
    echo ""
    echo "Phase 1: Variety stress test (${DURATION}s)"
    echo "-------------------------------------------"

    local phase_duration=$((DURATION / 3))
    local start_time=$(date +%s)
    local end_time=$((start_time + phase_duration))

    while [ $(date +%s) -lt $end_time ]; do
        # Mix of different endpoints
        curl -s "$CADDY_URL/test/simple" >/dev/null 2>&1 &
        curl -s "$CADDY_URL/test/$(date +%s%N)" >/dev/null 2>&1 &
        curl -s "$CADDY_URL/health" >/dev/null 2>&1 &
        curl -s "$CADDY_URL/slow" >/dev/null 2>&1 &
        curl -s -X POST -d "test data" "$CADDY_URL/test/post" >/dev/null 2>&1 &

        # Wait for batch
        wait
        sleep 0.01
    done

    echo "  Phase 1 complete"
}

# Main stress test execution
echo ""
echo "Starting stress test phases..."
echo ""

# Phase 1: Warm-up (10% of duration)
warmup_duration=$((DURATION / 10))
echo "Phase 1: Warm-up (${warmup_duration}s)"
make_requests "/health" $warmup_duration 10

# Phase 2: Normal load (30% of duration)
normal_duration=$((DURATION * 3 / 10))
echo ""
echo "Phase 2: Normal load (${normal_duration}s)"
make_requests "/test/normal" $normal_duration $((CONCURRENT / 2))

# Phase 3: High load (30% of duration)
high_duration=$((DURATION * 3 / 10))
echo ""
echo "Phase 3: High load (${high_duration}s)"
make_requests "/test/high" $high_duration $CONCURRENT

# Phase 4: Burst traffic (30% of duration)
burst_duration=$((DURATION * 3 / 10))
echo ""
echo "Phase 4: Burst traffic (${burst_duration}s)"
{
    local cycles=$((burst_duration / 10))
    for ((i=1; i<=cycles; i++)); do
        echo "  Burst cycle $i/$cycles"
        # 5 seconds of high load
        make_requests "/test/burst" 5 $((CONCURRENT * 2))
        # 5 seconds of low load
        sleep 5
    done
}

echo ""
echo "================================"
echo "Stress test completed!"
echo "================================"
echo ""
echo "Next steps:"
echo "1. Check memory usage: ./monitor-memory.sh"
echo "2. Check OTLP server stats: docker service logs otlp-test_otlp-server"
echo "3. Check Caddy logs: docker service logs otlp-test_caddy"
echo "4. Verify no goroutine leaks"
