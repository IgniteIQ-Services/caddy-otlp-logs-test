#!/bin/bash
set -e

# Memory leak monitoring script
# Collects memory metrics from Docker Swarm services

STACK_NAME="${STACK_NAME:-otlp-test}"
INTERVAL="${INTERVAL:-5}"
DURATION="${DURATION:-300}"
OUTPUT_FILE="${OUTPUT_FILE:-memory-metrics.csv}"

echo "================================"
echo "Memory Leak Monitor"
echo "================================"
echo "Stack: $STACK_NAME"
echo "Interval: ${INTERVAL}s"
echo "Duration: ${DURATION}s"
echo "Output: $OUTPUT_FILE"
echo "================================"
echo ""

# Check if Docker is running
if ! docker info >/dev/null 2>&1; then
    echo "Error: Docker is not running"
    exit 1
fi

# Check if stack exists
if ! docker stack services "$STACK_NAME" >/dev/null 2>&1; then
    echo "Error: Stack '$STACK_NAME' not found"
    echo "Available stacks:"
    docker stack ls
    exit 1
fi

# Initialize CSV file
echo "timestamp,service,task_id,memory_usage_mb,memory_limit_mb,cpu_percent,goroutines,file_descriptors" > "$OUTPUT_FILE"

# Function to get container stats
get_container_stats() {
    local container_id=$1
    local service=$2
    local timestamp=$3

    # Get memory stats
    local stats=$(docker stats "$container_id" --no-stream --format "{{.MemUsage}},{{.CPUPerc}}" 2>/dev/null || echo "0B / 0B,0.00%")
    local mem_usage=$(echo "$stats" | cut -d',' -f1 | awk '{print $1}')
    local mem_limit=$(echo "$stats" | cut -d',' -f1 | awk '{print $3}')
    local cpu=$(echo "$stats" | cut -d',' -f2 | tr -d '%')

    # Convert memory to MB
    local mem_usage_mb=$(echo "$mem_usage" | sed 's/GiB/*1024/; s/MiB//; s/KiB/\/1024/; s/B/\/1024\/1024/' | bc 2>/dev/null || echo "0")
    local mem_limit_mb=$(echo "$mem_limit" | sed 's/GiB/*1024/; s/MiB//; s/KiB/\/1024/; s/B/\/1024\/1024/' | bc 2>/dev/null || echo "0")

    # Try to get goroutine count (for Caddy services with /metrics endpoint)
    local goroutines=0
    local fds=0

    if [[ "$service" == *"caddy"* ]]; then
        # Get metrics from Caddy admin API
        goroutines=$(docker exec "$container_id" sh -c 'curl -s http://localhost:2019/metrics 2>/dev/null | grep "^go_goroutines " | awk "{print \$2}"' 2>/dev/null || echo "0")

        # Get file descriptor count
        fds=$(docker exec "$container_id" sh -c 'ls /proc/self/fd 2>/dev/null | wc -l' 2>/dev/null || echo "0")
    fi

    # Write to CSV
    echo "$timestamp,$service,$container_id,$mem_usage_mb,$mem_limit_mb,$cpu,$goroutines,$fds" >> "$OUTPUT_FILE"
}

# Function to print summary
print_summary() {
    echo ""
    echo "================================"
    echo "Memory Monitoring Summary"
    echo "================================"

    # Calculate averages and detect leaks
    for service in $(docker stack services "$STACK_NAME" --format "{{.Name}}"); do
        echo ""
        echo "Service: $service"
        echo "---"

        # Get stats for this service
        local avg_mem=$(awk -F',' -v svc="$service" '$2 == svc {sum+=$4; count++} END {if(count>0) print sum/count; else print 0}' "$OUTPUT_FILE")
        local max_mem=$(awk -F',' -v svc="$service" '$2 == svc {if($4>max) max=$4} END {print max+0}' "$OUTPUT_FILE")
        local avg_cpu=$(awk -F',' -v svc="$service" '$2 == svc {sum+=$6; count++} END {if(count>0) print sum/count; else print 0}' "$OUTPUT_FILE")
        local max_goroutines=$(awk -F',' -v svc="$service" '$2 == svc {if($7>max) max=$7} END {print max+0}' "$OUTPUT_FILE")
        local max_fds=$(awk -F',' -v svc="$service" '$2 == svc {if($8>max) max=$8} END {print max+0}' "$OUTPUT_FILE")

        # Check for memory growth (leak indicator)
        local first_mem=$(awk -F',' -v svc="$service" '$2 == svc {print $4; exit}' "$OUTPUT_FILE")
        local last_mem=$(awk -F',' -v svc="$service" '$2 == svc {mem=$4} END {print mem}' "$OUTPUT_FILE")
        local mem_growth=$(echo "scale=2; $last_mem - $first_mem" | bc 2>/dev/null || echo "0")
        local mem_growth_pct=$(echo "scale=2; ($mem_growth / $first_mem) * 100" | bc 2>/dev/null || echo "0")

        printf "  Average Memory: %.2f MB\n" "$avg_mem"
        printf "  Peak Memory: %.2f MB\n" "$max_mem"
        printf "  Average CPU: %.2f%%\n" "$avg_cpu"
        printf "  Memory Growth: %.2f MB (%.2f%%)\n" "$mem_growth" "$mem_growth_pct"

        if [[ "$max_goroutines" != "0" ]]; then
            printf "  Max Goroutines: %d\n" "$max_goroutines"
        fi

        if [[ "$max_fds" != "0" ]]; then
            printf "  Max FDs: %d\n" "$max_fds"
        fi

        # Leak detection
        if (( $(echo "$mem_growth_pct > 50" | bc -l 2>/dev/null || echo 0) )); then
            echo "  ⚠️  WARNING: Possible memory leak detected (>50% growth)"
        elif (( $(echo "$mem_growth_pct > 20" | bc -l 2>/dev/null || echo 0) )); then
            echo "  ⚠️  CAUTION: Moderate memory growth detected (>20%)"
        else
            echo "  ✅ Memory stable (growth <20%)"
        fi
    done

    echo ""
    echo "================================"
    echo "Full metrics saved to: $OUTPUT_FILE"
    echo "================================"
}

# Trap to ensure summary is printed on exit
trap print_summary EXIT INT TERM

# Main monitoring loop
echo "Starting monitoring... (Press Ctrl+C to stop)"
echo ""

start_time=$(date +%s)
end_time=$((start_time + DURATION))
sample_count=0

while [ $(date +%s) -lt $end_time ]; do
    timestamp=$(date +%Y-%m-%d\ %H:%M:%S)
    sample_count=$((sample_count + 1))

    # Get all containers for this stack
    for service in $(docker stack services "$STACK_NAME" --format "{{.Name}}"); do
        # Get all tasks/containers for this service
        for task in $(docker service ps "$service" --filter "desired-state=running" --format "{{.ID}}" 2>/dev/null); do
            # Get container ID from task
            container=$(docker inspect --format '{{.Status.ContainerStatus.ContainerID}}' "$task" 2>/dev/null | cut -c1-12)

            if [ -n "$container" ]; then
                get_container_stats "$container" "$service" "$timestamp" &
            fi
        done
    done

    # Wait for all background jobs
    wait

    # Progress indicator
    elapsed=$(($(date +%s) - start_time))
    remaining=$((DURATION - elapsed))
    printf "\r[Sample %d] Elapsed: %ds | Remaining: %ds" "$sample_count" "$elapsed" "$remaining"

    # Wait for next interval
    sleep "$INTERVAL"
done

echo ""
echo "Monitoring complete!"
