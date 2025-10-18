#!/bin/bash
set -e

# Master deployment and testing script
# Automates the entire process: init swarm, build, deploy, stress test, monitor

STACK_NAME="otlp-test"
TEST_DURATION="${TEST_DURATION:-300}"  # 5 minutes
MONITOR_INTERVAL="${MONITOR_INTERVAL:-5}"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

log_info() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

log_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

log_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Cleanup function
cleanup() {
    if [ "$1" != "skip" ]; then
        log_info "Cleaning up..."
        docker stack rm "$STACK_NAME" 2>/dev/null || true
        sleep 5
    fi
}

# Trap to cleanup on exit
trap 'cleanup' EXIT INT TERM

echo "========================================"
echo "Caddy OTLP Memory Leak Test - Full Suite"
echo "========================================"
echo "Stack Name: $STACK_NAME"
echo "Test Duration: ${TEST_DURATION}s"
echo "Monitor Interval: ${MONITOR_INTERVAL}s"
echo "========================================"
echo ""

# Step 1: Check Docker
log_info "Step 1: Checking Docker..."
if ! docker info >/dev/null 2>&1; then
    log_error "Docker is not running"
    exit 1
fi
log_success "Docker is running"

# Step 2: Initialize or verify Swarm
log_info "Step 2: Checking Docker Swarm..."
if ! docker node ls >/dev/null 2>&1; then
    log_warning "Swarm not initialized. Initializing..."
    docker swarm init --advertise-addr 127.0.0.1 || {
        log_error "Failed to initialize swarm"
        exit 1
    }
    log_success "Swarm initialized"
else
    log_success "Swarm already initialized"
fi

# Show swarm info
docker node ls

# Step 3: Build images
log_info "Step 3: Building Docker images..."

# Build mock OTLP server
log_info "Building mock OTLP server..."
cd mock-otlp-server
docker build -t mock-otlp-server:test . || {
    log_error "Failed to build mock OTLP server"
    exit 1
}
cd ..
log_success "Mock OTLP server built"

# Build Caddy with OTLP writer
log_info "Building Caddy with OTLP writer... (this may take a few minutes)"
docker build -t caddy-otlp:test -f Dockerfile .. || {
    log_error "Failed to build Caddy image"
    exit 1
}
log_success "Caddy image built"

# Step 4: Remove existing stack if present
log_info "Step 4: Removing existing stack (if any)..."
docker stack rm "$STACK_NAME" 2>/dev/null || true
sleep 10  # Wait for cleanup
log_success "Stack cleaned up"

# Step 5: Deploy stack
log_info "Step 5: Deploying stack '$STACK_NAME'..."
docker stack deploy -c docker-compose.yml "$STACK_NAME" || {
    log_error "Failed to deploy stack"
    exit 1
}
log_success "Stack deployed"

# Wait for services to be ready
log_info "Waiting for services to become healthy..."
sleep 15

# Check service status
log_info "Service status:"
docker stack services "$STACK_NAME"

# Wait for all replicas to be running
log_info "Waiting for all replicas to be running (max 60s)..."
timeout=60
elapsed=0
while [ $elapsed -lt $timeout ]; do
    ready=$(docker stack services "$STACK_NAME" --format "{{.Replicas}}" | grep -c "5/5" || echo 0)
    if [ "$ready" -ge 1 ]; then
        log_success "Caddy replicas are ready"
        break
    fi
    sleep 2
    elapsed=$((elapsed + 2))
    echo -n "."
done
echo ""

if [ $elapsed -ge $timeout ]; then
    log_warning "Timeout waiting for replicas. Proceeding anyway..."
fi

# Additional wait for initialization
sleep 10

# Step 6: Verify connectivity
log_info "Step 6: Verifying connectivity..."
if curl -sf http://localhost:8080/health >/dev/null; then
    log_success "Caddy is responding"
else
    log_error "Caddy is not responding on http://localhost:8080/health"
    log_info "Service logs:"
    docker service logs "${STACK_NAME}_caddy" --tail 50
    exit 1
fi

# Step 7: Start memory monitoring in background
log_info "Step 7: Starting memory monitoring..."
./monitor-memory.sh &
MONITOR_PID=$!
log_success "Memory monitoring started (PID: $MONITOR_PID)"

# Give monitoring time to collect baseline
sleep 5

# Step 8: Run stress tests
log_info "Step 8: Running stress tests..."
log_info "This will run for ${TEST_DURATION} seconds..."
echo ""

DURATION=$TEST_DURATION CONCURRENT=50 ./stress-test.sh || {
    log_warning "Stress test completed with errors"
}

log_success "Stress tests completed"

# Step 9: Wait for monitoring to finish
log_info "Step 9: Waiting for memory monitoring to complete..."
wait $MONITOR_PID 2>/dev/null || true
log_success "Memory monitoring completed"

# Step 10: Collect final stats
echo ""
log_info "Step 10: Collecting final statistics..."
echo ""

# OTLP server logs
log_info "OTLP Server Statistics:"
docker service logs "${STACK_NAME}_otlp-server" --tail 20 | grep -E "\[STATS\]|\[TEST\]" || echo "No stats available"

echo ""

# Caddy service status
log_info "Caddy Service Status:"
docker service ps "${STACK_NAME}_caddy" --no-trunc

echo ""

# Check for any service failures or restarts
log_info "Checking for service failures/restarts..."
failures=$(docker service ps "${STACK_NAME}_caddy" --filter "desired-state=shutdown" --format "{{.Error}}" | grep -v "^$" | wc -l)
if [ "$failures" -gt 0 ]; then
    log_warning "Found $failures failed task(s)"
    docker service ps "${STACK_NAME}_caddy" --filter "desired-state=shutdown" --no-trunc
else
    log_success "No service failures detected"
fi

echo ""

# Check WAL files
log_info "Checking WAL file sizes..."
for container in $(docker ps --filter "name=${STACK_NAME}_caddy" --format "{{.ID}}"); do
    wal_size=$(docker exec "$container" sh -c 'du -h /tmp/caddy-otlp-wal 2>/dev/null || echo "0K"' | awk '{print $1}')
    echo "  Container $container: WAL size = $wal_size"
done

echo ""

# Step 11: Generate report
log_info "Step 11: Generating test report..."
echo ""
echo "========================================"
echo "TEST REPORT"
echo "========================================"
echo "Duration: ${TEST_DURATION}s"
echo "Stack: $STACK_NAME"
echo "Caddy Replicas: 5"
echo ""

# Parse memory metrics if available
if [ -f "memory-metrics.csv" ]; then
    log_success "Memory metrics collected: memory-metrics.csv"
    echo ""
    echo "Memory Analysis:"
    echo "---"

    # Show final memory usage
    tail -6 memory-metrics.csv | column -t -s','

    echo ""
    log_info "For detailed analysis, review memory-metrics.csv"
else
    log_warning "Memory metrics file not found"
fi

echo ""
echo "========================================"
echo "MANUAL VERIFICATION STEPS"
echo "========================================"
echo ""
echo "1. Review memory metrics:"
echo "   cat memory-metrics.csv"
echo ""
echo "2. Check for goroutine leaks:"
echo "   for container in \$(docker ps --filter 'name=${STACK_NAME}_caddy' --format '{{.ID}}'); do"
echo "     echo \"Container \$container:\""
echo "     docker exec \$container curl -s http://localhost:2019/metrics | grep go_goroutines"
echo "   done"
echo ""
echo "3. Check Caddy logs for errors:"
echo "   docker service logs ${STACK_NAME}_caddy"
echo ""
echo "4. Inspect OTLP server stats:"
echo "   docker service logs ${STACK_NAME}_otlp-server | grep STATS"
echo ""
echo "5. To re-run stress tests:"
echo "   DURATION=600 ./stress-test.sh"
echo ""
echo "6. To cleanup:"
echo "   docker stack rm $STACK_NAME"
echo ""
echo "========================================"

# Ask if user wants to keep the stack running
echo ""
read -p "Keep stack running for manual inspection? (y/N): " -n 1 -r
echo ""
if [[ $REPLY =~ ^[Yy]$ ]]; then
    log_info "Stack will remain running. Clean up with: docker stack rm $STACK_NAME"
    trap - EXIT  # Disable cleanup trap
else
    log_info "Cleaning up stack..."
    cleanup skip
    log_success "Stack removed"
fi

echo ""
log_success "Test suite complete!"
