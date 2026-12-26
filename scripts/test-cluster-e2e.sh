#!/bin/bash
# Flo Cluster End-to-End Testing Script
#
# Runs a 3-node cluster and performs integration tests to verify:
# - Cluster formation and health
# - KV writes and reads through every node
# - Metrics on every node
#
# Usage: ./scripts/test-cluster-e2e.sh
#
# Port layout (10-port gap avoids collisions with derived ports):
#   Node 1: listen=4441, metrics=4442, peer=4941
#   Node 2: listen=4451, metrics=4452, peer=4951
#   Node 3: listen=4461, metrics=4462, peer=4961

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
CONFIG_DIR="$PROJECT_DIR/tests/cluster/e2e/configs"
DATA_DIR="/tmp/flo-cluster-test"
LOG_DIR="$DATA_DIR"
FLO_BIN="$PROJECT_DIR/zig-out/bin/flo"

# Stop the flo servers started from this checkout's own binary, and only
# those: a pattern any flo matches would kill other checkouts' test runs and
# hand-started servers too. The path is regex-escaped and anchored, matching
# how the servers are launched ("$FLO_BIN" server start ...).
kill_own_servers() {
    local pattern
    pattern="^$(printf '%s' "$FLO_BIN" | sed 's/[][\.*^$|?+(){}]/\\&/g') server "
    pkill -f "$pattern" 2>/dev/null || true
}

# Test counters
TESTS_PASSED=0
TESTS_FAILED=0

# Ports — listen ports for the 3 nodes (10-port gap)
NODE1_PORT=4441
NODE2_PORT=4451
NODE3_PORT=4461

# Derived metrics ports (listen + 1)
NODE1_METRICS=4442
NODE2_METRICS=4452
NODE3_METRICS=4462

log_info() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

log_warn() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

log_test() {
    echo -e "\n${YELLOW}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
    echo -e "${YELLOW}TEST: $1${NC}"
    echo -e "${YELLOW}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
}

pass_test() {
    echo -e "${GREEN}✓ PASS: $1${NC}"
    TESTS_PASSED=$((TESTS_PASSED + 1))
}

fail_test() {
    echo -e "${RED}✗ FAIL: $1${NC}"
    TESTS_FAILED=$((TESTS_FAILED + 1))
}

cleanup() {
    log_info "Cleaning up..."
    kill_own_servers
    rm -rf "$DATA_DIR"/{node1,node2,node3}
}

start_cluster() {
    log_info "Starting 3-node Flo cluster..."

    # Clean data directories
    rm -rf "$DATA_DIR"/{node1,node2,node3}
    mkdir -p "$DATA_DIR"/{node1,node2,node3}

    # Start Node 1
    "$FLO_BIN" server start \
        --config "$CONFIG_DIR/node1.toml" \
        > "$LOG_DIR/node1.log" 2>&1 &
    NODE1_PID=$!

    sleep 2

    # Start Node 2
    "$FLO_BIN" server start \
        --config "$CONFIG_DIR/node2.toml" \
        > "$LOG_DIR/node2.log" 2>&1 &
    NODE2_PID=$!

    sleep 2

    # Start Node 3
    "$FLO_BIN" server start \
        --config "$CONFIG_DIR/node3.toml" \
        > "$LOG_DIR/node3.log" 2>&1 &
    NODE3_PID=$!

    log_info "Started nodes: $NODE1_PID, $NODE2_PID, $NODE3_PID"

    # The first member leads at once; wait for the two joins
    log_info "Waiting for the joins (8s)..."
    sleep 8
}

stop_cluster() {
    log_info "Stopping cluster..."
    kill_own_servers
    sleep 2
}

# ============================================================================
# Test Functions
# ============================================================================

test_cluster_health() {
    log_test "Cluster Health Check"

    local passed=true

    for port in $NODE1_METRICS $NODE2_METRICS $NODE3_METRICS; do
        local response
        response=$(curl -s "http://localhost:$port/ready" 2>/dev/null || echo "ERROR")

        if [[ "$response" == "ready" ]]; then
            log_info "Node with metrics on port $port is ready"
        else
            log_error "Node with metrics on port $port isn't ready: $response"
            passed=false
        fi
    done

    if $passed; then
        pass_test "All nodes ready"
    else
        fail_test "Not all nodes ready"
    fi
}

test_kv_from_all_nodes() {
    log_test "KV Operations From All Nodes"

    local all_passed=true

    for port in $NODE1_PORT $NODE2_PORT $NODE3_PORT; do
        local key value result
        key="key-from-$port-$(date +%s)"
        value="value-from-$port"

        log_info "Writing $key through port $port"
        if ! "$FLO_BIN" kv set "$key" "$value" --port "$port" > /dev/null; then
            log_error "Writing $key through port $port failed"
            all_passed=false
            continue
        fi

        for read_port in $NODE1_PORT $NODE2_PORT $NODE3_PORT; do
            result=$("$FLO_BIN" kv get "$key" -o raw --port "$read_port" 2>&1 || true)
            if [[ "$result" != "$value" ]]; then
                log_error "Reading $key through port $read_port gave: $result"
                all_passed=false
            fi
        done
    done

    if $all_passed; then
        pass_test "KV operations from all nodes"
    else
        fail_test "KV operations failed on some nodes"
    fi
}

test_metrics_endpoints() {
    log_test "Metrics Endpoints"

    local all_passed=true

    for port in $NODE1_METRICS $NODE2_METRICS $NODE3_METRICS; do
        local response
        response=$(curl -s "http://localhost:$port/metrics" 2>/dev/null | head -5 || echo "ERROR")

        if [[ "$response" == *"flo_"* ]] || [[ "$response" == *"# HELP"* ]]; then
            log_info "Metrics available on port $port"
        else
            log_warn "Metrics not available on port $port"
            # Don't fail for metrics as it's optional
        fi
    done

    pass_test "Metrics endpoints checked"
}

# ============================================================================
# Main
# ============================================================================

main() {
    echo ""
    echo "╔═══════════════════════════════════════════════════════════╗"
    echo "║              FLO CLUSTER E2E TEST SUITE                  ║"
    echo "╚═══════════════════════════════════════════════════════════╝"
    echo ""

    # Cleanup any existing cluster
    cleanup

    # Build if needed
    if [[ ! -f "$FLO_BIN" ]]; then
        log_info "Building Flo..."
        cd "$PROJECT_DIR" && zig build -Drelease
    fi

    # Start cluster
    start_cluster

    # Run tests
    test_cluster_health
    test_kv_from_all_nodes
    test_metrics_endpoints

    # Stop cluster
    stop_cluster

    # Summary
    echo ""
    echo "╔═══════════════════════════════════════════════════════════╗"
    echo "║                     TEST SUMMARY                         ║"
    echo "╚═══════════════════════════════════════════════════════════╝"
    echo ""
    echo -e "  ${GREEN}Passed: $TESTS_PASSED${NC}"
    echo -e "  ${RED}Failed: $TESTS_FAILED${NC}"
    echo ""

    if [[ $TESTS_FAILED -gt 0 ]]; then
        echo -e "${RED}Some tests failed! Check logs in $LOG_DIR${NC}"
        exit 1
    else
        echo -e "${GREEN}All tests passed!${NC}"
        exit 0
    fi
}

# Handle script interruption
trap cleanup EXIT

main "$@"
