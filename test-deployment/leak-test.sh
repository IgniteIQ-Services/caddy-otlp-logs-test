#!/usr/bin/env bash
# leak-test.sh — swarm-level leak test for the OTLP log writer.
#
# Reproduces the report's scenario on a Docker swarm with the code of this
# checkout: steady request load through Caddy while the OTLP endpoint is up,
# then an export outage (endpoint scaled to 0), then the endpoint back. The
# writer's memory must stay bounded through the outage and come back down
# after it; the report showed it grow until the 256M limit killed the
# container.
#
# Usage:
#   ./leak-test.sh            run the test (needs a usable Docker)
#   ./leak-test.sh selftest   check the script itself, no Docker needed
#
# Exit codes: 0 = no leak, 1 = leak, 2 = could not run.
#
# It builds its own images (caddy-otlp-leak:test, mock-otlp-server-leak:test)
# and its own stack (otlpleaktest); it touches no other stack, image or
# volume, and it never prunes anything. It initializes a swarm only if there
# is none, and leaves it only if it initialized it.

set -eu

STACK_NAME="otlpleaktest"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="${SCRIPT_DIR}/docker-compose.leak-test.yml"
CADDYFILE="${SCRIPT_DIR}/Caddyfile"

OTLP_SERVICE="${STACK_NAME}_otlp-server"
CADDY_SERVICE="${STACK_NAME}_caddy"

# Tunables (all overridable from the environment).
FLAT_TIMEOUT="${FLAT_TIMEOUT:-360}"        # seconds waiting for a flat baseline
FLAT_WINDOW="${FLAT_WINDOW:-6}"            # consecutive samples that count as flat
FLAT_TOLERANCE_MIB="${FLAT_TOLERANCE_MIB:-8}"
OUTAGE_DURATION="${OUTAGE_DURATION:-300}"  # seconds with the endpoint scaled to 0
RECOVERY_WAIT="${RECOVERY_WAIT:-90}"       # seconds after the endpoint returns
SAMPLE_INTERVAL="${SAMPLE_INTERVAL:-10}"
OUTAGE_SAMPLE_INTERVAL="${OUTAGE_SAMPLE_INTERVAL:-15}"
LEAK_THRESHOLD_MIB="${LEAK_THRESHOLD_MIB:-64}"
CLEANUP_DEADLINE="${CLEANUP_DEADLINE:-120}" # seconds to tear the stack down

INITIALIZED_SWARM=0
CLEANING_UP=0

log() { printf '[leak-test] %s\n' "$*"; }
err() { printf '[leak-test] ERROR: %s\n' "$*" >&2; }

cannot_run() {
    err "$*"
    exit 2
}

# verdict <mem_flat_mib> <mem_outage_end_mib> <mem_final_mib> <threshold_mib>
# Prints the verdict line and returns 0 (no leak) or 1 (leak).
verdict() {
    local mem_flat="$1" mem_outage="$2" mem_final="$3" threshold="$4"
    local grew_outage grew_final
    grew_outage=$(awk -v a="$mem_outage" -v b="$mem_flat" 'BEGIN { printf "%.1f", a - b }')
    grew_final=$(awk -v a="$mem_final" -v b="$mem_flat" 'BEGIN { printf "%.1f", a - b }')
    if awk -v a="$mem_outage" -v f="$mem_flat" -v t="$threshold" 'BEGIN { exit !(a - f > t) }' \
        || awk -v a="$mem_final" -v f="$mem_flat" -v t="$threshold" 'BEGIN { exit !(a - f > t) }'; then
        printf 'LEAK: caddy memory grew beyond the threshold during the outage (flat=%.1f MiB, outage-end=%.1f MiB, final=%.1f MiB, threshold=%s MiB, growth-outage=%s MiB, growth-final=%s MiB)\n' \
            "$mem_flat" "$mem_outage" "$mem_final" "$threshold" "$grew_outage" "$grew_final"
        return 1
    fi
    printf 'NO-LEAK: caddy memory stayed bounded (flat=%.1f MiB, outage-end=%.1f MiB, final=%.1f MiB, threshold=%s MiB, growth-outage=%s MiB, growth-final=%s MiB)\n' \
        "$mem_flat" "$mem_outage" "$mem_final" "$threshold" "$grew_outage" "$grew_final"
    return 0
}

cleanup() {
    [ "$CLEANING_UP" -eq 1 ] && return
    CLEANING_UP=1
    log "cleanup: removing stack ${STACK_NAME} (deadline ${CLEANUP_DEADLINE}s)"
    docker stack rm "$STACK_NAME" >/dev/null 2>&1 || true
    local deadline=$((SECONDS + CLEANUP_DEADLINE))
    while [ "$SECONDS" -lt "$deadline" ]; do
        if ! docker stack ls --format '{{.Name}}' 2>/dev/null | grep -qx "$STACK_NAME"; then
            break
        fi
        sleep 3
    done
    if docker stack ls --format '{{.Name}}' 2>/dev/null | grep -qx "$STACK_NAME"; then
        err "stack ${STACK_NAME} did not disappear within ${CLEANUP_DEADLINE}s"
    fi
    if [ "$INITIALIZED_SWARM" -eq 1 ]; then
        log "cleanup: leaving the swarm this script initialized"
        docker swarm leave --force >/dev/null 2>&1 || true
    fi
}

# mem_of_service <service> — summed MiB of the running tasks of a service.
mem_of_service() {
    local service="$1" ids mem value unit total=0
    ids="$(docker ps -q --filter "label=com.docker.swarm.service.name=${service}")" || return 1
    [ -n "$ids" ] || { echo "0"; return 0; }
    # shellcheck disable=SC2086
    while IFS=$'\t' read -r _ mem; do
        value="${mem%% *}"
        unit="${mem#* }"
        case "$unit" in
            MiB|MiB/*) total="$(awk -v t="$total" -v v="$value" 'BEGIN { print t + v }')" ;;
            GiB|GiB/*) total="$(awk -v t="$total" -v v="$value" 'BEGIN { print t + v * 1024 }')" ;;
            KiB|KiB/*) total="$(awk -v t="$total" -v v="$value" 'BEGIN { print t + v / 1024 }')" ;;
            B)         total="$(awk -v t="$total" -v v="$value" 'BEGIN { print t + v / 1048576 }')" ;;
            *)         total="$(awk -v t="$total" -v v="$value" 'BEGIN { print t + v / 1048576 }')" ;;
        esac
    done <<EOF
$(docker stats --no-stream --format '{{.Name}}\t{{.MemUsage}}' $ids 2>/dev/null || true)
EOF
    awk -v t="$total" 'BEGIN { printf "%.1f", t }'
}

# wait_for_flat <label> — samples caddy memory until FLAT_WINDOW consecutive
# samples stay within FLAT_TOLERANCE_MIB of the first sample of the window.
# Sets FLAT_MEM on success; returns 1 on timeout.
wait_for_flat() {
    local label="$1" start="$SECONDS" baseline="" sample i within=0 line
    FLAT_MEM=""
    while [ $((SECONDS - start)) -lt "$FLAT_TIMEOUT" ]; do
        sample="$(mem_of_service "$CADDY_SERVICE")" || return 1
        line="$(date +%H:%M:%S) ${label} caddy=${sample}MiB"
        if [ -z "$baseline" ]; then
            baseline="$sample"; within=1
        elif awk -v s="$sample" -v b="$baseline" -v t="$FLAT_TOLERANCE_MIB" 'BEGIN { exit !(s - b > t) }'; then
            baseline="$sample"; within=1
        else
            within=$((within + 1))
        fi
        log "sample: ${line} (flat ${within}/${FLAT_WINDOW})"
        [ "$within" -ge "$FLAT_WINDOW" ] && { FLAT_MEM="$sample"; return 0; }
        sleep "$SAMPLE_INTERVAL"
    done
    return 1
}

selftest() {
    log "selftest: files"
    [ -f "$COMPOSE_FILE" ] || { err "missing $COMPOSE_FILE"; exit 2; }
    [ -f "$CADDYFILE" ] || { err "missing $CADDYFILE"; exit 2; }
    grep -q 'endpoint otlp-server:4317' "$CADDYFILE" \
        || { err "$CADDYFILE does not use endpoint otlp-server:4317"; exit 2; }
    grep -q 'MOCK_DISABLE_SCENARIOS=1' "$COMPOSE_FILE" \
        || { err "$COMPOSE_FILE must disable the mock's built-in scenarios"; exit 2; }
    log "selftest: verdict function"
    if verdict 100 100 100 64 > /dev/null; then
        log "selftest: flat memory -> NO-LEAK (exit 0) ok"
    else
        err "verdict of a flat run must be NO-LEAK"; exit 2
    fi
    if verdict 100 180 120 64 > /dev/null; then
        err "verdict of growth beyond the threshold must be LEAK"; exit 2
    else
        log "selftest: growth beyond threshold -> LEAK (exit 1) ok"
    fi
    if verdict 100 120 90 64 > /dev/null; then
        log "selftest: growth within threshold -> NO-LEAK (exit 0) ok"
    else
        err "verdict of growth within the threshold must be NO-LEAK"; exit 2
    fi
    log "selftest: ok"
    exit 0
}

if [ "${1:-}" = "selftest" ]; then
    # No Docker, no trap: the selftest only checks the script itself.
    selftest
fi

trap cleanup EXIT INT TERM

main() {
    log "checking Docker"
    command -v docker >/dev/null 2>&1 || cannot_run "docker is not installed"
    docker info >/dev/null 2>&1 || cannot_run "docker is not usable (docker info failed)"
    command -v awk >/dev/null 2>&1 || cannot_run "awk is not installed"

    if ! docker info --format '{{.Swarm.LocalNodeState}}' 2>/dev/null | grep -qx active; then
        log "no active swarm: initializing one (it will be left at the end)"
        docker swarm init >/dev/null 2>&1 || cannot_run "docker swarm init failed"
        INITIALIZED_SWARM=1
    fi

    if docker stack ls --format '{{.Name}}' 2>/dev/null | grep -qx "$STACK_NAME"; then
        cannot_run "a stack named ${STACK_NAME} already exists; refusing to touch it"
    fi

    log "deploying stack ${STACK_NAME} (builds the checkout's code)"
    docker stack deploy -c "$COMPOSE_FILE" "$STACK_NAME" >/dev/null \
        || cannot_run "docker stack deploy failed"

    log "waiting for the caddy tasks to run"
    deadline=$((SECONDS + 300))
    until [ "$(docker ps -q --filter "label=com.docker.swarm.service.name=${CADDY_SERVICE}" | wc -l)" -ge 1 ]; do
        [ "$SECONDS" -lt "$deadline" ] || cannot_run "caddy never came up"
        sleep 5
    done
    sleep 20 # let the replicas settle and the first exports happen

    log "phase 1/3: endpoint up — waiting for a flat memory baseline under load"
    if ! wait_for_flat "flat"; then
        cannot_run "caddy memory never became flat with the endpoint up"
    fi
    local mem_flat="$FLAT_MEM"

    log "phase 2/3: export outage — scaling ${OTLP_SERVICE} to 0 for ${OUTAGE_DURATION}s"
    docker service scale "${OTLP_SERVICE}=0" >/dev/null 2>&1 \
        || cannot_run "scaling ${OTLP_SERVICE} to 0 failed"
    local start="$SECONDS" mem_outage_end="$mem_flat" sample
    while [ $((SECONDS - start)) -lt "$OUTAGE_DURATION" ]; do
        sleep "$OUTAGE_SAMPLE_INTERVAL"
        sample="$(mem_of_service "$CADDY_SERVICE")" || sample="$mem_outage_end"
        mem_outage_end="$sample"
        log "sample: $(date +%H:%M:%S) outage caddy=${sample}MiB"
    done

    log "phase 3/3: endpoint back"
    docker service scale "${OTLP_SERVICE}=1" >/dev/null 2>&1 \
        || cannot_run "scaling ${OTLP_SERVICE} back to 1 failed"
    sleep "$RECOVERY_WAIT"
    local mem_final
    mem_final="$(mem_of_service "$CADDY_SERVICE")" || cannot_run "sampling caddy memory failed"

    local restarts
    restarts="$(docker service ps "$CADDY_SERVICE" --format '{{.CurrentState}}' 2>/dev/null | grep -c '^Running' || true)"

    local rc=0
    verdict "$mem_flat" "$mem_outage_end" "$mem_final" "$LEAK_THRESHOLD_MIB" || rc=$?
    printf 'LEAK-NUMBERS: memFlatMiB=%s memOutageEndMiB=%s memFinalMiB=%s thresholdMiB=%s runningTaskRows=%s\n' \
        "$mem_flat" "$mem_outage_end" "$mem_final" "$LEAK_THRESHOLD_MIB" "$restarts"
    exit "$rc"
}

main
