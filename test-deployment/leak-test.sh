#!/bin/bash
set -eu

# Memory leak test for the Caddy OTLP log writer, run on a real Docker swarm.
#
# One command from test-deployment/ runs it all:
#   ./leak-test.sh
#
# What it does (the reference setup of the bug report, shrunk to fit the
# Docker VM): deploy a stack with a mock OTLP endpoint, one Caddy task using
# this module's OTLP log writer (256M memory limit, like the reported swarm),
# the WAL on a volume (a task's writable layer is lost when the task is
# replaced), and an in-stack load generator; then:
#   phase 1  warm-up with the endpoint up, first memory measurement
#            (the Go allocator's normal growth is absorbed here),
#   phase 2  the endpoint is scaled to 0 at constant load: every log line is
#            appended to the WAL, which fills toward its 100 MB cap,
#   phase 3  Caddy is restarted with a non-empty WAL while the endpoint is
#            still down: the writer replays the WAL at startup,
#   phase 4  the endpoint comes back; final memory measurement.
#
# How a leak is separated from normal allocator growth: the first measurement
# is taken after a warm-up at the same load the test then keeps, and the last
# measurement is the maximum over the restart/recovery window. A Caddy task
# whose memory stays flat after the warm-up does not exceed the first value by
# the threshold; with the leak, replaying a WAL that is tens of MB pushes the
# live heap far past the threshold (or the task is OOM-killed, which is also
# detected). Threshold: mem_last > mem_first + 96 MiB, or any task killed
# with exit code 137 / OOM.
#
# It leaves nothing running: the stack (and its WAL volume) is removed on
# exit, also on failure or interrupt, and the swarm is left only if this
# script initialized it. It touches no other stack, container, image or
# volume and runs no prune.
#
# Exit codes: 0 = no leak found, 1 = leak found, 2 = could not run.
# Nobody has run this script yet; it is reviewed line by line only.

STACK="${STACK:-leaktest}"
WARMUP_SECONDS="${WARMUP_SECONDS:-45}"
OUTAGE_SECONDS="${OUTAGE_SECONDS:-240}"
REPLAY_SECONDS="${REPLAY_SECONDS:-90}"
RECOVER_SECONDS="${RECOVER_SECONDS:-75}"
MEM_GROWTH_LEAK_MIB="${MEM_GROWTH_LEAK_MIB:-96}"

log() { echo "[leak-test] $*"; }

INITED_SWARM=0
cleanup() {
    rc=$?
    trap - EXIT INT TERM
    log "cleaning up: removing stack $STACK (this can take ~30s)"
    docker stack rm "$STACK" >/dev/null 2>&1 || true
    sleep 5
    docker volume rm "${STACK}_wal" >/dev/null 2>&1 || true
    if [ "$INITED_SWARM" = "1" ]; then
        log "leaving the swarm (this script initialized it)"
        docker swarm leave --force >/dev/null 2>&1 || true
    fi
    exit "$rc"
}
trap cleanup EXIT INT TERM

fail_run() {
    log "ERROR: $*"
    echo "leak-test: result=CANNOT-RUN reason=$*"
    exit 2
}

# --- environment -----------------------------------------------------------
docker info >/dev/null 2>&1 || fail_run "docker is not reachable"
swarm_state="$(docker info --format '{{.Swarm.LocalNodeState}}' 2>/dev/null || echo unknown)"
if [ "$swarm_state" != "active" ]; then
    log "swarm state is '$swarm_state'; initializing a single-node swarm"
    docker swarm init --advertise-addr 127.0.0.1 || fail_run "docker swarm init failed"
    INITED_SWARM=1
fi

# --- build the two images (same builds as deploy-and-test.sh) ---------------
log "building mock OTLP server image"
(cd mock-otlp-server && docker build -t mock-otlp-server:test . >/dev/null) || fail_run "mock OTLP server image build failed"
log "building caddy image (xcaddy build of the code in this checkout)"
docker build -t caddy-otlp:test -f Dockerfile .. >/dev/null || fail_run "caddy image build failed"

# --- deploy -----------------------------------------------------------------
log "deploying stack $STACK (no ports are published to the host)"
docker stack deploy -c docker-compose.leak-test.yml "$STACK" >/dev/null || fail_run "docker stack deploy failed"

log "waiting for all services to run"
deadline=$((SECONDS + 180))
ready=0
while [ "$SECONDS" -lt "$deadline" ]; do
    svcs="$(docker stack services "$STACK" --format '{{.Name}} {{.Replicas}}' 2>/dev/null || true)"
    if [ -n "$svcs" ]; then
        ready=1
        while IFS=' ' read -r name replicas; do
            [ -n "$name" ] || continue
            want="${replicas%%/*}"
            got="${replicas##*/}"
            if [ "$want" != "$got" ]; then
                ready=0
            fi
        done <<< "$svcs"
    fi
    if [ "$ready" = "1" ]; then
        break
    fi
    sleep 5
done
if [ "$ready" != "1" ]; then
    docker stack ps "$STACK" || true
    fail_run "services did not come up"
fi
log "all services running"

# --- helpers ----------------------------------------------------------------
# Maximum memory usage (MiB) over the stack's caddy tasks, from docker stats
# (never from docker inspect, which would print task environments).
caddy_mem_mib() {
    local ids
    ids="$(docker ps -q --filter "name=${STACK}_caddy" 2>/dev/null || true)"
    if [ -z "$ids" ]; then
        echo "0.0"
        return
    fi
    # shellcheck disable=SC2086
    docker stats --no-stream --format '{{.MemUsage}}' $ids 2>/dev/null | awk '
        { u = $1; v = u; gsub(/[^0-9.]/, "", v)
          if (u ~ /GiB/) v *= 1024; else if (u ~ /KiB/) v /= 1024
          if (v + 0 > m) m = v + 0 }
        END { printf "%.1f\n", m }'
}

# Sample caddy memory every few seconds for $1 seconds; prints the maximum.
sample_max_mib() {
    local end=$((SECONDS + $1))
    local max=0.0 m
    while [ "$SECONDS" -lt "$end" ]; do
        m="$(caddy_mem_mib)"
        if awk -v a="$m" -v b="$max" 'BEGIN { exit !(a > b) }'; then
            max="$m"
            log "  caddy memory now: ${m} MiB (max so far ${max} MiB)"
        fi
        sleep 5
    done
    echo "$max"
}

# --- phase 1: warm-up with the endpoint up -----------------------------------
log "phase 1: warm-up ${WARMUP_SECONDS}s at constant load, endpoint up"
sleep "$WARMUP_SECONDS"
mem_first="$(caddy_mem_mib)"
if [ "$mem_first" = "0.0" ]; then
    fail_run "could not read memory of any caddy task"
fi
log "first measurement: caddy_mem_first_miB=${mem_first}"

# --- phase 2: endpoint outage, WAL fills at constant load --------------------
log "phase 2: scaling OTLP endpoint to 0 for ${OUTAGE_SECONDS}s (WAL fills at load)"
docker service scale "${STACK}_otlp=0" >/dev/null || fail_run "could not scale the OTLP endpoint to 0"
sleep "$OUTAGE_SECONDS"

# --- phase 3: restart caddy with a non-empty WAL, endpoint still down ---------
log "phase 3: restarting caddy (WAL replay) with the endpoint still down"
docker service update --force "${STACK}_caddy" >/dev/null || fail_run "could not restart caddy"
mem_replay="$(sample_max_mib "$REPLAY_SECONDS")"

# --- phase 4: endpoint back ---------------------------------------------------
log "phase 4: restoring the OTLP endpoint"
docker service scale "${STACK}_otlp=1" >/dev/null || fail_run "could not restore the OTLP endpoint"
mem_recover="$(sample_max_mib "$RECOVER_SECONDS")"

mem_last="$(awk -v a="$mem_replay" -v b="$mem_recover" 'BEGIN { printf "%.1f", (a > b) ? a : b }')"

# --- verdict ------------------------------------------------------------------
oom_signals="$(docker stack ps "$STACK" --format '{{.Error}}' 2>/dev/null | grep -c -i -E '137|oom|out of memory' || true)"
requests="$(docker service logs "${STACK}_loader" --tail 5 2>/dev/null | grep -o 'sent=[0-9]*' | tail -1 || true)"
load_seconds=$((WARMUP_SECONDS + OUTAGE_SECONDS + REPLAY_SECONDS + RECOVER_SECONDS))

growth="$(awk -v a="$mem_first" -v b="$mem_last" 'BEGIN { printf "%.1f", b - a }')"
leak=0
if awk -v a="$mem_first" -v b="$mem_last" -v t="$MEM_GROWTH_LEAK_MIB" 'BEGIN { exit !(b - a > t) }'; then
    leak=1
    log "LEAK: caddy memory grew by ${growth} MiB (threshold ${MEM_GROWTH_LEAK_MIB} MiB)"
fi
if [ "${oom_signals:-0}" -gt 0 ] 2>/dev/null; then
    leak=1
    log "LEAK: ${oom_signals} caddy task failure(s) mention OOM / exit code 137"
fi

result="OK"
if [ "$leak" = "1" ]; then
    result="LEAK"
fi
echo "leak-test: result=$result caddy_mem_first_miB=${mem_first} caddy_mem_last_miB=${mem_last} mem_growth_miB=${growth} requests=${requests:-unknown} load_seconds=${load_seconds} oom_signals=${oom_signals:-0}"
exit "$leak"
