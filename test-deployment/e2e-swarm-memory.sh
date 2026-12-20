#!/usr/bin/env bash
# e2e-swarm-memory.sh — end-to-end regression for the swarm memory-exhaustion
# report (BUG-REPORT-1c3d8283): "Caddy instances on a multi-manager Docker
# swarm experience severe memory exhaustion while requests are logged."
#
# What it does, all inside throwaway docker-in-docker (dind) containers so the
# host daemon never joins a swarm and nothing is left behind:
#   1. builds the caddy image from the repository tree under test (xcaddy
#      inside the image, so the deployed binary contains this tree's code) and
#      the mock OTLP collector image, both tagged by CONTENT hash of their
#      inputs (git commit + sha256 of the built sources);
#   2. starts two dind swarm managers, forms a swarm between them (join token
#      stays in a shell variable and is never printed);
#   3. deploys the stack: 5 caddy replicas at a 256M memory limit plus one
#      mock collector that cycles through failure scenarios (outages, delays);
#   4. drives header- and URI-heavy requests (large access-log records) for
#      E2E_SAMPLE_SECONDS and samples every replica's memory every 5s;
#   5. writes test-deployment/proof-caddy-memory-on-swarm-${E2E_LABEL}.csv
#      (columns: seconds,megabytes per replica) and exits:
#        0  every replica's anonymous (heap) memory stayed below FAIL_MB and no
#           task restarted (no OOM kill) during the measurement window;
#        1  otherwise (any replica over budget, or any task restart).
#
# The measured quantity is the peak anonymous memory of the slowest replica
# plus task restarts; FAIL_MB defaults to 192 (75% of the 256M limit) so a
# passing run has real margin, and an unbounded run is far over it.
#
# Expected runtime: ~12-15 minutes (image builds dominate on first run).
#
# Usage:
#   bash test-deployment/e2e-swarm-memory.sh                 # label "run"
#   E2E_LABEL=before bash test-deployment/e2e-swarm-memory.sh # proof-...-before.csv
#   E2E_LABEL=after  bash test-deployment/e2e-swarm-memory.sh # proof-...-after.csv
#
# Environment overrides:
#   E2E_PREFIX       (default otlp-lf2-w1-) every docker object is named/tagged
#                    with this prefix and removed on cleanup
#   E2E_LABEL        output CSV label (default "run")
#   E2E_SAMPLE_SECONDS  measurement window (default 300; must cover >=2
#                    collector outage cycles of ~126s each)
#   E2E_WORKERS      parallel request workers (default 8)
#   FAIL_MB          per-replica anon-memory failure threshold (default 192)

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

E2E_PREFIX="${E2E_PREFIX:-otlp-lf2-w1-}"
E2E_LABEL="${E2E_LABEL:-run}"
E2E_SAMPLE_SECONDS="${E2E_SAMPLE_SECONDS:-300}"
E2E_WORKERS="${E2E_WORKERS:-8}"
FAIL_MB="${FAIL_MB:-192}"
REPLICAS=5
NODE_IMAGE="${NODE_IMAGE:-docker:28-dind}"
SAMPLE_INTERVAL=5
PORT=18100            # published on 127.0.0.1 only, inside the allowed range

STACK="${E2E_PREFIX}stack"
NET="${E2E_PREFIX}net"
M1="${E2E_PREFIX}m1"
M2="${E2E_PREFIX}m2"
CSV="$REPO_ROOT/test-deployment/proof-caddy-memory-on-swarm-${E2E_LABEL}.csv"

# ---------------------------------------------------------------- preflight

if ! command -v docker >/dev/null 2>&1; then
  echo "e2e: docker CLI not found" >&2; exit 1
fi
if ! docker version --format '{{.Server.Version}}' >/dev/null 2>&1; then
  echo "e2e: docker daemon unreachable: set DOCKER_HOST" >&2; exit 1
fi
if ! command -v curl >/dev/null 2>&1; then
  echo "e2e: curl not found" >&2; exit 1
fi
for f in otlpwriter.go go.mod go.sum test-deployment/Dockerfile \
         test-deployment/mock-otlp-server/main.go; do
  [ -f "$f" ] || { echo "e2e: missing $f (run from the repo root)" >&2; exit 1; }
done

GIT_SHA="$(git rev-parse --short HEAD)"
CONTENT_HASH="$(cat otlpwriter.go go.mod go.sum \
  test-deployment/Dockerfile test-deployment/mock-otlp-server/main.go \
  | sha256sum | cut -c1-12)"
TAG="g${GIT_SHA}-${CONTENT_HASH}"
CADDY_IMAGE="${E2E_PREFIX}caddy:${TAG}"
MOCK_IMAGE="${E2E_PREFIX}mock:${TAG}"

WORKDIR="$(mktemp -d)"
LOAD_PIDS=()

cleanup() {
  set +e
  for pid in "${LOAD_PIDS[@]:-}"; do kill "$pid" 2>/dev/null; done
  # swarm + nodes live inside dind; remove them from the host daemon
  docker exec "$M1" docker stack rm "$STACK" >/dev/null 2>&1
  for _ in $(seq 1 30); do
    n="$(docker exec "$M1" docker stack ps "$STACK" -q 2>/dev/null | wc -l)"
    [ "${n:-1}" -eq 0 ] && break
    sleep 2
  done
  docker rm -f -v "$M1" "$M2" >/dev/null 2>&1
  docker network rm "$NET" >/dev/null 2>&1
  docker rmi "$CADDY_IMAGE" "$MOCK_IMAGE" >/dev/null 2>&1
  rm -rf "$WORKDIR"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

echo "e2e: images ${CADDY_IMAGE}"
echo "e2e: ${MOCK_IMAGE}"

# Remove leftovers of an interrupted earlier run (own prefix only; no prune).
for c in $(docker ps -aq --filter "name=${E2E_PREFIX}"); do
  docker rm -f -v "$c" >/dev/null 2>&1 || true
done

# ---------------------------------------------------------------- images

# Both images are built on the host daemon from the tree under test; the caddy
# image runs `xcaddy build v2.8.4 --with github.com/xorfox-llc/caddy-otlp-logs=/build`
# (see test-deployment/Dockerfile), so the deployed binary contains this tree's
# writer code. The image builds need network access for the Go module proxy.
echo "e2e: building caddy image (xcaddy, this tree)..."
docker build -q -t "$CADDY_IMAGE" -f test-deployment/Dockerfile . >/dev/null
echo "e2e: building mock collector image..."
docker build -q -t "$MOCK_IMAGE" test-deployment/mock-otlp-server >/dev/null

# ---------------------------------------------------------------- swarm

docker network create --driver bridge "$NET" >/dev/null
# m1 publishes the stack port on the loopback interface only; m2 needs no ports.
docker run -d --privileged --name "$M1" --network "$NET" \
  -p "127.0.0.1:${PORT}:${PORT}" "$NODE_IMAGE" --storage-driver vfs >/dev/null
docker run -d --privileged --name "$M2" --network "$NET" \
  "$NODE_IMAGE" --storage-driver vfs >/dev/null

wait_for_docker() {
  local node="$1"
  for _ in $(seq 1 60); do
    if docker exec "$node" docker info >/dev/null 2>&1; then return 0; fi
    sleep 2
  done
  echo "e2e: dockerd inside $node never became ready" >&2
  return 1
}
wait_for_docker "$M1"
wait_for_docker "$M2"

M1_IP="$(docker exec "$M1" hostname -i | awk '{print $1}')"
docker exec "$M1" docker swarm init --advertise-addr "$M1_IP" >/dev/null
# Join token stays in a shell variable; it is never printed or written out.
JOIN_TOKEN="$(docker exec "$M1" docker swarm join-token -q manager)"
docker exec "$M2" docker swarm join --token "$JOIN_TOKEN" "${M1_IP}:2377" >/dev/null
docker exec "$M1" docker node ls --format '{{.ManagerStatus}}' | grep -q Leader

echo "e2e: swarm ready (2 managers)"

# ---------------------------------------------------------------- images -> nodes

for node in "$M1" "$M2"; do
  docker save "$CADDY_IMAGE" | docker exec -i "$node" docker load >/dev/null
  docker save "$MOCK_IMAGE" | docker exec -i "$node" docker load >/dev/null
done

# ---------------------------------------------------------------- stack config

# Minimal otlp writer config that the shipped Caddyfile directives reduce to:
# the shipped test-deployment/Caddyfile uses directives the pre-fix parser
# rejects; after the fix commit they parse. This generated file deploys the
# same writer bounds either way (batch_size 50, batch_timeout 2s, the rest
# defaults: max_batch_size 10000 records, retry_delay 1s, wal under /tmp), so
# the e2e result reflects the memory bug, not a config-rejection difference.
docker exec "$M1" mkdir -p /opt/e2e
docker exec -i "$M1" sh -c 'cat > /opt/e2e/Caddyfile' <<'CADDYFILE'
{
	admin :2019
	debug
}

:80 {
	log {
		format json
		output otlp {
			endpoint otlp-server:4317
			protocol grpc
			insecure
			service_name caddy-test
			batch_size 50
			batch_timeout 2s
			max_retries 3
			wal_path /tmp/caddy-otlp-wal
			debug
		}
	}

	handle /health {
		respond "OK" 200
	}

	handle /metrics {
		metrics
	}

	handle /test/* {
		respond "Request ID: {http.request.uuid}" 200
	}

	handle {
		respond "Backend" 200
	}
}
CADDYFILE

docker exec -i "$M1" sh -c "cat > /opt/e2e/stack.yml" <<STACKYML
version: "3.8"
services:
  otlp-server:
    image: ${MOCK_IMAGE}
    networks:
      - otlp-net
    deploy:
      replicas: 1
      restart_policy:
        condition: any
        delay: 5s
      resources:
        limits:
          cpus: '1.0'
          memory: 512M
  caddy:
    image: ${CADDY_IMAGE}
    configs:
      - source: caddyfile
        target: /etc/caddy/Caddyfile
    networks:
      - otlp-net
    ports:
      - target: 80
        published: ${PORT}
        mode: ingress
    environment:
      - CADDY_OTLP_DEBUG=true
    deploy:
      replicas: ${REPLICAS}
      restart_policy:
        condition: any
        delay: 5s
      resources:
        limits:
          cpus: '0.5'
          memory: 256M
networks:
  otlp-net:
    driver: overlay
    attachable: true
configs:
  caddyfile:
    file: /opt/e2e/Caddyfile
STACKYML

docker exec "$M1" docker stack deploy -c /opt/e2e/stack.yml "$STACK" >/dev/null
echo "e2e: stack deployed, waiting for ${REPLICAS} caddy replicas..."

deadline=$((SECONDS + 180))
while :; do
  running="$(docker exec "$M1" docker stack ps "$STACK" --format \
    '{{.Name}} {{.CurrentState}}' 2>/dev/null \
    | awk '$1 ~ /^caddy\./ && $2 == "Running" {n++} END {print n+0}')"
  mock_up="$(docker exec "$M1" docker stack ps "$STACK" --format \
    '{{.Name}} {{.CurrentState}}' 2>/dev/null \
    | awk '$1 ~ /^otlp-server\./ && $2 == "Running" {n++} END {print n+0}')"
  if [ "${running:-0}" -ge "$REPLICAS" ] && [ "${mock_up:-0}" -ge 1 ]; then
    break
  fi
  if [ "$SECONDS" -ge "$deadline" ]; then
    echo "e2e: FAIL — tasks did not reach Running within 180s:" >&2
    docker exec "$M1" docker stack ps "$STACK" --format \
      '  {{.Name}} {{.CurrentState}} {{.Error}}' >&2 || true
    exit 1
  fi
  sleep 3
done

# ---------------------------------------------------------------- load + sampling

# Big access-log records: a ~300KB URI plus 40 large request headers; Caddy
# logs both in full, so each record is roughly 300KB while the collector is
# failing and records accumulate in the writer batch.
URI_PATH="/test/$(head -c 307200 /dev/zero | tr '\0' 'a')"
HDR_FILE="$WORKDIR/headers.txt"
: > "$HDR_FILE"
for i in $(seq 1 40); do
  printf 'X-Session-Context-%d: %s\n' "$i" \
    "$(head -c 260 /dev/zero | tr '\0' 'h')" >> "$HDR_FILE"
done

# Warm-up: the collector starts clean; its failure cycle begins ~30s in.
sleep 35

echo "e2e: sampling ${E2E_SAMPLE_SECONDS}s of load (${E2E_WORKERS} workers)..."
echo "seconds,$(for s in $(seq 1 "$REPLICAS"); do printf 'caddy%d_mb,' "$s"; done | sed 's/,$//')" > "$CSV"

worker() {
  while :; do
    curl -s -o /dev/null --max-time 10 -H "@$HDR_FILE" \
      "http://127.0.0.1:${PORT}${URI_PATH}" || true
  done
}
for _ in $(seq 1 "$E2E_WORKERS"); do worker & LOAD_PIDS+=("$!"); done

# task_container <node> <slot>: id of the caddy container running caddy.<slot>
task_container() {
  docker exec "$1" docker ps --filter "label=com.docker.swarm.task.name=caddy.$2" \
    --format '{{.ID}}' 2>/dev/null | head -1
}

# replica_mem <slot>: prints "<current_mb> <anon_mb>" via the node running it.
replica_mem() {
  local slot="$1" cid node cur anon
  for node in "$M1" "$M2"; do
    cid="$(task_container "$node" "$slot")"
    [ -n "$cid" ] || continue
    cur="$(docker exec "$node" docker exec "$cid" cat /sys/fs/cgroup/memory.current 2>/dev/null)" || continue
    anon="$(docker exec "$node" docker exec "$cid" sh -c \
      'grep "^anon " /sys/fs/cgroup/memory.stat 2>/dev/null' | awk '{print $2}')" || anon=0
    echo "$((cur / 1048576)) $(( ${anon:-0} / 1048576 ))"
    return 0
  done
  echo ""   # replica not found on either node (restarting?)
  return 0
}

declare -a PEAK_ANON RESTARTS
for s in $(seq 1 "$REPLICAS"); do PEAK_ANON[$s]=0; RESTARTS[$s]=0; done
declare -a FIRST_CID

start=$SECONDS
while [ $((SECONDS - start)) -lt "$E2E_SAMPLE_SECONDS" ]; do
  secs=$((SECONDS - start))
  row="$secs"
  for s in $(seq 1 "$REPLICAS"); do
    read -r cur_mb anon_mb <<< "$(replica_mem "$s")"
    if [ -z "$cur_mb" ]; then
      row+=","
      RESTARTS[$s]=$((RESTARTS[$s] + 1))
      continue
    fi
    row+=",$cur_mb"
    if [ "${anon_mb:-0}" -gt "${PEAK_ANON[$s]}" ]; then PEAK_ANON[$s]="$anon_mb"; fi
    cid="$(task_container "$M1" "$s")$(task_container "$M2" "$s")"
    if [ -n "${FIRST_CID[$s]:-}" ] && [ "$cid" != "${FIRST_CID[$s]}" ]; then
      RESTARTS[$s]=$((RESTARTS[$s] + 1))
    fi
    FIRST_CID[$s]="$cid"
  done
  echo "$row" >> "$CSV"
  sleep "$SAMPLE_INTERVAL"
done

for pid in "${LOAD_PIDS[@]:-}"; do kill "$pid" 2>/dev/null || true; done

# ---------------------------------------------------------------- verdict

echo "e2e: replica peaks (anon MB): ${PEAK_ANON[*]:-none}; restarts: ${RESTARTS[*]:-none}"
worst=0; restarted=0
for s in $(seq 1 "$REPLICAS"); do
  [ "${PEAK_ANON[$s]:-0}" -gt "$worst" ] && worst="${PEAK_ANON[$s]}"
  [ "${RESTARTS[$s]:-0}" -gt 0 ] && restarted=1
done

if [ "$restarted" -eq 1 ]; then
  echo "e2e: FAIL — at least one caddy task restarted during the measurement (OOM kill under the 256M limit)" >&2
  exit 1
fi
if [ "$worst" -gt "$FAIL_MB" ]; then
  echo "e2e: FAIL — slowest replica peaked at ${worst} MB anon memory (threshold ${FAIL_MB} MB)" >&2
  exit 1
fi
echo "e2e: PASS — every replica stayed under ${FAIL_MB} MB anon memory with no restarts (peak ${worst} MB)"
exit 0
