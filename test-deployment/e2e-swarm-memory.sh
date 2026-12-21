#!/usr/bin/env bash
# e2e-swarm-memory.sh — end-to-end regression for the swarm memory-exhaustion
# report: "Caddy v2.8.4 instances running on a multi-manager Docker swarm run
# out of memory" while requests are logged to an OTLP collector that fails.
#
# Everything runs inside throwaway docker-in-docker (dind) nodes, so the host
# daemon never joins a swarm and nothing is left behind:
#   1. build the caddy image from this tree (xcaddy inside the image, so the
#      deployed binary contains this tree's writer code) and the mock OTLP
#      collector image, both tagged by content hash;
#   2. start two dind swarm managers, form a swarm between them (the join
#      token stays in a shell variable and is never printed), load the images;
#   3. deploy the stack: E2E_REPLICAS caddy replicas (256M memory limit,
#      0.5 CPU, site log to otlp-server:4317 via output otlp) plus the mock
#      collector on an overlay network;
#   4. once the caddy tasks are Running (plus 5s), start E2E_WORKERS curl
#      workers that send E2E_URI_BYTES-byte request URIs (40 large headers
#      each, E2E_REQUESTS_PER_CONNECTION requests per keep-alive connection),
#      then three phases, t=0 being the load start:
#        "schedule"  E2E_SCHEDULE_SECONDS: the mock collector runs its own
#                    failure scenarios (random failures, delay, outage,
#                    rapid cycling) while load flows;
#        "pause"     E2E_HANG_SECONDS: the collector's container is frozen
#                    (docker pause): a frozen process still accepts
#                    connections and answers nothing, so every export hangs
#                    until its timeout and the unsent batch grows with the
#                    bytes that keep arriving;
#        "recovered" E2E_POST_SECONDS: the collector is unpaused and answers;
#   5. sample every replica's anonymous cgroup memory (/sys/fs/cgroup/
#      memory.stat "anon") every SAMPLE_INTERVAL s in every phase, into
#      E2E_OUT_DIR/proof-caddy-memory-on-swarm-${E2E_LABEL}.csv
#      (columns: seconds,caddy1_mb,...; an empty cell is a missed sample —
#      no container, or the read failed — never a restart and never 0).
#
# Verdict, evaluated in this order (every reason is printed; the last line
# the script prints is the verdict):
#   FAIL (exit 1)          a caddy task restarted or was killed (its slot's
#                          container id changed, or its slot had no container
#                          in two following rounds, or the service task
#                          history lists a task whose state begins with
#                          Failed), or any replica's anonymous memory passed
#                          FAIL_MB in any phase. This is what the code does
#                          without the max_batch_bytes bound: the unsent
#                          batch is bounded by record count only, so while
#                          the collector is frozen it grows with the bytes
#                          that arrive until the 256M limit kills the task.
#   INCONCLUSIVE (exit 2)  the run could not deliver its conditions: setup
#                          failed (build, nodes, swarm, too few caddy tasks
#                          Running, no collector container, port in use),
#                          the pause or the unpause did not take, the
#                          delivered load was under MIN_MB_PER_REPLICA_S
#                          MB/s per replica during the pause, a replica has
#                          fewer than 5 memory samples in the pause, or a
#                          replica logged no new "Batch byte limit" line
#                          during the pause (only the byte-bounded writer
#                          logs it, so the code before that bound can never
#                          pass this test).
#   PASS (exit 0)          none of the above.
#
# Expected runtime: ~7-10 minutes from the build cache (minutes more the
# first time the images are built).
#
# Usage:
#   bash test-deployment/e2e-swarm-memory.sh                  # label "run"
#   E2E_LABEL=before bash test-deployment/e2e-swarm-memory.sh  # ...-before.csv
#   E2E_LABEL=after  bash test-deployment/e2e-swarm-memory.sh  # ...-after.csv
#
# Environment overrides (defaults in brackets): E2E_PREFIX [otlp-lf2-w2-],
# E2E_LABEL [run], E2E_OUT_DIR [this script's directory], E2E_REPLICAS [5],
# E2E_WAIT_SECONDS [180] wait for the caddy tasks to reach Running,
# E2E_SCHEDULE_SECONDS [170], E2E_HANG_SECONDS [80], E2E_POST_SECONDS [40],
# E2E_WORKERS [8], E2E_REQUESTS_PER_CONNECTION [20], E2E_URI_BYTES [100000],
# SAMPLE_INTERVAL [5], FAIL_MB [192], MIN_MB_PER_REPLICA_S [0.9],
# NODE_IMAGE [docker:28-dind].

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

E2E_PREFIX="${E2E_PREFIX:-otlp-lf2-w2-}"
E2E_LABEL="${E2E_LABEL:-run}"
E2E_OUT_DIR="${E2E_OUT_DIR:-$SCRIPT_DIR}"
E2E_REPLICAS="${E2E_REPLICAS:-5}"
E2E_WAIT_SECONDS="${E2E_WAIT_SECONDS:-180}"
E2E_SCHEDULE_SECONDS="${E2E_SCHEDULE_SECONDS:-170}"
E2E_HANG_SECONDS="${E2E_HANG_SECONDS:-80}"
E2E_POST_SECONDS="${E2E_POST_SECONDS:-40}"
E2E_WORKERS="${E2E_WORKERS:-8}"
E2E_REQUESTS_PER_CONNECTION="${E2E_REQUESTS_PER_CONNECTION:-20}"
E2E_URI_BYTES="${E2E_URI_BYTES:-100000}"
SAMPLE_INTERVAL="${SAMPLE_INTERVAL:-5}"
FAIL_MB="${FAIL_MB:-192}"
MIN_MB_PER_REPLICA_S="${MIN_MB_PER_REPLICA_S:-0.9}"
NODE_IMAGE="${NODE_IMAGE:-docker:28-dind}"
PORT=18100            # published on 127.0.0.1 only, by the first dind node

STACK="${E2E_PREFIX}stack"
NET="${E2E_PREFIX}net"
M1="${E2E_PREFIX}m1"
M2="${E2E_PREFIX}m2"
CSV="$E2E_OUT_DIR/proof-caddy-memory-on-swarm-${E2E_LABEL}.csv"

WORKDIR="$(mktemp -d)"
CODES="$WORKDIR/codes.txt"
CFG="$WORKDIR/curl.cfg"
HDR_FILE="$WORKDIR/headers.txt"
LOAD_PIDS=()
MC_ID="" MC_NODE=""
STACK_DEPLOYED=0
CLEANED=0
declare -A FIRST_CID MISSING RESTARTED PAUSE_SAMPLES BL_BEFORE BL_AFTER BL_NEW PHASE_MAX
FAIL_REASONS=()
INCONCLUSIVE_REASONS=()

join_by() { local IFS='; '; printf '%s' "$*"; }

cleanup() {
  if [ "$CLEANED" = 1 ]; then return 0; fi
  CLEANED=1
  set +e
  local pid n lc ln li
  for pid in "${LOAD_PIDS[@]:-}"; do kill "$pid" 2>/dev/null; done
  for pid in "${LOAD_PIDS[@]:-}"; do wait "$pid" 2>/dev/null; done
  # a paused collector would keep the stack removal waiting: unfreeze it first
  if [ -n "$MC_ID" ] && [ -n "$MC_NODE" ]; then
    docker exec "$MC_NODE" docker unpause "$MC_ID" >/dev/null 2>&1
  fi
  docker exec "$M1" docker stack rm "$STACK" >/dev/null 2>&1
  for _ in $(seq 1 30); do
    n="$(timeout 30 docker exec "$M1" docker stack ps "$STACK" -q 2>/dev/null | wc -l)"
    [ "${n:-1}" -eq 0 ] && break
    sleep 2
  done
  docker rm -f -v "$M1" "$M2" >/dev/null 2>&1
  docker network rm "$NET" >/dev/null 2>&1
  docker rmi "$CADDY_IMAGE" "$MOCK_IMAGE" >/dev/null 2>&1
  rm -rf "$WORKDIR"
  lc="$(docker ps -aq --filter "name=${E2E_PREFIX}" 2>/dev/null | wc -l)"
  ln="$(docker network ls -q --filter "name=${E2E_PREFIX}" 2>/dev/null | wc -l)"
  li="$(docker images --format '{{.Repository}}' 2>/dev/null | grep -c "^${E2E_PREFIX}" || true)"
  echo "e2e: cleanup: objects left with prefix '${E2E_PREFIX}': containers=${lc} networks=${ln} images=${li} (0 expected)"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

# ---------------------------------------------------------------- preflight

# A setup-level failure delivered none of the run's conditions: clean up, then
# say so (the verdict line is always the last line the script prints).
die_inconclusive() {
  echo "e2e: $*" >&2
  cleanup
  echo "e2e-swarm-memory: INCONCLUSIVE - $*"
  exit 2
}

command -v docker >/dev/null 2>&1 || die_inconclusive "docker CLI not found"
docker version --format '{{.Server.Version}}' >/dev/null 2>&1 \
  || die_inconclusive "docker daemon unreachable (set DOCKER_HOST)"
command -v curl >/dev/null 2>&1 || die_inconclusive "curl not found"
for f in otlpwriter.go go.mod go.sum test-deployment/Dockerfile \
         test-deployment/mock-otlp-server/main.go; do
  [ -f "$f" ] || die_inconclusive "missing $f (run from the repo root)"
done
for v in E2E_REPLICAS E2E_WAIT_SECONDS E2E_SCHEDULE_SECONDS E2E_HANG_SECONDS \
         E2E_POST_SECONDS E2E_WORKERS E2E_REQUESTS_PER_CONNECTION \
         E2E_URI_BYTES SAMPLE_INTERVAL FAIL_MB; do
  case "${!v}" in ''|*[!0-9]*) die_inconclusive "$v must be an integer (got '${!v}')";; esac
done
if (exec 3<>/dev/tcp/127.0.0.1/"$PORT") 2>/dev/null; then
  die_inconclusive "port ${PORT} is already in use on 127.0.0.1"
fi

GIT_SHA="$(git rev-parse --short HEAD)"
CONTENT_HASH="$(cat otlpwriter.go go.mod go.sum \
  test-deployment/Dockerfile test-deployment/mock-otlp-server/main.go \
  | sha256sum | cut -c1-12)"
TAG="g${GIT_SHA}-${CONTENT_HASH}"
CADDY_IMAGE="${E2E_PREFIX}caddy:${TAG}"
MOCK_IMAGE="${E2E_PREFIX}mock:${TAG}"

echo "e2e: caddy image ${CADDY_IMAGE}"
echo "e2e: mock image ${MOCK_IMAGE}"

# Remove leftovers of an interrupted earlier run (own prefix only; no prune).
for c in $(docker ps -aq --filter "name=${E2E_PREFIX}" 2>/dev/null); do
  docker rm -f -v "$c" >/dev/null 2>&1 || true
done

# ---------------------------------------------------------------- images

# Both images are built on the host daemon from the tree under test; the
# caddy image runs `xcaddy build v2.8.4 --with github.com/xorfox-llc/caddy-otlp-logs=/build`
# (see test-deployment/Dockerfile), so the deployed binary contains this
# tree's writer code. The image builds need network access for the Go module
# proxy.
echo "e2e: building caddy image (xcaddy, this tree)..."
if ! docker build -q -t "$CADDY_IMAGE" -f test-deployment/Dockerfile . \
     >"$WORKDIR/build-caddy.out" 2>"$WORKDIR/build-caddy.err"; then
  tail -5 "$WORKDIR/build-caddy.err" >&2 || true
  die_inconclusive "caddy image build failed"
fi
echo "e2e: building mock collector image..."
if ! docker build -q -t "$MOCK_IMAGE" test-deployment/mock-otlp-server \
     >"$WORKDIR/build-mock.out" 2>"$WORKDIR/build-mock.err"; then
  tail -5 "$WORKDIR/build-mock.err" >&2 || true
  die_inconclusive "mock collector image build failed"
fi

# ---------------------------------------------------------------- swarm

docker network create --driver bridge "$NET" >/dev/null \
  || die_inconclusive "could not create the dind network ${NET}"
# m1 publishes the stack port on the loopback interface only; m2 needs no ports.
docker run -d --privileged --name "$M1" --network "$NET" \
  -p "127.0.0.1:${PORT}:${PORT}" "$NODE_IMAGE" --storage-driver vfs >/dev/null \
  || die_inconclusive "could not start dind node ${M1}"
docker run -d --privileged --name "$M2" --network "$NET" \
  "$NODE_IMAGE" --storage-driver vfs >/dev/null \
  || die_inconclusive "could not start dind node ${M2}"

wait_for_docker() {
  local node="$1"
  for _ in $(seq 1 60); do
    if docker exec "$node" docker info >/dev/null 2>&1; then return 0; fi
    sleep 2
  done
  return 1
}
wait_for_docker "$M1" || die_inconclusive "dockerd inside ${M1} never became ready"
wait_for_docker "$M2" || die_inconclusive "dockerd inside ${M2} never became ready"

M1_IP="$(docker exec "$M1" hostname -i | awk '{print $1}')"
docker exec "$M1" docker swarm init --advertise-addr "$M1_IP" >/dev/null 2>&1 \
  || die_inconclusive "swarm init failed inside ${M1}"
# Join token stays in a shell variable; it is never printed or written out.
JOIN_TOKEN="$(docker exec "$M1" docker swarm join-token -q manager)"
docker exec "$M2" docker swarm join --token "$JOIN_TOKEN" "${M1_IP}:2377" >/dev/null 2>&1 \
  || die_inconclusive "${M2} could not join the swarm"
unset JOIN_TOKEN
docker exec "$M1" docker node ls --format '{{.ManagerStatus}}' 2>/dev/null | grep -q Leader \
  || die_inconclusive "swarm leader not found on ${M1}"
echo "e2e: swarm ready (2 managers)"

# ---------------------------------------------------------------- images -> nodes

for node in "$M1" "$M2"; do
  if ! docker save "$CADDY_IMAGE" | docker exec -i "$node" docker load >/dev/null 2>&1; then
    die_inconclusive "could not load ${CADDY_IMAGE} into ${node}"
  fi
  if ! docker save "$MOCK_IMAGE" | docker exec -i "$node" docker load >/dev/null 2>&1; then
    die_inconclusive "could not load ${MOCK_IMAGE} into ${node}"
  fi
done

# ---------------------------------------------------------------- stack config

# The deployed Caddyfile keeps the writer bounds the report's scenario needs:
# batch_size 50, batch_timeout 2s, max_retries 3, wal_path (the rest default:
# max_batch_size 10000 records, max_batch_bytes 8388608, retry_delay 1s).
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

# The stack file is written with every ${...} expanded: a stack file treats a
# leftover "$" as a template variable.
REPLICAS="$E2E_REPLICAS"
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

docker exec "$M1" docker stack deploy -c /opt/e2e/stack.yml "$STACK" >/dev/null \
  || die_inconclusive "stack deploy failed"
STACK_DEPLOYED=1
echo "e2e: stack deployed, waiting for ${E2E_REPLICAS} caddy tasks Running (up to ${E2E_WAIT_SECONDS}s)..."

stack_ps() {
  timeout 30 docker exec "$M1" docker stack ps "$STACK" --format '{{.Name}} {{.CurrentState}}' 2>/dev/null || true
}
running_caddy() { stack_ps | awk -v s="$STACK" '$1 ~ "^"s"_caddy\\." && $2=="Running"{n++} END{print n+0}'; }
running_mock()  { stack_ps | awk -v s="$STACK" '$1 ~ "^"s"_otlp-server\\." && $2=="Running"{n++} END{print n+0}'; }

deadline=$((SECONDS + E2E_WAIT_SECONDS))
while :; do
  running="$(running_caddy)"
  mock_up="$(running_mock)"
  if [ "${running:-0}" -ge "$E2E_REPLICAS" ] && [ "${mock_up:-0}" -ge 1 ]; then
    break
  fi
  if [ "$SECONDS" -ge "$deadline" ]; then
    echo "e2e: task states after ${E2E_WAIT_SECONDS}s:" >&2
    timeout 30 docker exec "$M1" docker stack ps "$STACK" --format '  {{.Name}} {{.CurrentState}} {{.Error}}' >&2 || true
    die_inconclusive "only ${running:-0}/${E2E_REPLICAS} caddy tasks Running (otlp-server tasks Running: ${mock_up:-0})"
  fi
  sleep 3
done
echo "e2e: ${E2E_REPLICAS} caddy replicas and the collector are Running"

# The mock collector starts its 180s failure schedule when its task starts,
# roughly 15-20s before t=0 (tasks Running, then this 5s settle); the
# E2E_SCHEDULE_SECONDS phase lets that schedule run out before the pause.
sleep 5

# ---------------------------------------------------------------- load

# Big access-log records: a E2E_URI_BYTES-byte URI plus 40 large request
# headers; Caddy logs both in full, so each record is roughly as many bytes
# as the URI while the collector is failing and records accumulate in the
# writer batch. One curl config file, written once; each curl run sends
# E2E_REQUESTS_PER_CONNECTION requests over one keep-alive connection and
# prints one http_code line per request into the codes file.
URI_PATH="/test/$(head -c "$E2E_URI_BYTES" /dev/zero | tr '\0' a)"
: > "$HDR_FILE"
for i in $(seq 1 40); do
  printf 'X-Session-Context-%d: %s\n' "$i" \
    "$(head -c 260 /dev/zero | tr '\0' 'h')" >> "$HDR_FILE"
done
{
  echo 'silent'
  echo 'max-time = 20'
  echo 'write-out = "%{http_code}\n"'
  echo "header = \"@${HDR_FILE}\""
  for _ in $(seq 1 "$E2E_REQUESTS_PER_CONNECTION"); do
    echo 'output = "/dev/null"'
    printf 'url = "http://127.0.0.1:%s%s"\n' "$PORT" "$URI_PATH"
  done
} > "$CFG"

: > "$CODES"
worker() {
  while :; do
    curl -s -K "$CFG" >>"$CODES" 2>/dev/null || echo err >>"$CODES"
  done
}
mkdir -p "$E2E_OUT_DIR"
echo "seconds,$(for s in $(seq 1 "$E2E_REPLICAS"); do printf 'caddy%d_mb,' "$s"; done | sed 's/,$//')" > "$CSV"
for _ in $(seq 1 "$E2E_WORKERS"); do worker & LOAD_PIDS+=("$!"); done
T0=$SECONDS
echo "e2e: t=0, load started: ${E2E_WORKERS} workers x ${E2E_REQUESTS_PER_CONNECTION} requests/connection, ${E2E_URI_BYTES}-byte URIs"

for s in $(seq 1 "$E2E_REPLICAS"); do
  FIRST_CID[$s]="" MISSING[$s]=0 RESTARTED[$s]=0 PAUSE_SAMPLES[$s]=0
  BL_BEFORE[$s]="" BL_AFTER[$s]="" BL_NEW[$s]=""
  PHASE_MAX[$s,schedule]=0 PHASE_MAX[$s,pause]=0 PHASE_MAX[$s,recovered]=0
done

# ---------------------------------------------------------------- sampling

# The container of caddy slot <n> on either node. A swarm task is named
# <stack>_caddy.<n>.<id>, and its container carries that name.
slot_container() {   # $1 slot -> "<cid> <node>" or nothing
  local s="$1" node c
  for node in "$M1" "$M2"; do
    c="$(timeout 30 docker exec "$node" docker ps --filter "name=^${STACK}_caddy\.${s}\." \
         --format '{{.ID}}' 2>/dev/null | head -1 || true)"
    if [ -n "${c:-}" ]; then echo "$c $node"; return 0; fi
  done
  return 0
}

mock_container() {   # -> "<cid> <node>" or nothing
  local node c
  for node in "$M1" "$M2"; do
    c="$(timeout 30 docker exec "$node" docker ps --filter "name=^${STACK}_otlp-server\." \
         --format '{{.ID}}' 2>/dev/null | head -1 || true)"
    if [ -n "${c:-}" ]; then echo "$c $node"; return 0; fi
  done
  return 0
}

mock_status() {
  timeout 30 docker exec "$MC_NODE" docker ps --filter "id=$MC_ID" --format '{{.Status}}' 2>/dev/null || true
}

replica_mem() {   # $1 cid, $2 node -> "<memory.current> <anon>" bytes or nothing
  local out
  out="$(timeout 30 docker exec "$2" docker exec "$1" sh -c \
    'echo $(cat /sys/fs/cgroup/memory.current) $(grep "^anon " /sys/fs/cgroup/memory.stat | cut -d" " -f2)' 2>/dev/null || true)"
  if [ -n "$out" ] && [[ "$out" =~ ^[0-9]+[[:space:]][0-9]+$ ]]; then echo "$out"; fi
  return 0
}

answered_count() { grep -c '^200$' "$CODES" 2>/dev/null || true; }

bl_count() {   # "Batch byte limit" lines in one replica's own log
  timeout 30 docker exec "$2" docker logs "$1" 2>&1 | grep -c 'Batch byte limit' || true
}

sample_round() {   # $1 phase
  local phase="$1" s cid node out anon mb row secs round_start left
  round_start=$SECONDS
  secs=$((SECONDS - T0))
  row="$secs"
  for s in $(seq 1 "$E2E_REPLICAS"); do
    read -r cid node <<<"$(slot_container "$s")" || true
    if [ -z "${cid:-}" ]; then
      row+=","                       # no container: missed sample
      MISSING[$s]=$((MISSING[$s] + 1))
      if [ "${MISSING[$s]}" -ge 2 ]; then RESTARTED[$s]=1; fi
      continue
    fi
    if [ -z "${FIRST_CID[$s]:-}" ]; then
      FIRST_CID[$s]="$cid"
    elif [ "$cid" != "${FIRST_CID[$s]}" ]; then
      RESTARTED[$s]=1
      FIRST_CID[$s]="$cid"
    fi
    MISSING[$s]=0
    out="$(replica_mem "$cid" "$node")"
    if [ -z "$out" ]; then row+=","; continue; fi   # failed read: missed sample, never 0
    anon="$(printf '%s\n' "$out" | awk '{print $2}')"
    mb=$((anon / 1048576))
    row+=",$mb"
    if [ "$mb" -gt "${PHASE_MAX[$s,$phase]:-0}" ]; then PHASE_MAX[$s,$phase]="$mb"; fi
    if [ "$phase" = pause ]; then PAUSE_SAMPLES[$s]=$((PAUSE_SAMPLES[$s] + 1)); fi
  done
  echo "$row" >> "$CSV"
  left=$((SAMPLE_INTERVAL - (SECONDS - round_start)))
  if [ "$left" -lt 1 ]; then left=1; fi
  sleep "$left"
}

run_phase() {   # $1 name, $2 seconds
  local end=$((SECONDS + $2))
  while [ "$SECONDS" -lt "$end" ]; do sample_round "$1"; done
}

stop_load() {
  local pid
  for pid in "${LOAD_PIDS[@]:-}"; do kill "$pid" 2>/dev/null || true; done
  for pid in "${LOAD_PIDS[@]:-}"; do wait "$pid" 2>/dev/null || true; done
}

# ---------------------------------------------------------------- verdict

finish() {
  local s ph f failed verdict
  stop_load
  # task history: a task whose CurrentState begins with Failed
  failed=""
  if [ "$STACK_DEPLOYED" = 1 ]; then
    failed="$(timeout 30 docker exec "$M1" docker service ps "${STACK}_caddy" --no-trunc \
               --format '{{.Name}} {{.CurrentState}} {{.Error}}' 2>/dev/null \
               | awk '$2=="Failed"{print $1}' || true)"
  fi
  for s in $(seq 1 "$E2E_REPLICAS"); do
    echo "e2e: replica $s: max anon MB schedule=${PHASE_MAX[$s,schedule]:-0} pause=${PHASE_MAX[$s,pause]:-0} recovered=${PHASE_MAX[$s,recovered]:-0} restarts=${RESTARTED[$s]:-0} samples_in_pause=${PAUSE_SAMPLES[$s]:-0} byte_limit_lines_new_in_pause=${BL_NEW[$s]:-n/a}"
  done
  echo "e2e: answered requests during the pause: ${ANSWERED_PAUSE:-n/a} (${RATE_MB_S:-n/a} MB/s per replica over ${PAUSE_MEASURED:-n/a}s, ${E2E_URI_BYTES} B per request)"

  for s in $(seq 1 "$E2E_REPLICAS"); do
    if [ "${RESTARTED[$s]:-0}" = 1 ]; then
      FAIL_REASONS+=("the caddy task of replica $s restarted or was killed during the run")
    fi
  done
  for f in $failed; do
    FAIL_REASONS+=("task ${f} is Failed in the ${STACK}_caddy task history")
  done
  for s in $(seq 1 "$E2E_REPLICAS"); do
    for ph in schedule pause recovered; do
      if [ "${PHASE_MAX[$s,$ph]:-0}" -gt "$FAIL_MB" ]; then
        FAIL_REASONS+=("replica $s anonymous memory reached ${PHASE_MAX[$s,$ph]} MB in phase ${ph} (over ${FAIL_MB} MB)")
      fi
    done
  done

  if [ "${PAUSE_COMPLETED:-0}" = 1 ]; then
    if awk -v a="${ANSWERED_PAUSE:-0}" -v b="$E2E_URI_BYTES" -v s="$PAUSE_MEASURED" \
           -v n="$E2E_REPLICAS" -v m="$MIN_MB_PER_REPLICA_S" \
           'BEGIN{exit !(a*b/1048576/s/n < m)}'; then
      INCONCLUSIVE_REASONS+=("delivered load ${RATE_MB_S} MB/s per replica during the pause is under MIN_MB_PER_REPLICA_S=${MIN_MB_PER_REPLICA_S} (${ANSWERED_PAUSE} answered x ${E2E_URI_BYTES} B / ${PAUSE_MEASURED}s / ${E2E_REPLICAS} replicas)")
    fi
    for s in $(seq 1 "$E2E_REPLICAS"); do
      if [ "${PAUSE_SAMPLES[$s]:-0}" -lt 5 ]; then
        INCONCLUSIVE_REASONS+=("replica $s has only ${PAUSE_SAMPLES[$s]:-0} memory samples in the pause (5 needed)")
      fi
      if [ -z "${BL_NEW[$s]:-}" ]; then
        INCONCLUSIVE_REASONS+=("replica $s: its 'Batch byte limit' lines could not be counted (no container)")
      elif [ "${BL_NEW[$s]}" -le 0 ]; then
        INCONCLUSIVE_REASONS+=("replica $s logged no new 'Batch byte limit' line during the pause (before=${BL_BEFORE[$s]} after=${BL_AFTER[$s]})")
      fi
    done
  fi

  cleanup
  if [ "${#FAIL_REASONS[@]}" -gt 0 ]; then
    verdict="$(join_by "${FAIL_REASONS[@]}")"
    echo "e2e-swarm-memory: FAIL - ${verdict}"
    exit 1
  fi
  if [ "${#INCONCLUSIVE_REASONS[@]}" -gt 0 ]; then
    verdict="$(join_by "${INCONCLUSIVE_REASONS[@]}")"
    echo "e2e-swarm-memory: INCONCLUSIVE - ${verdict}"
    exit 2
  fi
  echo "e2e-swarm-memory: PASS - every replica stayed at or under ${FAIL_MB} MB anonymous memory in every phase with no task restarts; load ${RATE_MB_S} MB/s per replica during the pause; every replica logged new 'Batch byte limit' lines while the collector was frozen"
  exit 0
}

# ---------------------------------------------------------------- phases

echo "e2e: phase schedule (${E2E_SCHEDULE_SECONDS}s): the collector's own failure scenarios run while load flows"
run_phase schedule "$E2E_SCHEDULE_SECONDS"

N0="$(answered_count)"
for s in $(seq 1 "$E2E_REPLICAS"); do
  read -r cid node <<<"$(slot_container "$s")" || true
  if [ -n "${cid:-}" ]; then BL_BEFORE[$s]="$(bl_count "$cid" "$node")"; fi
done

read -r MC_ID MC_NODE <<<"$(mock_container)" || true
if [ -z "${MC_ID:-}" ]; then
  INCONCLUSIVE_REASONS+=("no otlp-server container found on either node at pause time")
  finish
fi

echo "e2e: phase pause (${E2E_HANG_SECONDS}s): freezing the collector's container"
pause_start=$SECONDS
docker exec "$MC_NODE" docker pause "$MC_ID" >/dev/null 2>&1 \
  || { INCONCLUSIVE_REASONS+=("docker pause of the collector failed"); finish; }
status="$(mock_status)"
if ! printf '%s' "$status" | grep -q Paused; then
  sleep 2; status="$(mock_status)"
fi
if ! printf '%s' "$status" | grep -q Paused; then
  docker exec "$MC_NODE" docker unpause "$MC_ID" >/dev/null 2>&1 || true
  INCONCLUSIVE_REASONS+=("the collector pause did not take (status: '${status:-none}')")
  finish
fi
echo "e2e: collector frozen (status: $status)"

run_phase pause "$E2E_HANG_SECONDS"

N1="$(answered_count)"
ANSWERED_PAUSE=$((N1 - N0))
PAUSE_MEASURED=$((SECONDS - pause_start))
if [ "$PAUSE_MEASURED" -lt 1 ]; then PAUSE_MEASURED=1; fi
RATE_MB_S="$(awk -v a="$ANSWERED_PAUSE" -v b="$E2E_URI_BYTES" -v s="$PAUSE_MEASURED" \
              -v n="$E2E_REPLICAS" 'BEGIN{printf "%.1f", a*b/1048576/s/n}')"
for s in $(seq 1 "$E2E_REPLICAS"); do
  read -r cid node <<<"$(slot_container "$s")" || true
  if [ -n "${cid:-}" ]; then
    BL_AFTER[$s]="$(bl_count "$cid" "$node")"
    if [ -n "${BL_BEFORE[$s]:-}" ]; then
      BL_NEW[$s]=$((BL_AFTER[$s] - BL_BEFORE[$s]))
    fi
  fi
done
PAUSE_COMPLETED=1

docker exec "$MC_NODE" docker unpause "$MC_ID" >/dev/null 2>&1 \
  || { INCONCLUSIVE_REASONS+=("docker unpause of the collector failed"); finish; }
status="$(mock_status)"
if printf '%s' "$status" | grep -q Paused; then
  sleep 2; status="$(mock_status)"
fi
if printf '%s' "$status" | grep -q Paused; then
  INCONCLUSIVE_REASONS+=("the collector unpause did not take (status: '${status:-none}')")
  finish
fi

echo "e2e: phase recovered (${E2E_POST_SECONDS}s): the collector answers again"
run_phase recovered "$E2E_POST_SECONDS"

finish
