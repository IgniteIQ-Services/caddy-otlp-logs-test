#!/usr/bin/env bash
# leak-test.sh — swarm-level leak test for the OTLP log writer.
#
# Reproduces the report's scenario on a Docker swarm with the code of this
# checkout: steady request load through Caddy while the OTLP endpoint is up,
# then an export outage, then the endpoint back. The writer's memory must
# stay bounded through the outage; the report showed it grow until the 256M
# limit killed the container.
#
# The outage is an endpoint that accepts the connection and never answers
# (MOCK_HANG=1 on the mock OTLP service, switched on and off by this script
# with `docker service update --env-add/--env-rm`): every export attempt
# then runs into the writer's timeout, so the records that cannot be
# exported pile up in memory for the whole outage. An endpoint that refuses
# the connection (service scaled to 0) only holds what arrives during one
# retry cycle and cannot show the leak.
#
# Usage (from test-deployment/):
#   ./leak-test.sh            run the test (needs a usable Docker)
#   ./leak-test.sh selftest   check the script itself, no Docker needed
#
# Exit codes: 0 = no leak, 1 = leak, 2 = could not run. The last line the
# script prints on stdout is the RESULT line with its numbers.
#
# It builds its own two images (caddy-otlp-leak:test, mock-otlp-server-leak:
# test — they are reused by the next run and are never removed by this
# script) from a copy of the checkout without .git, because `docker stack
# deploy` never builds. It deploys its own stack (otlpleaktest) and touches
# no other stack, container, image or volume, and it never prunes anything.
# It initializes a swarm only if there is none, and leaves it only if it
# initialized it. The whole run ends within 20 minutes when the image layers
# are warm (the first build ever needs the network and takes longer).
#
# A Caddy task's memory comes from `docker stats --no-stream` (never from
# container inspection). The verdict catches both ways the leak shows: the
# growth of a Caddy task's memory beyond LEAK_THRESHOLD_MIB during the
# outage, taken per task against that task's own flat value with the
# endpoint up; and a Caddy task that was killed, replaced or is not running
# at the end. A sample that could not be taken counts as a failed sample
# and is never replaced by the last value; too many failed samples, fewer
# Caddy tasks than replicas, or a load too low to show the leak end with
# exit 2.
#
# Why the gate is 200 logs/s and the pad 2048 bytes (measured in Docker,
# the leak-test runs of 2026-12-15; growth = a task's highest outage
# memory minus its own flat value, per task; the rate is the run's steady
# rate, which a probe's reading only approximates — see check_load_rate):
#
#   writer        rate (logs/s)  pad    growth (MiB)   verdict the test gave
#   without fix   91             2048   79.6 / 79.8    under the threshold (the gate refuses the rate)
#   without fix   103            2048   97.8 / 98.7    under the threshold (the gate refuses the rate)
#   without fix   197            2048  167.1 / 168.4   LEAK
#   without fix   259            2048  157.0 / 169.8   LEAK
#   without fix   414            2048  187.8 / 190.3   LEAK
#   fixed         340            2048   36.2 / 34.6    NO-LEAK
#   fixed         252            8192   29.0 / 38.6    NO-LEAK
#
# The writer without the fix keeps records by number, not bytes, and grew
# about 0.33 MiB per log/s with the ~100-byte records the loader used to
# ask for, so the 128 MiB threshold was crossed only from about 390 logs/s
# on — while the same 32 loops measured 105 to 651 logs/s in ten runs. The
# loader therefore pads its URLs (LEAK_PAD_BYTES, 2048 bytes by default,
# each record about 2.1 KB): with them that writer grows 0.85 to 0.95 MiB
# per log/s and crosses the threshold from about 150 logs/s on. The rates
# below that crossing that the loader gives (91 and 103 in the table) sit
# below the gate, and the lowest rate measured above it, 197 logs/s, grew
# 167 and 168 MiB — 39 MiB beyond the threshold — so the load gate
# MIN_LOG_RATE=200 logs/s keeps every run that passes it in the range
# where that writer cannot stay under the threshold. These are the
# measurements of those runs, rechecked by the Docker runs made after
# every change here: the Docker run decides.
#
# The load the verdict rests on is measured before the outage (phase 1):
# after it the mock is a new task whose count starts at zero and takes
# the WAL backlog first, so a probe there can read several times the live
# load. The RESULT line's rate= is always the phase-1 gate's reading; the
# check before a NO-LEAK reads the new task's count alone (one task's
# count only grows: it can read high, never low) and ends the run
# COULD-NOT-RUN below the gate without changing rate=.
#
# What the gate means for the verdict: a rate below it ends the run
# COULD-NOT-RUN (exit 2), never NO-LEAK, naming the rate it measured and
# the gate — the leak cannot be shown at that rate. The gate is checked
# before the outage and again before a NO-LEAK verdict, so a rate that
# passed the first reading and is not met any more also ends the run
# COULD-NOT-RUN. The RESULT line names the last accepted gate reading
# (rate=) and the pad (pad=) in all three outcomes. A caddy task killed
# for memory — Docker replaces it — is a LEAK (exit 1, deadTaskRows
# named) whatever the samples managed to take; its slot keeps its highest
# outage sample, and samples that fail because the task is gone are a
# leak, not a failed run.

set -eu

STACK_NAME="otlpleaktest"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
COMPOSE_FILE="${SCRIPT_DIR}/docker-compose.leak-test.yml"
CADDYFILE="${SCRIPT_DIR}/Caddyfile"

OTLP_SERVICE="${STACK_NAME}_otlp-server"
CADDY_SERVICE="${STACK_NAME}_caddy"
LOADER_SERVICE="${STACK_NAME}_loader"

CADDY_IMAGE="caddy-otlp-leak:test"
OTLP_IMAGE="mock-otlp-server-leak:test"

# Tunables (all overridable from the environment).
CADDY_REPLICAS="${CADDY_REPLICAS:-2}"
DEPLOY_TIMEOUT="${DEPLOY_TIMEOUT:-240}"          # seconds for the tasks to come up
FLAT_TIMEOUT="${FLAT_TIMEOUT:-300}"              # seconds waiting for a flat baseline
FLAT_WINDOW="${FLAT_WINDOW:-6}"                  # consecutive samples that count as flat
FLAT_TOLERANCE_MIB="${FLAT_TOLERANCE_MIB:-8}"
SAMPLE_INTERVAL="${SAMPLE_INTERVAL:-10}"
LOAD_PROBE_SECONDS="${LOAD_PROBE_SECONDS:-15}"   # two mock readings this far apart
MIN_LOG_RATE="${MIN_LOG_RATE:-200}"              # logs/s the mock must receive, both tasks: below the gate the
                                                 # run ends COULD-NOT-RUN (exit 2), never NO-LEAK — with the
                                                 # 2048-byte pad the writer without the fix grows 0.85 to
                                                 # 0.95 MiB per log/s and crosses LEAK_THRESHOLD_MIB from
                                                 # about 150 logs/s on, so 200 keeps every passing run at
                                                 # least 39 MiB beyond it (197 logs/s grew 167 and 168 MiB;
                                                 # see the table in the header)
LOAD_PROBE_ATTEMPTS="${LOAD_PROBE_ATTEMPTS:-3}"  # a low reading is probed again, this many times at most
LEAK_PAD_BYTES="${LEAK_PAD_BYTES:-2048}"         # bytes of pad in the loader's URLs (the compose file
                                                 # interpolates the same variable for the loader; the
                                                 # script uses it only for the RESULT line's pad= field)
OUTAGE_DURATION="${OUTAGE_DURATION:-210}"        # seconds with the endpoint hanging
OUTAGE_SAMPLE_INTERVAL="${OUTAGE_SAMPLE_INTERVAL:-15}"
OTLP_CONVERGE_TIMEOUT="${OTLP_CONVERGE_TIMEOUT:-90}"
RECOVERY_WAIT="${RECOVERY_WAIT:-90}"
# 128 MiB: high enough that the fixed writer's normal retention (32 MiB of
# records plus the Go runtime's larger resident set: 64-66 MiB of growth in
# the recorded runs) is not a leak, low enough that the writer without the
# fix (206-217 MiB of growth) cannot pass. 64 MiB, the earlier default, was
# below the fixed writer's growth: a repaired peak reading would have
# reported the fixed writer as a leak.
LEAK_THRESHOLD_MIB="${LEAK_THRESHOLD_MIB:-128}"
MAX_FAILED_SAMPLES="${MAX_FAILED_SAMPLES:-3}"    # per phase
CLEANUP_DEADLINE="${CLEANUP_DEADLINE:-150}"      # seconds to tear the stack down

INITIALIZED_SWARM=0
DEPLOYED=0
CLEANING_UP=0
RUNROOT=""
WORK=""
SAMPLES_LOG=""
FAILED_THIS_PHASE=0
LOAD_RATE=""      # the last rate a probe measured
RUN_RATE=""       # the reading of the last accepted gate probe before the outage (the RESULT line's rate=)
LOAD_RATE_AFTER="" # the last rate a probe measured after the outage (the gate check before a NO-LEAK)

log() { printf '[leak-test] %s\n' "$*"; }
err() { printf '[leak-test] ERROR: %s\n' "$*" >&2; }

# ---------------------------------------------------------------- parsing

# mem_field_to_mib <usage> — "205.8MiB / 256MiB" (or "1.023GiB", "512KiB",
# "734B") to MiB on stdout. docker stats prints the value and its unit with
# no space between them and bases every unit on 1024. Returns 1 when the
# field cannot be parsed (the caller counts that as a failed sample).
mem_field_to_mib() {
    local usage num unit
    usage="${1%% *}"                 # drop " / 256MiB" when present
    num="${usage%%[A-Za-z]*}"        # value ends at the first letter
    unit="$(printf '%s' "${usage#"$num"}" | tr -d 'iI' | tr '[:lower:]' '[:upper:]')"
    num="${num//,/}"                 # some locales group thousands with a comma
    case "$num" in
        ''|*[!0-9.]*) return 1 ;;
    esac
    case "$unit" in
        B)  awk -v v="$num" 'BEGIN { printf "%.6f", v / 1048576 }' ;;
        KB) awk -v v="$num" 'BEGIN { printf "%.6f", v / 1024 }' ;;
        MB) awk -v v="$num" 'BEGIN { printf "%.3f", v }' ;;
        GB) awk -v v="$num" 'BEGIN { printf "%.3f", v * 1024 }' ;;
        TB) awk -v v="$num" 'BEGIN { printf "%.3f", v * 1048576 }' ;;
        *)  return 1 ;;
    esac
}

# slot_of_name <container-name> — "otlpleaktest_caddy.1.abc" -> "1" (the
# replica slot; it survives task replacements, the suffix does not).
slot_of_name() {
    local n="$1"
    n="${n#*"${STACK_NAME}_caddy."}"
    printf '%s' "${n%%.*}"
}

# dead_task_rows — reads `docker service ps` rows (name<TAB>desired=<TAB>
# current=<TAB>error=) on stdin, prints the rows of tasks that are not
# running now (killed, failed, shut down: replaced).
dead_task_rows() {
    awk -F'\t' '{ cur = $3; sub(/^current=/, "", cur); cur = substr(cur, 1, 7); if (cur != "Running") print }'
}

# growth_is_leak <flat-mib> <peak-mib> <threshold-mib> — a task's memory
# grew beyond the threshold during the outage against its own flat value.
growth_is_leak() {
    awk -v p="$2" -v f="$1" -v t="$3" 'BEGIN { exit !(p - f > t) }'
}

# ------------------------------------------------------------- bookkeeping

update_max() { # <slot> <mib> — keep the highest outage sample per slot
    local f="${WORK}/outagemax.$1" cur="$2" old
    if [ -s "$f" ]; then
        old="$(tail -1 "$f")"
        if awk -v a="$cur" -v b="$old" 'BEGIN { exit !(a > b) }'; then
            printf '%s\n' "$cur" > "$f"
        fi
    else
        printf '%s\n' "$cur" > "$f"
    fi
}

# update_outage_peaks <sample-file> — read the four columns take_sample
# writes (slot, MiB, the raw MemUsage text, the percent) and keep the
# highest outage sample per slot. Reading only two of the four columns made
# the rest of the line the "number" (mib held
# `227.300<TAB>227.3MiB / 256MiB<TAB>88.80%`), so update_max's comparison
# compared strings: `227.3...` sorts before `60.71...`, the first sample
# stayed the "peak" and every run was reported NO-LEAK.
update_outage_peaks() {
    local slot mib
    while IFS=$'\t' read -r slot mib _; do
        [ -n "$slot" ] || continue
        update_max "$slot" "$mib"
    done < "$1"
}

slot_is_flat() { # <slot> — last FLAT_WINDOW samples within FLAT_TOLERANCE_MIB
    local f="${WORK}/hist.flat.$1"
    [ -s "$f" ] || return 1
    tail -"$FLAT_WINDOW" "$f" | awk -v t="$FLAT_TOLERANCE_MIB" -v w="$FLAT_WINDOW" '
        NR == 1 { min = $1; max = $1 }
        { if ($1 < min) min = $1; if ($1 > max) max = $1 }
        END { exit !(NR == w && max - min <= t) }'
}

# take_sample <phase> <elapsed-s> — one docker stats pass over the running
# caddy task containers. Returns 0 when every replica answered with a
# parsable value; 1 otherwise (a failed sample: counted, never faked).
take_sample() {
    local phase="$1" t="$2" ids out count name usage perc slot mib
    ids="$(docker ps -q --filter "label=com.docker.swarm.service.name=${CADDY_SERVICE}" 2>/dev/null)" || return 1
    [ -n "$ids" ] || return 1
    out="$(docker stats --no-stream --format '{{.Name}}\t{{.MemUsage}}\t{{.MemPerc}}' $ids 2>/dev/null)" || return 1
    count="$(printf '%s\n' "$out" | grep -c . || true)"
    [ "$count" -eq "$CADDY_REPLICAS" ] || return 1
    # parse every line first: a sample that cannot be taken fully is a
    # failed sample, never a partially recorded one
    : > "${WORK}/sample.now"
    while IFS=$'\t' read -r name usage perc; do
        [ -n "$name" ] || continue
        slot="$(slot_of_name "$name")"
        mib="$(mem_field_to_mib "$usage")" || return 1
        printf '%s\t%s\t%s\t%s\n' "$slot" "$mib" "$usage" "$perc" >> "${WORK}/sample.now"
    done <<EOF
$out
EOF
    # record and print only complete samples
    while IFS=$'\t' read -r slot mib usage perc; do
        printf '%s\n' "$mib" >> "${WORK}/hist.${phase}.${slot}"
        printf 'SAMPLE %s t=%ss caddy.%s mem=%sMiB (%s, %s)\n' "$phase" "$t" "$slot" "$mib" "$usage" "$perc" | tee -a "$SAMPLES_LOG"
    done < "${WORK}/sample.now"
    return 0
}

# note_failed_sample <phase> — count it, and stop the run when there are
# too many: the test must not pass because it measured nothing.
note_failed_sample() {
    FAILED_THIS_PHASE=$((FAILED_THIS_PHASE + 1))
    log "sample FAILED (${1}, ${FAILED_THIS_PHASE}/${MAX_FAILED_SAMPLES} allowed)"
    if [ "$FAILED_THIS_PHASE" -gt "$MAX_FAILED_SAMPLES" ]; then
        local dead
        dead="$(caddy_task_rows | dead_task_rows | grep -c . || true)"
        if [ "$dead" -gt 0 ]; then
            # the samples fail because the task is gone — killed for memory
            # and replaced: that is the leak itself, not a failed run
            leak_run "too many failed memory samples in phase ${1}: ${dead} caddy task row(s) not Running (a task killed for memory is a leak)"
        fi
        fail_run "too many failed memory samples in phase ${1}"
    fi
}

caddy_task_rows() {
    docker service ps "$CADDY_SERVICE" --no-trunc \
        --format '{{.Name}}\tdesired={{.DesiredState}}\tcurrent={{.CurrentState}}\terror={{.Error}}' 2>/dev/null || true
}

mock_logs_count() { # logs the mock received, from its latest [STATS] line
    # 2>&1: a container's stderr lines arrive on the command's own stderr
    # (the mock's [OTLP] lines are log.Println); dropping that stream loses
    # them before the grep.
    docker service logs --tail 6 "$OTLP_SERVICE" 2>&1 \
        | grep -o 'Logs: [0-9]*' | tail -1 | grep -o '[0-9]*$' || true
}

# otlp_task_logs <task-id> [tail] — the service log lines of ONE task of
# the mock OTLP service. `docker service logs` prefixes every line with the
# task's name (otlpleaktest_otlp-server.1.<task-id>@node), and the service's
# last lines are not the current task's: the script restarts the service
# with `docker service update`, and the old task's lines (its shutdown, its
# [STATS] tickers) stay in the log. Filter on the task id the service ps
# listing gave.
otlp_task_logs() {
    # 2>&1, for the same reason as mock_logs_count: the MOCK_HANG=1 startup
    # line the outage is confirmed by is a container stderr line.
    docker service logs --tail "${2:-20}" "$OTLP_SERVICE" 2>&1 | grep -F "$1" || true
}

# mock_logs_count_of_task <task-id> — Logs: N from that task's latest
# [STATS] line (the mock prints one every 10 s).
mock_logs_count_of_task() {
    otlp_task_logs "$1" 40 | grep -F '[STATS]' | tail -1 \
        | grep -o 'Logs: [0-9]*' | grep -o '[0-9]*$' || true
}

# diagnostics — everything needed to understand the outcome; safe to call
# on any exit path (never fails, never fakes a number). Stderr only: the
# RESULT line must be the last line the script prints on stdout.
diagnostics() {
    set +e
    {
    echo '--- memory samples, in order'
    if [ -n "$SAMPLES_LOG" ] && [ -s "$SAMPLES_LOG" ]; then cat "$SAMPLES_LOG"; else echo '(no samples taken)'; fi
    echo '--- caddy service tasks (state and error)'
    if [ "$DEPLOYED" -eq 1 ]; then caddy_task_rows; else echo '(stack was never deployed)'; fi
    echo '--- logs the mock OTLP server received (latest [STATS] line)'
    if [ "$DEPLOYED" -eq 1 ]; then
        if [ -n "${MOCK_TASK_AFTER:-}" ]; then
            otlp_task_logs "$MOCK_TASK_AFTER" 40 | grep -F '[STATS]' | tail -1 | cut -c1-200
            [ -n "$(mock_logs_count_of_task "$MOCK_TASK_AFTER")" ] \
                || echo "(no [STATS] line of the mock task ${MOCK_TASK_AFTER} found)"
        else
            docker service logs --tail 4 "$OTLP_SERVICE" 2>&1 | grep '\[STATS\]' | tail -1 | cut -c1-200
            [ -n "$(mock_logs_count)" ] || echo '(no [STATS] line found)'
        fi
    else
        echo '(stack was never deployed)'
    fi
    echo '--- caddy logs, last 12 lines'
    if [ "$DEPLOYED" -eq 1 ]; then docker service logs --tail 12 "$CADDY_SERVICE" 2>&1 | cut -c1-300; fi
    echo '--- loader failures since the outage began'
    if [ "$DEPLOYED" -eq 1 ] && [ -n "${OUTAGE_SINCE:-}" ]; then
        # the loader's wget -q prints nothing on success, so every line it
        # prints is a failure; print the count only (the last lines alone
        # read like a failed load even when the load never stopped)
        local loader_failures
        # 2>&1 again: the loader's wget errors are the loader container's
        # stderr; dropped, the count is 0 in every run.
        loader_failures="$(docker service logs --since "$OUTAGE_SINCE" "$LOADER_SERVICE" 2>&1 \
            | grep -c -F 'wget' || true)"
        echo "loaderFailuresSinceOutage=${loader_failures} (since ${OUTAGE_SINCE})"
    fi
    } 1>&2
    set -e
}

# numbers_so_far — the per-slot flat/peak/final numbers for the RESULT line.
numbers_so_far() {
    local slot flat peak growth out="" n
    for f in "${WORK}"/hist.flat.*; do
        [ -e "$f" ] || continue
        slot="${f##*.}"
        flat="$(tail -1 "$f")"
        peak="$flat"
        [ -s "${WORK}/outagemax.$slot" ] && peak="$(tail -1 "${WORK}/outagemax.$slot")"
        growth="$(awk -v a="$peak" -v b="$flat" 'BEGIN { printf "%.1f", a - b }')"
        out="${out}caddy.${slot} flat=${flat}MiB outagePeak=${peak}MiB growth=${growth}MiB; "
    done
    [ -n "$out" ] || out="(no per-task numbers) "
    printf '%s' "$out"
}

fail_run() { # could not run: exit 2, with every number the run did get
    err "$1"
    diagnostics
    printf 'RESULT: COULD-NOT-RUN exit=2 — rate=%slogs/s pad=%s; %s; %sfailedSamples=%s; mockLogsReceived=%s\n' \
        "${RUN_RATE:-${LOAD_RATE:-unknown}}" "$LEAK_PAD_BYTES" "$1" "$(numbers_so_far)" \
        "${FAILED_THIS_PHASE:-0}" "$(mock_logs_count || echo unknown)"
    exit 2
}

leak_run() { # a leak was shown: exit 1, with every number the run did get
    err "$1"
    diagnostics
    printf 'RESULT: LEAK exit=1 — rate=%slogs/s pad=%s; %s%sdeadTaskRows=%s; failedSamples=%s; mockLogsAfterOutage=%s mockTask=%s\n' \
        "${RUN_RATE:-${LOAD_RATE:-unknown}}" "$LEAK_PAD_BYTES" "$1" "$(numbers_so_far)" \
        "$(caddy_task_rows | dead_task_rows | grep -c . || true)" "${FAILED_THIS_PHASE:-0}" \
        "${MOCK_LOGS_AFTER_OUTAGE:-unknown}" "${MOCK_TASK_AFTER:-none}"
    exit 1
}

# ----------------------------------------------------------------- cleanup

cleanup() {
    local rc="$?"
    [ "${CLEANING_UP:-0}" -eq 1 ] && return
    CLEANING_UP=1
    {
        if [ "$DEPLOYED" -eq 1 ]; then
            printf '[leak-test] cleanup: removing stack %s (deadline %ss)\n' "$STACK_NAME" "$CLEANUP_DEADLINE" >&2
            docker stack rm "$STACK_NAME" >/dev/null 2>&1 || true
            local deadline=$((SECONDS + CLEANUP_DEADLINE))
            while [ "$SECONDS" -lt "$deadline" ]; do
                if ! docker stack ls --format '{{.Name}}' 2>/dev/null | grep -qx "$STACK_NAME" \
                    && ! docker network ls --format '{{.Name}}' 2>/dev/null | grep -qx "${STACK_NAME}_otlp-leak-net" \
                    && ! docker config ls --format '{{.Name}}' 2>/dev/null | grep -qx "${STACK_NAME}_caddyfile" \
                    && [ "$(docker ps -aq --filter "label=com.docker.stack.namespace=${STACK_NAME}" 2>/dev/null | grep -c . || true)" -eq 0 ] \
                    && [ "$(docker volume ls -q --filter "label=com.docker.stack.namespace=${STACK_NAME}" 2>/dev/null | grep -c . || true)" -eq 0 ]; then
                    break
                fi
                sleep 3
            done
            if docker stack ls --format '{{.Name}}' 2>/dev/null | grep -qx "$STACK_NAME" \
                || [ "$(docker ps -aq --filter "label=com.docker.stack.namespace=${STACK_NAME}" 2>/dev/null | grep -c . || true)" -gt 0 ]; then
                err "stack ${STACK_NAME} (or its containers) did not disappear within ${CLEANUP_DEADLINE}s"
            fi
        fi
        if [ "$INITIALIZED_SWARM" -eq 1 ]; then
            printf '[leak-test] cleanup: leaving the swarm this script initialized\n' >&2
            docker swarm leave --force >/dev/null 2>&1 || true
        fi
        if [ -n "$RUNROOT" ] && [ -f "${RUNROOT}/.otlpleaktest-runroot" ]; then
            # the directory this run created (marker checked): the build
            # copy without .git and the samples; nothing else ever lives there
            rm -rf "${RUNROOT:?}"
        fi
    } || true
    exit "$rc"
}

# ------------------------------------------------------------- selftest

# recorded_run_samples <run> — the SAMPLE lines of one recorded run
# (leak-test-recorded-samples.txt: the lead's two Docker runs of this
# test, copied verbatim from their logs, which the file names).
recorded_run_samples() {
    awk -v run="$1" '
        /^# run / { cur = $3; sub(/:$/, "", cur) }
        cur == run && /^SAMPLE / { print }' "${SCRIPT_DIR}/leak-test-recorded-samples.txt"
}

# selftest_recorded_run <run> <slot> <flat-mib> <peak-mib> <leak|no-leak> — feed the
# recorded SAMPLE lines of one run through exactly the code the Docker run
# uses: the docker stats field is parsed by mem_field_to_mib, the sample
# file is written with take_sample's four columns, the peak is kept by
# update_outage_peaks (the reading that once stopped at the second column),
# the growth is judged by growth_is_leak at the default threshold, and the
# numbers are checked against the run's own recorded samples.
# Uses $selftmp (from selftest) as scratch and sets WORK for update_max.
selftest_recorded_run() {
    local run="$1" slot="$2" want_flat="$3" want_peak="$4" want_leak="$5"
    local dir="${selftmp}/${run}.${slot}" line phase rslot usage perc mib flat peak
    mkdir -p "$dir"
    : > "${dir}/sample.now"
    while IFS= read -r line; do
        phase="$(printf '%s' "$line" | sed -n 's/^SAMPLE \([a-z]*\) t=.*/\1/p')"
        rslot="$(printf '%s' "$line" | sed -n 's/^SAMPLE [a-z]* t=[0-9]*s caddy\.\([0-9]*\) mem=.*/\1/p')"
        usage="$(printf '%s' "$line" | sed -n 's/^SAMPLE [a-z]* t=[0-9]*s caddy\.[0-9]* mem=[0-9.]*MiB (\([^,)]*\), .*/\1/p')"
        perc="$(printf '%s' "$line" | sed -n 's/^SAMPLE [a-z]* t=[0-9]*s caddy\.[0-9]* mem=[0-9.]*MiB ([^,)]*, \([0-9.]*%\)).*/\1/p')"
        mib="$(mem_field_to_mib "$usage")" || { err "recorded line did not parse: ${line}"; return 1; }
        if [ "$phase" = flat ]; then
            printf '%s\n' "$mib" >> "${dir}/hist.flat.${rslot}"
        else
            printf '%s\t%s\t%s\t%s\n' "$rslot" "$mib" "$usage" "$perc" >> "${dir}/sample.now"
        fi
    done < <(recorded_run_samples "$run")
    [ -s "${dir}/hist.flat.${slot}" ] || { err "no recorded flat sample for run ${run} caddy.${slot}"; return 1; }
    [ -s "${dir}/sample.now" ] || { err "no recorded outage samples for run ${run}"; return 1; }
    WORK="$dir"
    update_outage_peaks "${dir}/sample.now"
    flat="$(tail -1 "${dir}/hist.flat.${slot}")"
    peak="$(tail -1 "${dir}/outagemax.${slot}")"
    awk -v a="$flat" -v b="$want_flat" 'BEGIN { d = a - b; if (d < 0) d = -d; exit !(d < 0.05) }' \
        || { err "run ${run} caddy.${slot}: flat parsed as ${flat}, the run recorded ${want_flat}"; return 1; }
    awk -v a="$peak" -v b="$want_peak" 'BEGIN { d = a - b; if (d < 0) d = -d; exit !(d < 0.05) }' \
        || { err "run ${run} caddy.${slot}: outage peak kept as ${peak}, the run's highest sample is ${want_peak}"; return 1; }
    if [ "$want_leak" = leak ]; then
        growth_is_leak "$flat" "$peak" "$LEAK_THRESHOLD_MIB" \
            || { err "run ${run} caddy.${slot}: growth $(awk -v a="$peak" -v b="$flat" 'BEGIN { printf "%.1f", a - b }') MiB must be a leak at the ${LEAK_THRESHOLD_MIB} MiB threshold"; return 1; }
    else
        if growth_is_leak "$flat" "$peak" "$LEAK_THRESHOLD_MIB"; then
            err "run ${run} caddy.${slot}: growth $(awk -v a="$peak" -v b="$flat" 'BEGIN { printf "%.1f", a - b }') MiB must not be a leak at the ${LEAK_THRESHOLD_MIB} MiB threshold"
            return 1
        fi
    fi
    log "selftest: run ${run} caddy.${slot}: flat=${flat} peak=${peak} (${want_leak}) ok"
    return 0
}

selftest() {
    local bad=0 mib selftmp

    log 'selftest: files'
    [ -f "$COMPOSE_FILE" ] || { err "missing $COMPOSE_FILE"; bad=1; }
    [ -f "$CADDYFILE" ] || { err "missing $CADDYFILE"; bad=1; }
    [ -f "${SCRIPT_DIR}/mock-otlp-server/main.go" ] || { err "missing mock-otlp-server/main.go"; bad=1; }
    [ -f "${SCRIPT_DIR}/leak-test-recorded-samples.txt" ] \
        || { err "missing leak-test-recorded-samples.txt (the lead's recorded runs)"; bad=1; }
    grep -q 'endpoint otlp-server:4317' "$CADDYFILE" \
        || { err "$CADDYFILE does not use endpoint otlp-server:4317"; bad=1; }
    grep -q 'MOCK_DISABLE_SCENARIOS=1' "$COMPOSE_FILE" \
        || { err "$COMPOSE_FILE must disable the mock's built-in scenarios"; bad=1; }
    grep -q 'MOCK_HANG' "${SCRIPT_DIR}/mock-otlp-server/main.go" \
        || { err "the mock server has no MOCK_HANG switch"; bad=1; }

    # every `$` in the compose file (outside comments) must be `docker stack
    # deploy`'s `$$` escape, or compose interpolates it before swarm sees it;
    # the one `$` compose itself must interpolate is the pad's length
    if sed 's/#.*//' "$COMPOSE_FILE" | sed 's/\$\$//g; s/\${LEAK_PAD_BYTES:-[0-9]*}//g' | grep -q '\$'; then
        err "$COMPOSE_FILE has a \$ that is neither written \$\$ nor the \${LEAK_PAD_BYTES:-N} interpolation"
        bad=1
    fi
    if sed 's/#.*//' "$COMPOSE_FILE" | grep -qE '^\s*ports:'; then
        err "$COMPOSE_FILE publishes a port (the routing mesh binds every interface)"
        bad=1
    fi

    log 'selftest: docker stats parsing (recorded lines of a real run)'
    # recorded from `docker stats --no-stream` on the swarm of the report:
    # value and unit with no space between them, and the limit after " / "
    mib="$(mem_field_to_mib '205.8MiB / 256MiB')" || { err '205.8MiB / 256MiB did not parse'; bad=1; }
    awk -v v="${mib:-0}" 'BEGIN { exit !(v > 1.0) }' \
        || { err "205.8MiB parsed as ${mib:-} MiB (the old parser returned 0.0)"; bad=1; }
    awk -v v="${mib:-0}" 'BEGIN { exit !(v > 205.75 && v < 205.85) }' \
        || { err "205.8MiB parsed as ${mib:-} MiB, want 205.8"; bad=1; }
    mib="$(mem_field_to_mib '85.3MiB / 256MiB')" || bad=1
    awk -v v="${mib:-0}" 'BEGIN { exit !(v > 85.25 && v < 85.35) }' || { err "85.3MiB parsed as ${mib:-}"; bad=1; }
    mib="$(mem_field_to_mib '1.023GiB / 256MiB')" || bad=1
    awk -v v="${mib:-0}" 'BEGIN { exit !(v > 1047.5 && v < 1047.6) }' || { err "1.023GiB parsed as ${mib:-}"; bad=1; }
    mib="$(mem_field_to_mib '512KiB / 256MiB')" || bad=1
    awk -v v="${mib:-0}" 'BEGIN { exit !(v > 0.49 && v < 0.51) }' || { err "512KiB parsed as ${mib:-}"; bad=1; }
    mib="$(mem_field_to_mib '734B / 256MiB')" || bad=1
    awk -v v="${mib:-0}" 'BEGIN { exit !(v > 0.0006 && v < 0.0008) }' || { err "734B parsed as ${mib:-}"; bad=1; }
    if mem_field_to_mib 'garbage' >/dev/null 2>&1; then
        err 'garbage must not parse'; bad=1
    fi
    [ "$(slot_of_name 'otlpleaktest_caddy.2.8qy2851v2pymb74r8xf141riu')" = '2' ] \
        || { err 'slot_of_name of a recorded container name failed'; bad=1; }
    mib="$(mem_field_to_mib '227.3MiB / 256MiB')" || bad=1
    awk -v v="${mib:-0}" 'BEGIN { exit !(v > 227.25 && v < 227.35) }' || { err "227.3MiB parsed as ${mib:-}"; bad=1; }
    mib="$(mem_field_to_mib '104MiB / 256MiB')" || bad=1
    awk -v v="${mib:-0}" 'BEGIN { exit !(v > 103.95 && v < 104.05) }' || { err "104MiB parsed as ${mib:-}"; bad=1; }

    log 'selftest: recorded runs through the sample reading, the peak and the verdict'
    # the recorded SAMPLE lines of the lead's two Docker runs (rev: the
    # writer without the fix; tip: the fixed writer) go through the same
    # parsing, sample file, peak-keeping and verdict as a live run; the
    # peaks are each run's highest recorded sample (rev 227.3/235.4 MiB at
    # 88-92% of the 256M limit, growth 206.1/216.5 MiB -> LEAK; tip
    # 105.0/106.4 MiB at 41%, growth 64.3/65.4 MiB -> NO-LEAK)
    selftmp="$(mktemp -d "${TMPDIR:-/tmp}/leak-test-selftest.XXXXXX")"
    selftest_recorded_run rev 1 21.240 227.300 leak || bad=1
    selftest_recorded_run rev 2 18.900 235.400 leak || bad=1
    selftest_recorded_run tip 1 40.690 105.000 no-leak || bad=1
    selftest_recorded_run tip 2 40.990 106.400 no-leak || bad=1

    log 'selftest: the flat gate needs a full FLAT_WINDOW of samples within the tolerance'
    local flatdir="${selftmp}/flatgate" saved_work="${WORK:-}"
    mkdir -p "$flatdir"
    WORK="$flatdir"
    # a slot whose samples still rise beyond the tolerance is not flat,
    # however many there are
    printf '20.0\n30.0\n40.0\n50.0\n60.0\n70.0\n' > "${flatdir}/hist.flat.1"
    if slot_is_flat 1; then err 'a slot whose samples still rise counted as flat'; bad=1; fi
    # fewer than FLAT_WINDOW samples are not flat either: one early sample
    # must not decide the phase on its own
    printf '20.0\n20.1\n' > "${flatdir}/hist.flat.2"
    if slot_is_flat 2; then err "${FLAT_WINDOW} samples are required; two counted as flat"; bad=1; fi
    # a full window of samples all within the tolerance is flat
    printf '20.0\n20.5\n21.0\n20.2\n20.8\n20.4\n' > "${flatdir}/hist.flat.3"
    slot_is_flat 3 || { err 'a full window within the tolerance did not count as flat'; bad=1; }
    WORK="$saved_work"
    rm -rf "${selftmp:?}"

    log 'selftest: verdict, both sides (the recorded runs above judge it)'

    log 'selftest: task rows (killed, replaced or not running)'
    local dead
    dead="$(printf '%s\n' \
        'otlpleaktest_caddy.1	desired=Running	current=Running 5 minutes ago	error=' \
        'otlpleaktest_caddy.2	desired=Running	current=Running 5 minutes ago	error=' \
        | dead_task_rows | grep -c . || true)"
    [ "$dead" -eq 0 ] || { err "running rows counted as dead: $dead"; bad=1; }
    dead="$(printf '%s\n' \
        'otlpleaktest_caddy.1	desired=Running	current=Running 5 minutes ago	error=' \
        'otlpleaktest_caddy.1.5	desired=Running	current=Failed 40 seconds ago	error=task: non-zero exit (137)' \
        | dead_task_rows | grep -c . || true)"
    [ "$dead" -eq 1 ] || { err "a Failed task row was not counted (got $dead)"; bad=1; }

    log "selftest: a container's stderr reaches the greps (stub docker)"
    # The real service-logs command writes a container's stderr lines on
    # its own stderr and its stdout lines on stdout: the mock's [OTLP]
    # lines (among them the MOCK_HANG=1 startup line, printed with
    # log.Println) and the loader's wget errors are stderr, the mock's
    # [STATS] are stdout. A script line that drops that stream never sees
    # the outage confirmed and counts no loader failure. The stub below
    # replays recorded lines of a real run on the streams the real command
    # uses; with the stream dropped both checks below fail.
    local stubdir saved_path diag got
    stubdir="$(mktemp -d "${TMPDIR:-/tmp}/leak-test-stub.XXXXXX")"
    cat >"${stubdir}/docker" <<'STUB'
#!/usr/bin/env bash
# A stub of docker for the selftest. It does what the real command does
# for the stream that matters: a container's stderr lines come out of the
# command's own stderr, its stdout lines out of stdout.
set -u
d="$(dirname "$0")"
if [ "${1:-}" = service ] && [ "${2:-}" = ps ]; then
    # the service name is the first argument after `ps` that is neither an
    # option nor an option's value (--format takes one)
    svc=""
    skip=0
    for a in "${@:3}"; do
        if [ "$skip" = 1 ]; then skip=0; continue; fi
        case "$a" in
            --format) skip=1 ;;
            --*) : ;;
            *) svc="$a"; break ;;
        esac
    done
    if [ "$svc" = otlpleaktest_caddy ]; then
        # with a .caddydead file next to this stub, slot 1 also has a
        # replaced task row that died with exit 137 (an OOM kill)
        printf '%s\n' \
            'otlpleaktest_caddy.1	desired=Running	current=Running 5 minutes ago	error='
        if [ -f "${d}/.caddydead" ]; then
            printf '%s\n' \
                'otlpleaktest_caddy.1.5	desired=Running	current=Failed 40 seconds ago	error=task: non-zero exit (137)'
        fi
        printf '%s\n' \
            'otlpleaktest_caddy.2	desired=Running	current=Running 5 minutes ago	error='
    fi
    exit 0
fi
if [ "${1:-}" != service ] || [ "${2:-}" != logs ]; then exit 0; fi
svc="${@: -1}"
case "$svc" in
otlpleaktest_otlp-server)
    # with a .logsvalues file next to this stub, the [STATS] Logs value is
    # that file's next line (one per call, the last repeats): a scripted
    # count the load gate can be driven with. Without it, a fixed count.
    n=1187
    if [ -f "${d}/.logsvalues" ]; then
        c="$(cat "${d}/.calls" 2>/dev/null || printf '0\n')"
        c=$((c + 1))
        printf '%s\n' "$c" > "${d}/.calls"
        n="$(awk -v c="$c" 'NR <= c { n = $1 } END { print n + 0 }' "${d}/.logsvalues")"
    fi
    printf '%s\n' \
        "otlpleaktest_otlp-server.1.stubold00@docker-desktop    | [STATS] Requests: 12 | Logs: 9 | Errors: 0 | Last: 11:58:01 | Rate: 0.08 req/s"
    printf '%s\n' \
        'otlpleaktest_otlp-server.1.stubotlp01@docker-desktop    | [OTLP] Mock OTLP server listening on :4317' \
        'otlpleaktest_otlp-server.1.stubotlp01@docker-desktop    | [OTLP] MOCK_HANG=1: accepting connections and never answering' >&2
    printf '%s\n' \
        "otlpleaktest_otlp-server.1.stubotlp01@docker-desktop    | [STATS] Requests: 1234 | Logs: ${n} | Errors: 0 | Last: 12:04:05 | Rate: 1.20 req/s"
    ;;
otlpleaktest_loader)
    printf '%s\n' \
        "otlpleaktest_loader.1.stubload01@docker-desktop    | wget: bad address 'caddy:80'" \
        "otlpleaktest_loader.1.stubload01@docker-desktop    | wget: bad address 'caddy:80'" >&2
    ;;
esac
exit 0
STUB
    chmod +x "${stubdir}/docker"
    saved_path="$PATH"
    PATH="${stubdir}:${PATH}"
    if confirm_outage stubotlp01; then :; else
        err 'confirm_outage found no MOCK_HANG=1 startup line of the stub mock task: the line is a container stderr line, and it reaches the grep only when the stream is kept'
        bad=1
    fi
    got="$(mock_logs_count_of_task stubotlp01)"
    [ "$got" = 1187 ] \
        || { err "the mock's [STATS] count of the stub task read as '${got:-none}', want 1187"; bad=1; }
    DEPLOYED=1
    OUTAGE_SINCE='2026-12-15T12:00:00Z'
    MOCK_TASK_AFTER=stubotlp01
    diag="$(diagnostics 2>&1)"
    got="$(printf '%s\n' "$diag" | sed -n 's/.*loaderFailuresSinceOutage=\([0-9]*\).*/\1/p')"
    awk -v v="${got:-0}" 'BEGIN { exit !(v > 0) }' \
        || { err "loader failures since the outage counted as ${got:-none} from the stub's wget errors on the container stderr (must be above 0)"; bad=1; }
    log 'selftest: the load gate probes again before giving up (stub docker)'
    # A [STATS reading is only as fresh as the mock's last 10 s ticker, so
    # the true window between two readings is 5 to 25 s while the rate
    # divides by the probe length: one unlucky pair reads about half the
    # true rate (a Docker run measured 98 logs/s at a true ~210 and the
    # run ended COULD-NOT-RUN before the outage began). The gate must
    # probe again and pass when a later probe reads the true rate, and
    # still fail when the rate never reaches the minimum.
    local rc out
    rm -f "${stubdir}/.calls"
    printf '%s\n' 1000 1050 2000 2500 > "${stubdir}/.logsvalues"
    LOAD_PROBE_SECONDS=1
    MIN_LOG_RATE=200
    LOAD_PROBE_ATTEMPTS=2
    rc=0
    out="$(check_load_rate 2>&1)" || rc=$?
    if [ "$rc" -eq 0 ] && printf '%s\n' "$out" | grep -q 'probe 2 of 2'; then :; else
        err "the load gate did not probe again on a low reading and pass (rc=${rc}, output: $(printf '%s' "$out" | tr '\n' ' '))"
        bad=1
    fi
    rm -f "${stubdir}/.calls"
    printf '%s\n' 3000 3000 3000 3000 > "${stubdir}/.logsvalues"
    rc=0
    out="$(check_load_rate 2>&1)" || rc=$?
    if [ "$rc" -ne 0 ] && printf '%s\n' "$out" | grep -q 'probe 2 of 2'; then :; else
        err "a load that never reaches the minimum must fail the gate only after the last probe (rc=${rc}, output: $(printf '%s' "$out" | tr '\n' ' '))"
        bad=1
    fi
    log 'selftest: the verdict (stub docker): a dead task is LEAK, a rate below the gate after the outage is COULD-NOT-RUN, a good rate is NO-LEAK'
    # the numbers of the run that answered NO-LEAK with the leak present
    # (197 logs/s: growth 53.7/53.3 MiB, under the threshold), and a final
    # sample lower than the peak, as it reads after a task replacement
    local vdir vout vrc
    vdir="${selftmp}/verdict"
    mkdir -p "$vdir"
    printf '22.510\n' > "${vdir}/hist.flat.1"
    printf '22.210\n' > "${vdir}/hist.flat.2"
    printf '76.240\n' > "${vdir}/outagemax.1"
    printf '75.470\n' > "${vdir}/outagemax.2"
    printf '31.0\n' > "${vdir}/hist.final.1"
    printf '30.9\n' > "${vdir}/hist.final.2"
    WORK="$vdir"
    # the phase-1 gate accepted 250 logs/s before the outage (the selftest
    # has no phase 1; this value stands in for it): every RESULT line below
    # must keep that reading as rate=, whatever the probes after the outage
    # read (B1)
    RUN_RATE=250
    LOAD_RATE=250
    # a task row that died with exit 137 and was replaced turns the very
    # same numbers into LEAK, never NO-LEAK or COULD-NOT-RUN
    touch "${stubdir}/.caddydead"
    vrc=0
    vout="$(verdict 2>/dev/null)" || vrc=$?
    if [ "$vrc" -eq 1 ] && printf '%s\n' "$vout" | grep -q '^RESULT: LEAK exit=1 .*deadTaskRows=1' \
        && printf '%s\n' "$vout" | grep -q 'rate=.*logs/s pad=2048'; then :; else
        err "a dead caddy task row must end LEAK with deadTaskRows=1 and name the rate and the pad (rc=${vrc}, output: $(printf '%s' "$vout" | tr '\n' ' '))"
        bad=1
    fi
    rm -f "${stubdir}/.caddydead"
    # a rate that passed the gate before the outage and is not met any more
    # on the mock's new task ends COULD-NOT-RUN, never NO-LEAK: the reason
    # names the new task's reading, and rate= keeps phase 1's (B1, B2)
    rm -f "${stubdir}/.calls"
    printf '%s\n' 3000 3000 3000 3000 > "${stubdir}/.logsvalues"
    vrc=0
    vout="$(verdict 2>/dev/null)" || vrc=$?
    if [ "$vrc" -eq 2 ] && printf '%s\n' "$vout" | grep -q '^RESULT: COULD-NOT-RUN exit=2 ' \
        && printf '%s\n' "$vout" | grep -q 'rate=250logs/s pad=2048' \
        && printf '%s\n' "$vout" | grep -q 'at 0 logs/s on the mock.s new task stubotlp01'; then :; else
        err "a rate below the gate after the outage must end COULD-NOT-RUN naming the new task's reading and keeping phase 1's rate= (rc=${vrc}, output: $(printf '%s' "$vout" | tr '\n' ' '))"
        bad=1
    fi
    # with the mock's count after the outage rising several times faster
    # than phase 1's rate (the new task takes the WAL backlog first) the
    # same numbers are NO-LEAK, and rate= still names phase 1's reading,
    # not the after-outage probe's (B1)
    rm -f "${stubdir}/.calls"
    printf '%s\n' 10000 10000 50000 90000 > "${stubdir}/.logsvalues"
    vrc=0
    vout="$(verdict 2>/dev/null)" || vrc=$?
    if [ "$vrc" -eq 0 ] && printf '%s\n' "$vout" | grep -q '^RESULT: NO-LEAK exit=0 .*rate=250logs/s pad=2048' \
        && ! printf '%s\n' "$vout" | grep -q 'rate=40000logs/s'; then :; else
        err "a load above the gate must end NO-LEAK with rate= naming phase 1's reading while the after-outage probe reads 40000 logs/s (rc=${vrc}, output: $(printf '%s' "$vout" | tr '\n' ' '))"
        bad=1
    fi
    # a task whose [STATS] line cannot be read is a failed probe: the
    # after-outage gate fails, and the phase-1 readings are untouched (B2)
    rm -f "${stubdir}/.calls"
    vrc=0
    check_load_rate_after_outage nosuchtask00 >/dev/null 2>&1 || vrc=$?
    if [ "$vrc" -ne 0 ] && [ "$RUN_RATE" = 250 ] && [ "$LOAD_RATE" = 250 ]; then :; else
        err "an unreadable task count must fail the after-outage gate and leave the phase-1 readings alone (rc=${vrc}, RUN_RATE=${RUN_RATE}, LOAD_RATE=${LOAD_RATE})"
        bad=1
    fi
    WORK="$saved_work"
    rm -f "${stubdir}/.logsvalues" "${stubdir}/.calls"
    PATH="$saved_path"
    rm -rf "${stubdir:?}"

    if [ "$bad" -eq 0 ]; then
        log 'selftest: ok'
        exit 0
    fi
    err 'selftest failed'
    exit 2
}

if [ "${1:-}" != 'selftest' ]; then
    # No trap for the selftest (nothing was deployed): these are for a real
    # run, whose stack must come down on every exit path.
    trap cleanup EXIT
    trap 'exit 130' INT
    trap 'exit 143' TERM
fi

# ------------------------------------------------------------------- main

main() {
    log "checking Docker (stack ${STACK_NAME}, images ${CADDY_IMAGE} + ${OTLP_IMAGE} stay after the run)"
    command -v docker >/dev/null 2>&1 || fail_run 'docker is not installed'
    docker info >/dev/null 2>&1 || fail_run 'docker is not usable (docker info failed)'
    command -v awk >/dev/null 2>&1 || fail_run 'awk is not installed'

    if ! docker info --format '{{.Swarm.LocalNodeState}}' 2>/dev/null | grep -qx active; then
        log 'no active swarm: initializing one (left at the end)'
        docker swarm init >/dev/null 2>&1 || fail_run 'docker swarm init failed'
        INITIALIZED_SWARM=1
    fi

    if docker stack ls --format '{{.Name}}' 2>/dev/null | grep -qx "$STACK_NAME"; then
        fail_run "a stack named ${STACK_NAME} already exists; refusing to touch it (a run that was cut off left it: docker stack rm ${STACK_NAME} removes it)"
    fi

    # Build the two images from a copy of this checkout without .git:
    # nothing in the build may need git, and `docker stack deploy` never
    # builds. The images are reused by the next run; this script never
    # removes them.
    RUNROOT="$(mktemp -d "${TMPDIR:-/tmp}/otlpleaktest-run.XXXXXX")"
    touch "${RUNROOT}/.otlpleaktest-runroot"
    WORK="${RUNROOT}/work"
    mkdir -p "$WORK"
    SAMPLES_LOG="${WORK}/samples.log"
    : > "$SAMPLES_LOG"
    log "copying the checkout without .git to ${RUNROOT}/tree"
    mkdir -p "${RUNROOT}/tree"
    (cd "$REPO_ROOT" && tar -cf - --exclude='./.git' .) | (cd "${RUNROOT}/tree" && tar -xf -)

    log "building ${CADDY_IMAGE} (log: ${WORK}/caddy-build.log)"
    if ! docker build -t "$CADDY_IMAGE" -f "${RUNROOT}/tree/test-deployment/Dockerfile" "${RUNROOT}/tree" \
        > "${WORK}/caddy-build.log" 2>&1; then
        tail -20 "${WORK}/caddy-build.log" >&2 || true
        fail_run "building ${CADDY_IMAGE} failed"
    fi
    log "building ${OTLP_IMAGE} (log: ${WORK}/otlp-build.log)"
    if ! docker build -t "$OTLP_IMAGE" "${RUNROOT}/tree/test-deployment/mock-otlp-server" \
        > "${WORK}/otlp-build.log" 2>&1; then
        tail -20 "${WORK}/otlp-build.log" >&2 || true
        fail_run "building ${OTLP_IMAGE} failed"
    fi

    log "deploying stack ${STACK_NAME} from the copy (never from .git)"
    docker stack deploy -c "${RUNROOT}/tree/test-deployment/docker-compose.leak-test.yml" "$STACK_NAME" \
        > "${WORK}/deploy.log" 2>&1 || { cat "${WORK}/deploy.log" >&2 || true; fail_run 'docker stack deploy failed'; }
    DEPLOYED=1

    log "waiting for ${CADDY_REPLICAS} caddy tasks to run"
    local deadline=$((SECONDS + DEPLOY_TIMEOUT)) running
    while [ "$SECONDS" -lt "$deadline" ]; do
        running="$(docker ps -q --filter "label=com.docker.swarm.service.name=${CADDY_SERVICE}" 2>/dev/null | grep -c . || true)"
        [ "$running" -ge "$CADDY_REPLICAS" ] && break
        sleep 5
    done
    running="$(docker ps -q --filter "label=com.docker.swarm.service.name=${CADDY_SERVICE}" 2>/dev/null | grep -c . || true)"
    [ "$running" -ge "$CADDY_REPLICAS" ] \
        || fail_run "fewer caddy tasks running than replicas (${running}/${CADDY_REPLICAS})"
    wait_for_otlp_running || fail_run 'the mock OTLP server never came up'
    sleep 20 # let the replicas settle and the first exports happen

    log "phase 1/3: endpoint up — waiting for each caddy task's flat memory under load"
    local start="$SECONDS" slot flat_done=0
    while [ $((SECONDS - start)) -lt "$FLAT_TIMEOUT" ]; do
        if take_sample 'flat' "$((SECONDS - start))"; then
            flat_done=1
            local all=1
            while IFS=$'\t' read -r slot _; do
                [ -n "$slot" ] || continue
                slot_is_flat "$slot" || all=0
            done < "${WORK}/sample.now"
            [ "$all" -eq 1 ] && break
        else
            note_failed_sample 'flat'
        fi
        sleep "$SAMPLE_INTERVAL"
    done
    [ "$flat_done" -eq 1 ] || fail_run 'caddy memory was never sampled with the endpoint up'
    while IFS=$'\t' read -r slot _; do
        [ -n "$slot" ] || continue
        slot_is_flat "$slot" || fail_run "caddy.${slot} memory never became flat with the endpoint up (within ${FLAT_TIMEOUT}s)"
    done < "${WORK}/sample.now"

    log "phase 1/3: checking the load is high enough to show the leak (mock must see >= ${MIN_LOG_RATE} logs/s)"
    check_load_rate \
        || fail_run "load too low to show the leak: the leak cannot be shown at ${LOAD_RATE:-no} logs/s (gate ${MIN_LOG_RATE} logs/s, ${LOAD_PROBE_ATTEMPTS} probes; are the loader loops running?)"

    log "phase 2/3: export outage — endpoint accepts and never answers (MOCK_HANG=1) for ${OUTAGE_DURATION}s"
    local otlp_task_before otlp_task_new
    otlp_task_before="$(docker service ps "$OTLP_SERVICE" --format '{{.ID}}' 2>/dev/null | head -1 || true)"
    docker service update --env-add MOCK_HANG=1 "$OTLP_SERVICE" >/dev/null 2>&1 \
        || fail_run "docker service update --env-add MOCK_HANG=1 failed"
    otlp_task_new="$(wait_otlp_task_new "$otlp_task_before")" \
        || fail_run 'the mock OTLP server never converged with MOCK_HANG=1'
    confirm_outage "$otlp_task_new" \
        || fail_run "the outage was never confirmed: no MOCK_HANG=1 startup line from the mock task ${otlp_task_new}"
    # the loader-failure count in the diagnostics counts from here: the
    # stack's DNS can take seconds to resolve 'caddy', and startup rows of
    # "wget: bad address 'caddy:80'" from before the outage are not
    # evidence about the load during it
    OUTAGE_SINCE="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

    start="$SECONDS"
    FAILED_THIS_PHASE=0
    while [ $((SECONDS - start)) -lt "$OUTAGE_DURATION" ]; do
        sleep "$OUTAGE_SAMPLE_INTERVAL"
        if take_sample 'outage' "$((SECONDS - start))"; then
            update_outage_peaks "${WORK}/sample.now"
        else
            note_failed_sample 'outage'
        fi
    done

    log 'phase 3/3: endpoint back (MOCK_HANG removed; the service restarts)'
    otlp_task_before="$(docker service ps "$OTLP_SERVICE" --format '{{.ID}}' 2>/dev/null | head -1 || true)"
    docker service update --env-rm MOCK_HANG "$OTLP_SERVICE" >/dev/null 2>&1 \
        || fail_run 'docker service update --env-rm MOCK_HANG failed'
    otlp_task_new="$(wait_otlp_task_new "$otlp_task_before")" \
        || fail_run 'the mock OTLP server never converged without MOCK_HANG'
    # the mock's count at the end must come from the task now running, and
    # only once it has received something: the hanging task counts nothing
    # (its Export returns before the counting) and the task after the outage
    # starts from 0 — reading the service's last [STATS] line printed
    # "Requests: 0 | Logs: 0 | ... | Last: never" in the earlier runs while
    # the endpoint was taking logs again. Wait up to RECOVERY_WAIT for that
    # task's count to rise: that the exports resumed is part of what a
    # NO-LEAK verdict claims.
    MOCK_TASK_AFTER="$otlp_task_new"
    MOCK_LOGS_AFTER_OUTAGE=""
    local recovery_start="$SECONDS"
    while [ $((SECONDS - recovery_start)) -lt "$RECOVERY_WAIT" ]; do
        MOCK_LOGS_AFTER_OUTAGE="$(mock_logs_count_of_task "$otlp_task_new")"
        if [ -n "$MOCK_LOGS_AFTER_OUTAGE" ] && [ "$MOCK_LOGS_AFTER_OUTAGE" -gt 0 ]; then
            log "the mock task ${otlp_task_new} received ${MOCK_LOGS_AFTER_OUTAGE} logs after the outage (exports resumed)"
            break
        fi
        sleep 5
    done
    if [ -z "$MOCK_LOGS_AFTER_OUTAGE" ]; then
        MOCK_LOGS_AFTER_OUTAGE="$(mock_logs_count_of_task "$otlp_task_new")"
    fi
    if [ -z "$MOCK_LOGS_AFTER_OUTAGE" ]; then
        MOCK_LOGS_AFTER_OUTAGE=unknown
        err "no [STATS] line of the mock task ${otlp_task_new} could be read"
    elif [ "$MOCK_LOGS_AFTER_OUTAGE" -eq 0 ]; then
        err "the mock task ${otlp_task_new} received 0 logs in ${RECOVERY_WAIT}s after the outage (exports did not resume?)"
    fi
    FAILED_THIS_PHASE=0
    if ! take_sample 'final' "$RECOVERY_WAIT"; then
        # a caddy task killed for memory near the end is a leak, not a run
        # that could not measure
        local final_dead
        final_dead="$(caddy_task_rows | dead_task_rows | grep -c . || true)"
        if [ "$final_dead" -gt 0 ]; then
            leak_run "the last measurement could not be taken and ${final_dead} caddy task row(s) not Running (a task killed for memory is a leak)"
        fi
        fail_run 'the last measurement (after the endpoint returned) could not be taken'
    fi

    verdict
}

# verdict — the outcome of the run, as the RESULT line. A caddy task that
# was killed, replaced or is not running, or a growth beyond the threshold,
# is LEAK; a load that no longer reaches the gate after the outage ends the
# run COULD-NOT-RUN instead (that run's NO-LEAK claim would not be backed
# by a load that can show the leak); only the rest is NO-LEAK. The gate
# after the outage reads the count of the mock's task that then runs, never
# the service's latest line, and never touches RUN_RATE: every RESULT
# line's rate= stays the reading of the gate of phase 1, the load the
# verdict rests on. A function (not inline in main) so the selftest can
# drive it with the stub docker.
verdict() {
    local dead_rows reasons='' rc=0 growth slot flat peak final_out=''
    dead_rows="$(caddy_task_rows | dead_task_rows | grep -c . || true)"
    if [ "$dead_rows" -gt 0 ]; then
        reasons="a caddy task was killed, replaced or is not running at the end (${dead_rows} task row(s) not Running; see the task rows above); "
    fi
    for f in "${WORK}"/hist.flat.*; do
        [ -e "$f" ] || continue
        slot="${f##*.}"
        flat="$(tail -1 "$f")"
        peak="$flat"
        [ -s "${WORK}/outagemax.$slot" ] && peak="$(tail -1 "${WORK}/outagemax.$slot")"
        if growth_is_leak "$flat" "$peak" "$LEAK_THRESHOLD_MIB"; then
            growth="$(awk -v a="$peak" -v b="$flat" 'BEGIN { printf "%.1f", a - b }')"
            reasons="${reasons}caddy.${slot} grew ${growth} MiB during the outage (flat=${flat} MiB, peak=${peak} MiB) beyond the ${LEAK_THRESHOLD_MIB} MiB threshold; "
        fi
    done

    diagnostics
    for f in "${WORK}"/hist.flat.*; do
        [ -e "$f" ] || continue
        slot="${f##*.}"
        final_out="${final_out}caddy.${slot} final=$(tail -1 "${WORK}/hist.final.${slot}" 2>/dev/null || echo unknown)MiB, "
    done
    if [ -n "$reasons" ]; then
        rc=1
        printf 'RESULT: LEAK exit=1 — rate=%slogs/s pad=%s; %s%sdeadTaskRows=%s; failedSamples=%s; mockLogsAfterOutage=%s mockTask=%s\n' \
            "${RUN_RATE:-${LOAD_RATE:-unknown}}" "$LEAK_PAD_BYTES" "$reasons" "$(numbers_so_far)" \
            "$dead_rows" "$FAILED_THIS_PHASE" "${MOCK_LOGS_AFTER_OUTAGE:-unknown}" "${MOCK_TASK_AFTER:-none}"
    elif ! check_load_rate_after_outage "$MOCK_TASK_AFTER"; then
        fail_run "load too low to claim no leak after the outage: the leak cannot be shown at ${LOAD_RATE_AFTER:-${LOAD_RATE:-no}} logs/s on the mock's new task ${MOCK_TASK_AFTER:-none} (gate ${MIN_LOG_RATE} logs/s, ${LOAD_PROBE_ATTEMPTS} probes; rate= stays the gate's reading before the outage)"
    else
        printf 'RESULT: NO-LEAK exit=0 — rate=%slogs/s pad=%s; caddy memory stayed bounded: %s%sdeadTaskRows=%s; failedSamples=%s; mockLogsAfterOutage=%s mockTask=%s\n' \
            "${RUN_RATE:-${LOAD_RATE:-unknown}}" "$LEAK_PAD_BYTES" "$(numbers_so_far)" "$final_out" \
            "$dead_rows" "$FAILED_THIS_PHASE" "${MOCK_LOGS_AFTER_OUTAGE:-unknown}" "${MOCK_TASK_AFTER:-none}"
    fi
    exit "$rc"
}

# wait_for_otlp_running — the mock OTLP service's newest task is Running.
wait_for_otlp_running() {
    local deadline=$((SECONDS + 120)) row cur
    while [ "$SECONDS" -lt "$deadline" ]; do
        row="$(docker service ps "$OTLP_SERVICE" --format '{{.CurrentState}}' 2>/dev/null | head -1 || true)"
        case "$row" in
            Running*) return 0 ;;
        esac
        sleep 3
    done
    return 1
}

# wait_otlp_task_new <old-task-id> — prints the new task's id once the
# service's newest task is a new one and it is Running (a `docker service
# update` restarts the task; about 15 s until it has converged).
wait_otlp_task_new() {
    local old="$1" deadline=$((SECONDS + OTLP_CONVERGE_TIMEOUT)) row top cur
    while [ "$SECONDS" -lt "$deadline" ]; do
        row="$(docker service ps "$OTLP_SERVICE" --format '{{.ID}} {{.CurrentState}}' 2>/dev/null | head -1 || true)"
        top="${row%% *}"
        cur="${row#* }"
        if [ -n "$top" ] && [ "$top" != "$old" ] && [ "${cur#Running}" != "$cur" ]; then
            printf '%s\n' "$top"
            return 0
        fi
        sleep 3
    done
    return 1
}

# check_load_rate — the load gate of phase 1: the mock must receive at
# least MIN_LOG_RATE logs/s over one LOAD_PROBE_SECONDS probe. The mock
# prints [STATS] only every 10 s, so a reading can be that old: the true
# window between two readings is anywhere from half to well over the probe
# length while the rate divides by LOAD_PROBE_SECONDS, and one unlucky pair
# reads about half the true rate (a Docker run measured 98 logs/s at a true
# rate of about 210 and ended COULD-NOT-RUN before the outage ever began);
# the loader also ramps up from its start. A low or unreadable probe is
# therefore probed again, at most LOAD_PROBE_ATTEMPTS times. Returns 1
# (after its err lines) only when no probe reached the minimum.
check_load_rate() {
    local logs_a logs_b rate attempt ok=0
    for attempt in $(seq 1 "$LOAD_PROBE_ATTEMPTS"); do
        logs_a="$(mock_logs_count)"
        sleep "$LOAD_PROBE_SECONDS"
        logs_b="$(mock_logs_count)"
        if [ -z "$logs_a" ] || [ -z "$logs_b" ]; then
            err "could not read the mock server log count ([STATS] line missing, probe ${attempt} of ${LOAD_PROBE_ATTEMPTS})"
            continue
        fi
        rate="$(awk -v a="$logs_b" -v b="$logs_a" -v s="$LOAD_PROBE_SECONDS" 'BEGIN { printf "%.0f", (a - b) / s }')"
        LOAD_RATE="$rate"
        log "load: the mock received ${rate} logs/s (${logs_b} - ${logs_a} over ${LOAD_PROBE_SECONDS}s, probe ${attempt} of ${LOAD_PROBE_ATTEMPTS})"
        if awk -v r="$rate" -v m="$MIN_LOG_RATE" 'BEGIN { exit !(r >= m) }'; then
            ok=1
            RUN_RATE="$rate"
            break
        fi
    done
    if [ "$ok" -ne 1 ]; then
        err "load too low to show the leak: ${rate:-no} logs/s < ${MIN_LOG_RATE} logs/s on ${LOAD_PROBE_ATTEMPTS} probes"
        return 1
    fi
    return 0
}

# check_load_rate_after_outage <task-id> — the load gate read again before
# a NO-LEAK verdict, on the count of the mock's task that runs after the
# outage only (never the service's latest [STATS] line: after the restart
# that line can still be the old task's, and the new task's count starts
# at zero and takes the WAL backlog first, so the service-wide reading
# measured anything from negative to several times the live load). One
# task's count only grows, so the reading is the live load plus whatever
# is left of the backlog: it can read high, it cannot read low, and it
# guards only that the load did not stop. It never touches RUN_RATE (or
# LOAD_RATE): the RESULT line's rate= is the reading of the gate of phase
# 1 in every outcome. A reading that cannot be had (no [STATS] line of
# that task) is a failed probe, as with check_load_rate; below the gate
# the run ends COULD-NOT-RUN (exit 2).
check_load_rate_after_outage() {
    local task="$1" logs_a logs_b rate attempt ok=0
    for attempt in $(seq 1 "$LOAD_PROBE_ATTEMPTS"); do
        logs_a="$(mock_logs_count_of_task "$task")"
        sleep "$LOAD_PROBE_SECONDS"
        logs_b="$(mock_logs_count_of_task "$task")"
        if [ -z "$logs_a" ] || [ -z "$logs_b" ]; then
            err "could not read the log count of the mock task ${task} ([STATS] line missing, probe ${attempt} of ${LOAD_PROBE_ATTEMPTS})"
            continue
        fi
        rate="$(awk -v a="$logs_b" -v b="$logs_a" -v s="$LOAD_PROBE_SECONDS" 'BEGIN { printf "%.0f", (a - b) / s }')"
        LOAD_RATE_AFTER="$rate"
        log "load after the outage: the mock's task ${task} received ${rate} logs/s (${logs_b} - ${logs_a} over ${LOAD_PROBE_SECONDS}s, backlog included, probe ${attempt} of ${LOAD_PROBE_ATTEMPTS})"
        if awk -v r="$rate" -v m="$MIN_LOG_RATE" 'BEGIN { exit !(r >= m) }'; then
            ok=1
            break
        fi
    done
    if [ "$ok" -ne 1 ]; then
        err "load too low to claim no leak after the outage: ${rate:-no} logs/s on the mock's task ${task} < ${MIN_LOG_RATE} logs/s on ${LOAD_PROBE_ATTEMPTS} probes"
        return 1
    fi
    return 0
}

# confirm_outage <task-id> — the running mock task itself must say it hangs:
# its own startup line in the service log. The service log mixes every task
# of the service, so grepping its last lines for MOCK_HANG=1 finds nothing
# while the outage is in fact in effect ("note: no MOCK_HANG startup line in
# the mock log yet (continuing)" in all four of the earlier runs) — and a
# test that measures memory without knowing the endpoint hangs proves
# nothing. Retry for a few seconds (the line is printed at startup); without
# it the run ends with exit 2.
confirm_outage() {
    local task="$1" deadline=$((SECONDS + 30)) line
    while [ "$SECONDS" -lt "$deadline" ]; do
        line="$(otlp_task_logs "$task" 50 | grep -F 'MOCK_HANG=1' | tail -1 || true)"
        if [ -n "$line" ]; then
            log "outage confirmed by the mock log of task ${task}: ${line##*| }"
            return 0
        fi
        sleep 3
    done
    err "no MOCK_HANG=1 startup line in the log of the mock task ${task} within 30s"
    return 1
}

if [ "${1:-}" = 'selftest' ]; then
    # No Docker, no trap: the selftest only checks the script itself. It is
    # dispatched here, after the last function definition, so that it can
    # exercise any function of this script (confirm_outage included).
    selftest
else
    main
fi
