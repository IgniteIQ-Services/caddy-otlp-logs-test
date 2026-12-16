package otlplogs

// Checks for the swarm-level leak test (test-deployment/leak-test.sh and
// its compose file). The run itself needs a Docker swarm, which no test
// environment of this module has; everything that can be checked without
// Docker is checked here, so the test cannot silently rot: the compose file
// must survive compose's interpolation and swarm's deploy rules, the mounted
// Caddyfile must load through this module's own adapter, and the script
// must stay syntactically valid and pass its selftest.

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

const swarmLeakTestDir = "test-deployment"

func loadSwarmLeakCompose(t *testing.T) map[string]any {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(swarmLeakTestDir, "docker-compose.leak-test.yml"))
	require.NoError(t, err)
	var doc map[string]any
	require.NoError(t, yaml.Unmarshal(data, &doc))
	return doc
}

func swarmLeakServices(t *testing.T) map[string]any {
	t.Helper()
	services, ok := loadSwarmLeakCompose(t)["services"].(map[string]any)
	require.True(t, ok, "no services map in docker-compose.leak-test.yml")
	return services
}

// walkYAMLStrings calls f for every string value of a decoded YAML document
// (keys excluded: compose interpolates values, not keys).
func walkYAMLStrings(v any, f func(s string)) {
	switch x := v.(type) {
	case string:
		f(x)
	case []any:
		for _, e := range x {
			walkYAMLStrings(e, f)
		}
	case map[string]any:
		for _, e := range x {
			walkYAMLStrings(e, f)
		}
	}
}

// TestSwarmLeakComposeEscapesDollars: compose interpolates every $ in the
// file before swarm ever sees it, so a $ meant for the shell inside the
// loader command must be written $$, or `docker stack deploy` refuses the
// whole file ("invalid interpolation format ... you may need to escape any
// $ with $$").
func TestSwarmLeakComposeEscapesDollars(t *testing.T) {
	walkYAMLStrings(loadSwarmLeakCompose(t), func(s string) {
		// $$ is the escape for a $ the loader's shell must see; the one $$
		// compose itself interpolates is the pad's length, LEAK_PAD_BYTES.
		stripped := strings.ReplaceAll(s, "$$", "")
		stripped = regexp.MustCompile(`\$\{LEAK_PAD_BYTES:-[0-9]+\}`).ReplaceAllString(stripped, "")
		require.NotContains(t, stripped, "$",
			"a compose string value has a $ that is neither the $$ escape nor the LEAK_PAD_BYTES interpolation: %q", s)
	})
}

// TestSwarmLeakComposeIsDeployableByStack: `docker stack deploy` never
// builds (the images must exist) and the routing mesh publishes any port on
// every interface of the host, so the stack must publish none.
func TestSwarmLeakComposeIsDeployableByStack(t *testing.T) {
	for name, svc := range swarmLeakServices(t) {
		m, ok := svc.(map[string]any)
		require.True(t, ok, "service %s is not a mapping", name)
		require.NotContains(t, m, "ports", "service %s publishes ports", name)
		require.NotContains(t, m, "build",
			"service %s declares build: docker stack deploy never builds (leak-test.sh builds the images itself)", name)
	}
}

// TestSwarmLeakComposeScenario: the stack must keep the shape that shows
// the leak: caddy tasks under the reference stack's 256M memory limit and
// restart policy, the mock OTLP endpoint with its scenarios disabled (the
// outage is switched by the script, not by the file), and a loader.
func TestSwarmLeakComposeScenario(t *testing.T) {
	services := swarmLeakServices(t)

	caddy, ok := services["caddy"].(map[string]any)
	require.True(t, ok, "no caddy service")
	deploy, ok := caddy["deploy"].(map[string]any)
	require.True(t, ok, "caddy has no deploy section")
	require.EqualValues(t, 2, deploy["replicas"], "the leak test runs 2 caddy tasks")
	limits, ok := deploy["resources"].(map[string]any)["limits"].(map[string]any)
	require.True(t, ok, "caddy has no resource limits")
	require.Equal(t, "256M", limits["memory"], "the report's 256M limit per caddy task")
	restart, ok := deploy["restart_policy"].(map[string]any)
	require.True(t, ok, "caddy has no restart policy")
	require.Equal(t, "any", restart["condition"], "the reference stack's restart policy")
	configs, ok := caddy["configs"].([]any)
	require.True(t, ok, "caddy mounts no configs")
	require.Equal(t, map[string]any{"source": "caddyfile", "target": "/etc/caddy/Caddyfile"},
		configs[0], "caddy must mount the stack's caddyfile config at /etc/caddy/Caddyfile")

	otlp, ok := services["otlp-server"].(map[string]any)
	require.True(t, ok, "no otlp-server service")
	var envJoined []string
	for _, e := range otlp["environment"].([]any) {
		envJoined = append(envJoined, e.(string))
	}
	require.Contains(t, envJoined, "MOCK_DISABLE_SCENARIOS=1",
		"the mock's built-in failure scenarios would blur the measurements")
	require.NotContains(t, envJoined, "MOCK_HANG=1",
		"the outage is switched by leak-test.sh (service update), not by the compose file")
	require.NotNil(t, services["loader"], "no loader service: the load must come from inside the stack")
}

// TestSwarmLeakCaddyfileAdapts: the Caddyfile the stack mounts (resolved
// from the compose file's config, like swarm resolves it) must load through
// the module's own Caddyfile unmarshalling — the same Dispenser the
// Caddyfile adapter hands the module.
func TestSwarmLeakCaddyfileAdapts(t *testing.T) {
	var caddyfileRef string
	for name, cfg := range loadSwarmLeakCompose(t)["configs"].(map[string]any) {
		if name == "caddyfile" {
			caddyfileRef, _ = cfg.(map[string]any)["file"].(string)
		}
	}
	require.NotEmpty(t, caddyfileRef, "the compose file defines no caddyfile config with a file:")
	data, err := os.ReadFile(filepath.Join(swarmLeakTestDir, caddyfileRef))
	require.NoError(t, err, "the mounted Caddyfile must exist next to the compose file")
	w := parseWriterOptions(t, extractOTLPBlock(t, string(data)))
	require.Equal(t, "otlp-server:4317", w.Endpoint, "the mounted Caddyfile must point at the stack's mock endpoint")
	require.True(t, w.Insecure, "the mounted Caddyfile uses insecure true")
}

// TestSwarmLeakScriptInvariants: the rules the script must keep to be safe
// to run on a machine the repository does not own.
func TestSwarmLeakScriptInvariants(t *testing.T) {
	data, err := os.ReadFile(filepath.Join(swarmLeakTestDir, "leak-test.sh"))
	require.NoError(t, err)
	script := string(data)

	require.Contains(t, script, "docker stats --no-stream",
		"a caddy task's memory must come from docker stats --no-stream")
	require.NotContains(t, script, "docker inspect",
		"never the container-inspection command: its default output prints a container's environment")
	require.Contains(t, script, "docker service update --env-add MOCK_HANG=1",
		"the outage is an endpoint that accepts and never answers (MOCK_HANG=1)")
	require.Contains(t, script, "docker service update --env-rm MOCK_HANG",
		"the outage ends by removing MOCK_HANG (the service restarts)")
	require.NotRegexp(t, `(?m)^\s*docker\b[^\n]*\bprune\b`, script,
		"the script must never prune anything")
	require.Contains(t, script, "trap cleanup EXIT", "the script must clean up on every exit path")
	require.Contains(t, script, "LOAD_PROBE_ATTEMPTS",
		"the load gate must probe more than once before failing the run: a [STATS] reading can be 10 s old, and one unlucky pair of readings reads about half the true rate")
	require.Contains(t, script, "NR == w",
		"the flat gate must demand a full FLAT_WINDOW of samples: with NR >= 1 the first sample alone declared the memory flat and the window never operated")
	require.NotContains(t, script, "NR >= 1",
		"the flat gate must not accept fewer than FLAT_WINDOW samples")
}

// scriptLogicalLines: the script with backslash-continued commands joined
// into one logical line each, so a check can see a whole docker invocation.
func scriptLogicalLines(t *testing.T) []string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(swarmLeakTestDir, "leak-test.sh"))
	require.NoError(t, err)
	var logical []string
	var buf string
	for _, line := range strings.Split(string(data), "\n") {
		if buf == "" {
			buf = line
		} else {
			buf += " " + strings.TrimSuffix(line, "\\")
		}
		if strings.HasSuffix(line, "\\") {
			continue
		}
		logical = append(logical, buf)
		buf = ""
	}
	if buf != "" {
		logical = append(logical, buf)
	}
	return logical
}

// TestSwarmLeakScriptDockerBuildPathsAreAbsolute: the script builds its
// images from its own copy of the checkout under a mktemp run root, and its
// usage says to start it from test-deployment/; a build path relative to
// the working directory then fails outright (`ERROR: failed to build:
// resolve : lstat test-deployment: no such file or directory`, exit 2, no
// stack left behind), so every `docker build -f` must name an absolute path.
func TestSwarmLeakScriptDockerBuildPathsAreAbsolute(t *testing.T) {
	logical := scriptLogicalLines(t)

	builds := 0
	for _, cmd := range logical {
		if !strings.Contains(cmd, "docker build") {
			continue
		}
		builds++
		fields := strings.Fields(cmd)
		for i, f := range fields {
			if f != "-f" || i+1 >= len(fields) {
				continue
			}
			arg := strings.Trim(fields[i+1], `"`)
			require.True(t, strings.HasPrefix(arg, "${RUNROOT}") || strings.HasPrefix(arg, "/"),
				"docker build -f %s is relative to the working directory: the build fails when the script runs from %s/ as its usage says", arg, swarmLeakTestDir)
		}
	}
	require.Greater(t, builds, 0, "the script no longer builds its images")
	require.Contains(t, strings.Join(logical, "\n"), `-f "${RUNROOT}/tree/test-deployment/Dockerfile"`,
		"the caddy image must be built from the checkout copy's Dockerfile, by its absolute path")
}

// TestSwarmLeakScriptVerdictIsLastStdoutLine: the verdict is read with
// grep -E '^RESULT: (LEAK|NO-LEAK|COULD-NOT-RUN) exit=[0-9]+ ' as exactly
// one line, the last the script prints on stdout, with numbers only — so
// every RESULT the script prints must match that pattern, the diagnostics
// sections (printed just before it) and the cleanup messages (printed
// after it, by the exit trap) must be stderr.
func TestSwarmLeakScriptVerdictIsLastStdoutLine(t *testing.T) {
	data, err := os.ReadFile(filepath.Join(swarmLeakTestDir, "leak-test.sh"))
	require.NoError(t, err)
	script := string(data)

	sites := regexp.MustCompile(`printf 'RESULT: (LEAK|NO-LEAK|COULD-NOT-RUN) exit=[0-9]+ `).FindAllString(script, -1)
	require.Len(t, sites, 4,
		"the script must print exactly four RESULT lines (COULD-NOT-RUN, LEAK from a dead task via leak_run, LEAK and NO-LEAK from the verdict), each matching the grep the verdict is read with")

	start := strings.Index(script, "diagnostics() {")
	require.GreaterOrEqual(t, start, 0, "no diagnostics() in the script")
	body := script[start : start+strings.Index(script[start:], "\n}\n")]
	require.Contains(t, body, "1>&2",
		"diagnostics runs just before the RESULT line: it must write to stderr, or its sections follow the verdict on stdout")

	for _, m := range []string{
		`printf '[leak-test] cleanup: removing stack %s (deadline %ss)\n' "$STACK_NAME" "$CLEANUP_DEADLINE" >&2`,
		`printf '[leak-test] cleanup: leaving the swarm this script initialized\n' >&2`,
	} {
		require.Contains(t, script, m, "the cleanup trap prints after the verdict: its messages must go to stderr")
	}
}

// TestSwarmLeakScriptSelftest: `bash -n` and `./leak-test.sh selftest` (the
// selftest needs no Docker; it checks the parser against recorded
// `docker stats` lines and both sides of the verdict).
func TestSwarmLeakScriptSelftest(t *testing.T) {
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("no bash on this machine: leak-test.sh cannot be checked here")
	}
	out, err := exec.Command("bash", "-n", filepath.Join(swarmLeakTestDir, "leak-test.sh")).CombinedOutput()
	require.NoError(t, err, "bash -n failed: %s", out)

	selftest := exec.Command("./leak-test.sh", "selftest")
	selftest.Dir = swarmLeakTestDir
	out, err = selftest.CombinedOutput()
	require.NoError(t, err, "./leak-test.sh selftest failed: %s", out)
	require.Contains(t, string(out), "selftest: ok")
	require.Contains(t, string(out), "selftest: the flat gate",
		"the selftest must exercise the flat gate (a rising slot is not flat, a full window within the tolerance is)")
	require.Contains(t, string(out), "selftest: the verdict",
		"the selftest must exercise the verdict itself with the stub docker (a dead task row is a LEAK, a rate below the gate after the outage is COULD-NOT-RUN, only a good rate is NO-LEAK)")
}

// TestSwarmLeakScriptServiceLogsReadStderr: `docker service logs` writes a
// container's stderr lines on its own stderr and its stdout lines on
// stdout. The mock's MOCK_HANG=1 startup line (log.Println) and the
// loader's wget errors are stderr, so a service-logs command that drops
// that stream (2>/dev/null) throws away exactly the lines the script
// greps for: the outage is never confirmed and no loader failure is ever
// counted, and both Docker runs of the test ended COULD-NOT-RUN for that
// reason. Every service-logs command must merge the streams into the pipe
// it reads instead.
func TestSwarmLeakScriptServiceLogsReadStderr(t *testing.T) {
	sites := 0
	for _, cmd := range scriptLogicalLines(t) {
		if strings.HasPrefix(strings.TrimLeft(cmd, " \t"), "#") {
			continue // a comment may name the command; only commands are checked
		}
		if !strings.Contains(cmd, "docker service logs") {
			continue
		}
		sites++
		require.NotContains(t, cmd, "2>/dev/null",
			"a docker service logs command drops docker's stderr: a container's stderr lines arrive there (the mock's MOCK_HANG=1 startup line, the loader's wget errors) and never reach the grep: %s", cmd)
		require.Contains(t, cmd, "2>&1",
			"a docker service logs command must merge docker's stderr into the stream the grep reads, or a container's stderr lines are lost to it: %s", cmd)
	}
	require.Greater(t, sites, 0, "the script no longer reads any service logs")
}

func readSwarmLeakFile(t *testing.T, name string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(swarmLeakTestDir, name))
	require.NoError(t, err)
	return string(data)
}

// TestSwarmLeakScriptCatchesLowRateLeaks: a Docker run of this test at 197
// logs/s with the leak present answered NO-LEAK (unpadded, ~100-byte
// records: the writer without the fix grew about 0.33 MiB per log/s, so
// the 128 MiB threshold was crossed only from about 390 logs/s on, and
// the gate then was 100 logs/s while ten runs of the same loader measured
// 105 to 651). The files must make the leak show at low rates — the
// loader pads its URLs to records of about 2.1 KB, at which that writer
// grows 0.85 to 0.95 MiB per log/s and crosses the threshold from about
// 150 logs/s on — and must refuse verdicts that a load below the gate
// cannot back.
func TestSwarmLeakScriptCatchesLowRateLeaks(t *testing.T) {
	script := readSwarmLeakFile(t, "leak-test.sh")
	compose := readSwarmLeakFile(t, "docker-compose.leak-test.yml")

	require.Contains(t, script, `MIN_LOG_RATE="${MIN_LOG_RATE:-200}"`,
		"the gate must be 200 logs/s: with the 2048-byte pad the writer without the fix grows 0.85 to 0.95 MiB per log/s and crosses the 128 MiB threshold from about 150 logs/s on (197 logs/s grew 167 and 168 MiB, 39 MiB beyond it), so every rate above the gate shows the leak")
	require.Contains(t, script, `LEAK_PAD_BYTES="${LEAK_PAD_BYTES:-2048}"`,
		"the script must carry the pad's default (and its documentation) for the RESULT line")
	require.Contains(t, compose, "${LEAK_PAD_BYTES:-2048}",
		"the loader's pad must be a compose variable, 2048 bytes by default, so a run can change it")
	require.Contains(t, compose, "tr -dc a-z0-9 </dev/urandom",
		"the pad must be made inside the loader's shell (alpine tr and head), not written out in the compose file")
	require.Contains(t, compose, "&p=$$pad",
		"the pad must be part of the requested URL, so the access log entry (the writer's record) carries it")
	require.Equal(t, 4, strings.Count(script, "rate=%slogs/s pad=%s"),
		"every RESULT line (COULD-NOT-RUN, LEAK from a dead task, LEAK from the verdict, NO-LEAK) must name the measured rate and the pad")
	require.Contains(t, script, "leak_run",
		"a run whose samples fail because a caddy task was killed for memory must end LEAK (exit 1), not COULD-NOT-RUN or NO-LEAK")
}
