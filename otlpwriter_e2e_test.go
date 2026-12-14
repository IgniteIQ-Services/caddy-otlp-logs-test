// Package otlplogs: end-to-end regression tests that run the OTLPWriter
// against the real test-deployment/mock-otlp-server, covering the four
// scenarios from the bug report: sustained load, down/slow collector,
// restart with a preloaded WAL, and repeated config reloads.
//
// NOTE: these tests were written on a host without a Go toolchain and were
// NOT executed there. Run them with:
//
//	go test -count=1 -v -run TestE2E .
//
// They need no Docker and no external network: the mock server is built
// from test-deployment/mock-otlp-server and bound to 127.0.0.1, and every
// WAL lives in t.TempDir(). If the mock server cannot be built (no Go
// toolchain or missing module cache), the tests skip with the reason.
package otlplogs

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/caddyserver/caddy/v2"
	"github.com/stretchr/testify/require"
)

// mockStats mirrors the /stats JSON of the mock server's control endpoint.
type mockStats struct {
	Requests   int64 `json:"requests"`
	LogRecords int64 `json:"log_records"`
	Errors     int64 `json:"errors"`
	Outage     bool  `json:"outage"`
	DelayMS    int64 `json:"delay_ms"`
}

type mockServerProcess struct {
	cmd        *exec.Cmd
	grpcAddr   string
	controlURL string
}

var (
	mockBinOnce sync.Once
	mockBinPath string
	mockBinErr  error
)

// buildMockServer builds test-deployment/mock-otlp-server once for the
// whole test binary.
func buildMockServer(t *testing.T) string {
	t.Helper()
	mockBinOnce.Do(func() {
		dir, err := os.MkdirTemp("", "mock-otlp-bin-")
		if err != nil {
			mockBinErr = err
			return
		}
		mockBinPath = filepath.Join(dir, "mock-otlp-server")
		cmd := exec.Command("go", "build", "-o", mockBinPath, ".")
		cmd.Dir = filepath.Join("test-deployment", "mock-otlp-server")
		out, err := cmd.CombinedOutput()
		if err != nil {
			mockBinErr = fmt.Errorf("go build: %v: %s", err, out)
			return
		}
	})
	if mockBinErr != nil {
		t.Skipf("cannot build test-deployment/mock-otlp-server (%v); e2e tests need a Go toolchain and the module cache", mockBinErr)
	}
	return mockBinPath
}

// freeLocalAddr returns a free 127.0.0.1:0 address for the mock server
// subprocess to bind. There is an inherent (accepted) TOCTOU between
// closing the probe listener and the subprocess binding the address; a
// collision surfaces as a fast, clear failure in waitTCP below ("mock
// server did not come up") rather than as a flake elsewhere.
func freeLocalAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())
	return addr
}

func waitTCP(t *testing.T, addr string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, 500*time.Millisecond)
		if err == nil {
			require.NoError(t, conn.Close())
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("mock server did not come up on %s within %v", addr, timeout)
}

// startMockServer starts the real mock OTLP server as a subprocess on
// 127.0.0.1 with the HTTP control endpoint enabled and the scripted
// failure scenarios disabled (deterministic tests). Default behavior with
// no env vars (docker-compose) is unchanged.
func startMockServer(t *testing.T) *mockServerProcess {
	t.Helper()
	bin := buildMockServer(t)
	grpcAddr := freeLocalAddr(t)
	controlAddr := freeLocalAddr(t)

	cmd := exec.Command(bin)
	cmd.Env = append(os.Environ(),
		"MOCK_LISTEN_ADDR="+grpcAddr,
		"MOCK_CONTROL_ADDR="+controlAddr,
		"MOCK_SCENARIOS=false",
	)
	cmd.Stdout = io.Discard
	cmd.Stderr = io.Discard
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		_ = cmd.Process.Signal(os.Interrupt)
		done := make(chan struct{})
		go func() {
			_ = cmd.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			_ = cmd.Process.Kill()
		}
	})

	p := &mockServerProcess{cmd: cmd, grpcAddr: grpcAddr, controlURL: "http://" + controlAddr}
	waitTCP(t, controlAddr, 10*time.Second)
	waitTCP(t, grpcAddr, 10*time.Second)
	// Let the server's startup goroutines (and the waitTCP dial goroutines)
	// settle before callers take goroutine/heap baselines for the
	// stay-flat assertions.
	time.Sleep(100 * time.Millisecond)
	return p
}

func (p *mockServerProcess) get(t *testing.T, path string) mockStats {
	t.Helper()
	resp, err := http.Get(p.controlURL + path)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	var s mockStats
	require.NoError(t, json.Unmarshal(body, &s), "bad stats payload %q", body)
	return s
}

func (p *mockServerProcess) stats(t *testing.T) mockStats {
	t.Helper()
	return p.get(t, "/stats")
}

func (p *mockServerProcess) setOutage(t *testing.T, on bool) {
	t.Helper()
	v := "0"
	if on {
		v = "1"
	}
	p.get(t, "/outage?set="+v)
}

func (p *mockServerProcess) setDelay(t *testing.T, ms int) {
	t.Helper()
	p.get(t, fmt.Sprintf("/delay?ms=%d", ms))
}

// e2eWriter builds a provisioned writer pointed at the mock server.
func e2eWriter(t *testing.T, grpcAddr, walPath, extra string) *OTLPWriter {
	t.Helper()
	w := writerFromCaddyfile(t, `
		endpoint `+grpcAddr+`
		protocol grpc
		insecure true
		service_name e2e-test
		batch_size 50
		batch_timeout 200ms
		max_batch_size 10000
		max_batch_bytes 1048576
		shutdown_timeout 2s
	`+extra)
	w.WALPath = walPath
	require.NoError(t, w.Provision(caddy.Context{}))
	return w
}

// waitUntil polls cond until it holds or the timeout expires.
func waitUntil(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for %s", timeout, what)
}

// ---------------------------------------------------------------------------
// Scenario 1: sustained load against a healthy collector keeps memory and
// goroutines flat.
// ---------------------------------------------------------------------------

func TestE2ESustainedLoadStaysFlat(t *testing.T) {
	srv := startMockServer(t)
	walPath := filepath.Join(t.TempDir(), "wal.log")

	gBase := goroutineBaseline()
	hBase := heapInuse()

	w := e2eWriter(t, srv.grpcAddr, walPath, "")
	wc, err := w.OpenWriter()
	require.NoError(t, err)

	sampler := startHeapPeakSampler()
	const total = 4000
	for i := 0; i < total; i++ {
		_, err := wc.Write(makeLogLine(i, 512))
		require.NoError(t, err)
		if i%200 == 0 {
			time.Sleep(20 * time.Millisecond) // ~8s of sustained load
		}
	}
	waitUntil(t, 30*time.Second, "all records exported", func() bool {
		return srv.stats(t).LogRecords >= total
	})
	peak := sampler.finish()

	require.NoError(t, wc.Close())
	require.NoError(t, w.Cleanup())

	if g := goroutineBaseline(); g > gBase+4 {
		t.Fatalf("goroutines after sustained load + close: %d, baseline %d", g, gBase)
	}
	if grew := int64(peak) - int64(hBase); grew > 64*1024*1024 {
		t.Fatalf("live heap grew by %d bytes (> 64MB) under sustained load", grew)
	}
	st := srv.stats(t)
	require.GreaterOrEqual(t, st.LogRecords, int64(total))
}

// ---------------------------------------------------------------------------
// Scenario 2: collector down (and slow), oversized payloads, then recovery:
// memory stays bounded, drops are counted, exports resume.
// ---------------------------------------------------------------------------

func TestE2ECollectorDownThenRecover(t *testing.T) {
	srv := startMockServer(t)
	srv.setOutage(t, true)

	walPath := filepath.Join(t.TempDir(), "wal.log")
	gBase := goroutineBaseline()
	hBase := heapInuse()

	w := e2eWriter(t, srv.grpcAddr, walPath, `
		timeout 1s
		max_retries 1
		retry_delay 100ms
	`)
	wc, err := w.OpenWriter()
	require.NoError(t, err)

	sampler := startHeapPeakSampler()
	const total = 800 // ~6.5MB of payloads vs the 1MB batch byte cap
	for i := 0; i < total; i++ {
		_, err := wc.Write(makeLogLine(i, 8192))
		require.NoError(t, err)
	}
	time.Sleep(2 * time.Second) // the outage is in effect; batches fail
	peak := sampler.finish()

	if grew := int64(peak) - int64(hBase); grew > 48*1024*1024 {
		t.Fatalf("live heap grew by %d bytes (> 48MB) while the collector was down", grew)
	}

	srv.setOutage(t, false)
	// Exports must resume and the WAL must drain (offset/compaction).
	waitUntil(t, 60*time.Second, "exports to resume and WAL to drain", func() bool {
		st := srv.stats(t)
		if st.Outage || st.LogRecords < 1 {
			return false
		}
		fi, err := os.Stat(walPath)
		if err != nil || fi.Size() > 1024*1024 {
			return false
		}
		return true
	})

	require.NoError(t, wc.Close())
	if g := goroutineBaseline(); g > gBase+4 {
		t.Fatalf("goroutines after outage + close: %d, baseline %d", g, gBase)
	}
	st := srv.stats(t)
	t.Logf("recovered: requests=%d records=%d errors=%d", st.Requests, st.LogRecords, st.Errors)
	require.Greater(t, st.Errors, int64(0), "the outage must have produced export errors")
}

// ---------------------------------------------------------------------------
// Scenario 3: restart with a preloaded WAL: records written while the
// collector was down must be streamed back without a memory spike and
// without silently dropping records past max_batch_size.
// ---------------------------------------------------------------------------

func TestE2EPreloadedWALRestart(t *testing.T) {
	srv := startMockServer(t)
	walPath := filepath.Join(t.TempDir(), "wal.log")

	// Phase 1: writer with the collector down populates the WAL.
	srv.setOutage(t, true)
	w1 := e2eWriter(t, srv.grpcAddr, walPath, `
		timeout 1s
		max_retries 0
		batch_size 100
	`)
	wc1, err := w1.OpenWriter()
	require.NoError(t, err)
	const total = 15000 // > max_batch_size: replay must not drop the tail
	for i := 0; i < total; i++ {
		_, err := wc1.Write(makeLogLine(i, 128))
		require.NoError(t, err)
	}
	time.Sleep(1500 * time.Millisecond) // let the failed flushes happen
	start := time.Now()
	require.NoError(t, wc1.Close())
	require.Less(t, time.Since(start), 10*time.Second, "Close with a down collector must stay bounded")

	fi, err := os.Stat(walPath)
	require.NoError(t, err)
	walBytes := fi.Size()
	require.Greater(t, walBytes, int64(1024*1024), "the WAL should hold the outage records")

	// Phase 2: collector back up; a new writer streams the WAL back.
	srv.setOutage(t, false)
	before := srv.stats(t).LogRecords

	hBase := heapInuse()
	sampler := startHeapPeakSampler()
	w2 := e2eWriter(t, srv.grpcAddr, walPath, "")
	wc2, err := w2.OpenWriter()
	require.NoError(t, err)
	waitUntil(t, 120*time.Second, "the preloaded WAL to be replayed", func() bool {
		return srv.stats(t).LogRecords-before >= total
	})
	peak := sampler.finish()
	require.NoError(t, wc2.Close())

	if grew := int64(peak) - int64(hBase); grew > 48*1024*1024 {
		t.Fatalf("live heap grew by %d bytes (> 48MB) replaying a %d byte WAL: restart replay is not streaming", grew, walBytes)
	}
	delivered := srv.stats(t).LogRecords - before
	t.Logf("replayed %d records from a %d byte WAL (duplicates: %d)", delivered, walBytes, delivered-total)
}

// ---------------------------------------------------------------------------
// Scenario 4: repeated config reloads (Provision -> OpenWriter -> writes ->
// Close -> Cleanup) keep goroutines and memory at baseline.
// ---------------------------------------------------------------------------

func TestE2ERepeatedConfigReloads(t *testing.T) {
	srv := startMockServer(t)
	srv.setDelay(t, 20)

	gBase := goroutineBaseline()
	hBase := heapInuse()

	const cycles = 6
	for cycle := 0; cycle < cycles; cycle++ {
		w := e2eWriter(t, srv.grpcAddr, filepath.Join(t.TempDir(), fmt.Sprintf("wal-%d.log", cycle)), "")
		wc, err := w.OpenWriter()
		require.NoError(t, err)
		for i := 0; i < 100; i++ {
			_, err := wc.Write(makeLogLine(i, 512))
			require.NoError(t, err)
		}
		start := time.Now()
		require.NoError(t, wc.Close())
		require.Less(t, time.Since(start), 10*time.Second, "cycle %d: Close must stay bounded", cycle)
		require.NoError(t, w.Cleanup())

		if g := goroutineBaseline(); g > gBase+4 {
			t.Fatalf("cycle %d: goroutines %d, baseline %d (writers stacking across reloads)", cycle, g, gBase)
		}
	}

	runtime.GC()
	if grew := int64(heapInuse()) - int64(hBase); grew > 48*1024*1024 {
		t.Fatalf("heap grew by %d bytes after %d config reload cycles", grew, cycles)
	}
}
