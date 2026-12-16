package otlplogs

// Regression tests for the reported memory leak (task: OTLP log writer leaks
// memory on a Docker swarm). They drive the real path Caddy uses (Provision,
// OpenWriter, Write, Close) against an in-process OTLP endpoint that can fail
// at once, answer, or accept connections and never answer.

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/caddyserver/caddy/v2"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	noopmetric "go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	nooptrace "go.opentelemetry.io/otel/trace/noop"
	collectorlogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// testMaxExportRequestBytes is the largest request a collector accepts
// by default (mirrors the writer-internal testMaxExportRequestBytes).
const testMaxExportRequestBytes = 4 * 1024 * 1024

// liveHeapMiB reports the live heap after forcing a GC.
func liveHeapMiB() float64 {
	runtime.GC()
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return float64(ms.HeapAlloc) / (1024 * 1024)
}

func fdCount() int {
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return -1
	}
	return len(entries)
}

// leakEntrySeq makes every entry's request_id unique across all tests.
var leakEntrySeq atomic.Int64

var leakEntryPad = strings.Repeat("x", 900)

// leakEntry returns a Caddy-shaped JSON access-log entry of about 1.3 KB with a
// unique request_id, like the entries the writer receives under load.
func leakEntry() (string, []byte) {
	n := int(leakEntrySeq.Add(1))
	id := fmt.Sprintf("req-%07d", n)
	entry := fmt.Sprintf(`{"level":"info","ts":1700000000.123456,"logger":"http.log.access.log0","msg":"handled request","request_id":"%s","request":{"remote_ip":"10.0.8.21","remote_port":"41234","proto":"HTTP/1.1","method":"GET","host":"www.example.com","uri":"/api/v1/items?limit=50&offset=1200&pad=%s","headers":{"User-Agent":["Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0 Safari/537.36"],"Accept":["*/*"],"X-Request-Id":["8f3a1c2e-4b5d-4e6f-9a0b-1c2d3e4f5a6b"]}},"user_id":"","duration":0.004213,"size":18432,"status":200}`, id, leakEntryPad)
	return id, []byte(entry)
}

// Endpoint modes for leakOTLPHandler.
const (
	endpointAnswers int32 = iota
	endpointFails         // fails at once (Unavailable): deterministic failure
	endpointHangs         // accepts the connection and never answers, like an outage on a swarm
)

type leakOTLPHandler struct {
	collectorlogspb.UnimplementedLogsServiceServer
	mode  atomic.Int32
	calls atomic.Int64

	mu     sync.Mutex
	maxReq int
	total  int
	ids    map[string]int
	dupes  int
}

func newLeakHandler(mode int32) *leakOTLPHandler {
	h := &leakOTLPHandler{ids: make(map[string]int)}
	h.mode.Store(mode)
	return h
}

func (h *leakOTLPHandler) Export(ctx context.Context, req *collectorlogspb.ExportLogsServiceRequest) (*collectorlogspb.ExportLogsServiceResponse, error) {
	h.calls.Add(1)
	switch h.mode.Load() {
	case endpointFails:
		return nil, status.Error(codes.Unavailable, "endpoint down")
	case endpointHangs:
		<-ctx.Done()
		return nil, status.Error(codes.Canceled, "endpoint never answered")
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if n := proto.Size(req); n > h.maxReq {
		h.maxReq = n
	}
	for _, rl := range req.ResourceLogs {
		for _, sl := range rl.ScopeLogs {
			for _, r := range sl.LogRecords {
				h.total++
				for _, kv := range r.Attributes {
					if kv.GetKey() == "request_id" && kv.GetValue() != nil {
						if sv, ok := kv.GetValue().Value.(*commonpb.AnyValue_StringValue); ok {
							h.ids[sv.StringValue]++
							if h.ids[sv.StringValue] > 1 {
								h.dupes++
							}
						}
					}
				}
			}
		}
	}
	return &collectorlogspb.ExportLogsServiceResponse{}, nil
}

func (h *leakOTLPHandler) stats() (total, unique, dupes, maxReq int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.total, len(h.ids), h.dupes, h.maxReq
}

// createLeakServer starts the handler on 127.0.0.1 with a receive limit far
// above testMaxExportRequestBytes, so the handler measures even an oversized
// request instead of the transport rejecting it before the handler runs (a
// collector's default 4 MiB limit rejects it; the assertion is on the request
// size itself).
func createLeakServer(t *testing.T, h *leakOTLPHandler) (*grpc.Server, string) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer(grpc.MaxRecvMsgSize(64<<20), grpc.MaxSendMsgSize(64<<20))
	collectorlogspb.RegisterLogsServiceServer(server, h)
	go func() {
		if err := server.Serve(listener); err != nil {
			t.Logf("Server error: %v", err)
		}
	}()
	t.Cleanup(server.Stop)
	return server, listener.Addr().String()
}

// leakTestWriter builds a writer with the options of test-deployment/Caddyfile.
func leakTestWriter(t *testing.T, addr, walPath string, mutate func(*OTLPWriter)) *OTLPWriter {
	t.Helper()
	// The base telemetry tests leave otel.SetTracerProvider(nil) (and the
	// meter twin) behind in the process, which makes any later otel.Tracer /
	// otel.Meter call panic; keep usable globals for the writers below.
	if otel.GetTracerProvider() == nil {
		otel.SetTracerProvider(nooptrace.NewTracerProvider())
	}
	if otel.GetMeterProvider() == nil {
		otel.SetMeterProvider(noopmetric.NewMeterProvider())
	}
	w := &OTLPWriter{
		Endpoint:     addr,
		Protocol:     "grpc",
		Insecure:     true,
		ServiceName:  "leak-test",
		BatchSize:    50,
		BatchTimeout: caddy.Duration(2 * time.Second),
		MaxBatchSize: 10000,
		MaxWALSize:   100 << 20,
		MaxRetries:   3,
		RetryDelay:   caddy.Duration(time.Second),
		Timeout:      caddy.Duration(10 * time.Second),
		WALPath:      walPath,
	}
	if mutate != nil {
		mutate(w)
	}
	require.NoError(t, w.Provision(caddy.Context{}))
	return w
}

// openWriterForTest opens w and registers a cleanup that closes the writer
// when the test ends, for any reason: a wait that gives up inside the test
// (t.Fatal) would otherwise leave the writer, its goroutines, its gRPC
// client and the records it retains (up to the 32 MiB bound against a
// failing endpoint) alive for the rest of the test binary's run - leftovers
// that failed another test's memory bound and raced its os.Stderr swap.
// Close is idempotent (it returns nil when already closed), so a test that
// closes the writer on its own last line pays nothing for the cleanup's
// second Close.
func openWriterForTest(t *testing.T, w *OTLPWriter) io.WriteCloser {
	t.Helper()
	wr, err := w.OpenWriter()
	require.NoError(t, err)
	t.Cleanup(func() { _ = wr.Close() })
	return wr
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal(msg)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// waitForForward is waitFor for a condition whose inputs only move forward
// (counters), on machines whose speed is not known: the run gets whatever
// time it needs while it keeps making progress - every advance of progress
// pushes the deadline one stallWindow further - and fails once nothing has
// moved for stallWindow, or after maxOverall whatever happened. A fixed
// budget cannot serve both ends here: the 12000 one-millisecond writes of
// the outage tests need about 12 s on an idle machine, and the race
// detector on busy CPUs makes them many times slower (a load of 8 busy
// loops on 12 CPUs had them past a fixed 60 s in four runs of four), so a
// budget that holds there makes the test uselessly slow when something is
// really wrong. msg receives how long the run lasted and is reported at
// the deadline, so it can say what was not met.
func waitForForward(t *testing.T, stallWindow, maxOverall time.Duration, progress func() int64, cond func() bool, msg func(elapsed time.Duration) string) {
	t.Helper()
	start := time.Now()
	hard := start.Add(maxOverall)
	deadline := start.Add(stallWindow)
	if deadline.After(hard) {
		deadline = hard
	}
	last := progress()
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal(msg(time.Since(start)))
		}
		time.Sleep(50 * time.Millisecond)
		if p := progress(); p != last {
			last = p
			if next := time.Now().Add(stallWindow); !next.After(hard) {
				deadline = next
			}
		}
	}
}

// writeFrom spawns 4 goroutines that write unique entries until written
// reaches target. They must not outlive the test, whatever ended it: a wait
// that gives up (t.Fatal) leaves them writing. stop is idempotent, so the
// cleanup and the test's own stop() both work, and the cleanup waits: the
// goroutines are done before the writer's own cleanup (registered earlier,
// so run later) closes it.
func writeFrom(t *testing.T, wr interface{ Write([]byte) (int, error) }, target int64, written *atomic.Int64, perWriteSleep time.Duration) (stop func(), wait func()) {
	var wg sync.WaitGroup
	stopCh := make(chan struct{})
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stopCh:
					return
				default:
				}
				n := written.Add(1)
				if n > target {
					return
				}
				_, b := leakEntry()
				if _, err := wr.Write(b); err != nil {
					return
				}
				if perWriteSleep > 0 {
					time.Sleep(perWriteSleep)
				}
			}
		}()
	}
	stop = sync.OnceFunc(func() { close(stopCh) })
	wait = wg.Wait
	t.Cleanup(func() { stop(); wait() })
	return stop, wait
}

// readDroppedTotal reads otlp_logs_dropped_total from a manual reader.
func readDroppedTotal(t *testing.T, reader *sdkmetric.ManualReader) int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect metrics: %v", err)
	}
	var sum int64
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "otlp_logs_dropped_total" {
				continue
			}
			if data, ok := m.Data.(metricdata.Sum[int64]); ok {
				for _, dp := range data.DataPoints {
					sum += dp.Value
				}
			}
		}
	}
	return sum
}

// TestOTLPWriter_MemoryBoundedDuringOutage reproduces the report: with the
// endpoint unavailable, memory grows with the log rate because the records
// waiting for an export are bounded by count only, never by the heap bytes
// they retain. After the fix the live heap must be flat once the bound is
// reached, whatever the size of the entries.
func TestOTLPWriter_MemoryBoundedDuringOutage(t *testing.T) {
	h := newLeakHandler(endpointFails)
	server, addr := createMockOTLPServer(t, h)
	t.Cleanup(server.Stop)

	// Disable the count bound and write ~4.6 KiB entries: the report is
	// about memory growing with the log rate and the size of the entries,
	// and a count bound only caps memory for entries of one size. With the
	// count bound out of the way, only a byte bound can keep the heap flat
	// however big the entries are.
	prevPad := leakEntryPad
	leakEntryPad = strings.Repeat("y", 4096)
	t.Cleanup(func() { leakEntryPad = prevPad })
	w := leakTestWriter(t, addr, filepath.Join(t.TempDir(), "wal"), func(w *OTLPWriter) {
		w.MaxBatchSize = 1 << 30
		// One long retry sleep: no retry cycle may run out and release its
		// batch mid-write, so what is on the heap is purely what the
		// writer retains, not where the retry timer happens to fall.
		w.MaxRetries = 1
		w.RetryDelay = caddy.Duration(10 * time.Second)
	})
	wr := openWriterForTest(t, w)

	const target = 12000
	var written atomic.Int64
	stop, wait := writeFrom(t, wr, target, &written, time.Millisecond)

	// Sample the live heap for the whole run: the retention bound engages
	// at a point that depends on scheduling, so single before/after points
	// can straddle it. Whatever that point is, the peak must hold.
	sampleDone := make(chan struct{})
	stopSampling := sync.OnceFunc(func() { close(sampleDone) })
	// The sampler must not outlive the test either (its loop only ends
	// when the writes do; a t.Fatal before that left it sampling forever).
	t.Cleanup(stopSampling)
	var sampleMu sync.Mutex
	var samples []float64
	go func() {
		for {
			select {
			case <-sampleDone:
				return
			default:
			}
			h := liveHeapMiB()
			sampleMu.Lock()
			samples = append(samples, h)
			sampleMu.Unlock()
			time.Sleep(200 * time.Millisecond)
		}
	}()
	waitForForward(t, 60*time.Second, 5*time.Minute, written.Load,
		func() bool { return written.Load() >= target },
		func(elapsed time.Duration) string {
			return fmt.Sprintf("writes did not reach %d: %d were done after %s with no write landing for the last 60 s (an idle machine needs about 12 s for them)", target, written.Load(), elapsed)
		})
	stop()
	wait()
	stopSampling()
	require.NoError(t, wr.Close())

	sampleMu.Lock()
	defer sampleMu.Unlock()
	sorted := append([]float64(nil), samples...)
	sort.Float64s(sorted)
	median := sorted[len(sorted)/2]
	p90 := sorted[len(sorted)*9/10]
	t.Logf("memory during outage: written=%d heapSamples=%d heapFirst=%.1f MiB heapMedian=%.1f MiB heapP90=%.1f MiB heapPeak=%.1f MiB heapLast=%.1f MiB",
		written.Load(), len(samples), samples[0], median, p90, sorted[len(sorted)-1], samples[len(samples)-1])
	// Without a byte bound every record written during the outage stays on
	// the heap (12000 of these entries retain ~97 MiB by the end); with
	// it, the peak stays around half of that: the 32 MiB bound plus the
	// baseline and the transient of one export request being built.
	if peak := sorted[len(sorted)-1]; peak > 72 {
		t.Errorf("live heap peaked at %.1f MiB with the endpoint down; the retention bound must keep these records well under that", peak)
	}
}

// TestOTLPWriter_RequestSizeBoundedAndExactlyOnce pins two promises of the
// fixed writer: no single export request exceeds the 4 MiB a collector accepts
// by default, and once the endpoint is back every record that was taken is
// exported exactly once, with dropped = written - exported.
func TestOTLPWriter_RequestSizeBoundedAndExactlyOnce(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	prev := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() {
		otel.SetMeterProvider(prev)
		_ = reader.Shutdown(context.Background())
	})

	h := newLeakHandler(endpointFails)
	_, addr := createLeakServer(t, h)

	w := leakTestWriter(t, addr, filepath.Join(t.TempDir(), "wal"), func(w *OTLPWriter) {
		w.BatchSize = 1000000 // the count trigger never fires; the ticker drives the sends
		w.BatchTimeout = caddy.Duration(3 * time.Second)
	})
	wr := openWriterForTest(t, w)

	const total = 12000
	var written atomic.Int64
	stop, wait := writeFrom(t, wr, total, &written, time.Millisecond)

	// Bring the endpoint back only after the first export attempt failed:
	// the outage phase must retain, not export. The budget follows the run
	// (waitForForward): under load the writes keep landing, each pushing the
	// deadline ahead, and the message names how far the writes came and how
	// many export attempts were seen.
	waitForForward(t, 60*time.Second, 5*time.Minute, written.Load,
		func() bool { return h.calls.Load() >= 1 && written.Load() >= total },
		func(elapsed time.Duration) string {
			return fmt.Sprintf("the outage phase never finished: %d of %d writes were done and %d export attempt(s) were seen after %s with no write landing for the last 60 s (an idle machine needs about 12 s for the writes)",
				written.Load(), total, h.calls.Load(), elapsed)
		})
	h.mode.Store(endpointAnswers)
	stop()
	wait()

	// Retried-out batches are re-held, not released, so once the endpoint
	// answers every record that was taken must go out exactly once. The
	// budget follows the exports the same way (waitForForward): under load
	// the flush of the retained records takes many times its idle time too.
	exportedNow := func() int64 { exported, _, _, _ := h.stats(); return int64(exported) }
	waitForForward(t, 60*time.Second, 5*time.Minute, exportedNow,
		func() bool {
			exported, unique, _, _ := h.stats()
			taken := int64(total) - readDroppedTotal(t, reader)
			return int64(exported) == taken && int64(unique) == taken
		},
		func(elapsed time.Duration) string {
			exported, unique, dupes, maxReq := h.stats()
			return fmt.Sprintf("records taken were not all exported exactly once after %s with no export landing for the last 60 s: exported=%d unique=%d dupes=%d dropped=%d maxReqBytes=%d",
				elapsed, exported, unique, dupes, readDroppedTotal(t, reader), maxReq)
		})

	exported, unique, dupes, maxReq := h.stats()
	dropped := readDroppedTotal(t, reader)
	t.Logf("exported=%d unique=%d dupes=%d dropped=%d maxReqBytes=%d", exported, unique, dupes, dropped, maxReq)
	require.EqualValues(t, total-dropped, exported, "exported must equal written minus dropped")
	require.EqualValues(t, exported, unique, "every exported record must be distinct")
	require.Zero(t, dupes, "no record may be exported twice: a chunk the endpoint confirmed is never sent again (a chunk whose call failed without an answer may be, which is at-least-once and not counted here because this test's endpoint always answers)")
	if maxReq > testMaxExportRequestBytes {
		t.Errorf("largest export request was %d bytes; want at most %d", maxReq, testMaxExportRequestBytes)
	}
	require.NoError(t, wr.Close())
}

// TestOTLPWriter_CloseBoundedWhenEndpointNeverAnswers: a swarm task is killed
// about 10s after its stop signal, and Caddy waits for Close when a config is
// unloaded. Close must not wait out the final flush's whole retry cycle
// against an endpoint that accepts connections and never answers.
func TestOTLPWriter_CloseBoundedWhenEndpointNeverAnswers(t *testing.T) {
	h := newLeakHandler(endpointHangs)
	server, addr := createMockOTLPServer(t, h)
	t.Cleanup(server.Stop)

	w := leakTestWriter(t, addr, filepath.Join(t.TempDir(), "wal"), func(w *OTLPWriter) {
		w.Timeout = caddy.Duration(2 * time.Second)
	})
	g0 := runtime.NumGoroutine()
	wr := openWriterForTest(t, w)
	for i := 0; i < 100; i++ {
		_, b := leakEntry()
		_, err := wr.Write(b)
		require.NoError(t, err)
	}

	start := time.Now()
	require.NoError(t, wr.Close())
	elapsed := time.Since(start)
	t.Logf("Close with the endpoint hanging took %v", elapsed)
	if elapsed > 8*time.Second {
		t.Errorf("Close took %v with the endpoint accepting connections and never answering; want well under 10s", elapsed)
	}

	// No goroutine of the writer outlives Close.
	waitFor(t, 5*time.Second, func() bool { return runtime.NumGoroutine() <= g0+3 },
		"goroutines did not settle after Close")
	if n := runtime.NumGoroutine(); n > g0+3 {
		t.Errorf("%d goroutines after Close (baseline %d): the writer leaked goroutines", n, g0)
	}
}

// TestOTLPWriter_OpenCloseCyclesStayFlat is a pin (it holds at the base): a
// config reload closes and reopens the writer, so cycles of OpenWriter, Write
// and Close must not accumulate goroutines, file descriptors or heap. (Driving
// it through caddy.Run/caddy.Stop was tried and dropped: caddy v2.8.4's
// logging provisioning loads a nil writer module through CustomLog.WriterRaw
// when the config comes from a library caller, which panics before this
// module is reached.)
func TestOTLPWriter_OpenCloseCyclesStayFlat(t *testing.T) {
	h := newLeakHandler(endpointAnswers)
	_, addr := createLeakServer(t, h)

	walPath := filepath.Join(t.TempDir(), "reload-wal")

	sample := func(tag string) (int, int, float64) {
		g, f := runtime.NumGoroutine(), fdCount()
		heap := liveHeapMiB()
		t.Logf("reload %s: goroutines=%d fds=%d heapMiB=%.1f", tag, g, f, heap)
		return g, f, heap
	}

	g1, f1, h1 := sample("before")
	for cycle := 1; cycle <= 30; cycle++ {
		w := leakTestWriter(t, addr, walPath, func(w *OTLPWriter) {
			w.BatchSize = 10
			w.BatchTimeout = caddy.Duration(50 * time.Millisecond)
			w.MaxRetries = 1
			w.RetryDelay = caddy.Duration(10 * time.Millisecond)
			w.Timeout = caddy.Duration(1 * time.Second)
		})
		wr := openWriterForTest(t, w)
		for i := 0; i < 100; i++ {
			_, b := leakEntry()
			_, err := wr.Write(b)
			require.NoError(t, err)
		}
		require.NoError(t, wr.Close())
	}
	g2, f2, h2 := sample("after")
	if g2 > g1+3 {
		t.Errorf("goroutines grew over 30 open/write/close cycles: %d -> %d", g1, g2)
	}
	if f2 > f1+2 {
		t.Errorf("file descriptors grew over 30 open/write/close cycles: %d -> %d", f1, f2)
	}
	if h2 > h1+8 {
		t.Errorf("live heap grew over 30 open/write/close cycles: %.1f -> %.1f MiB", h1, h2)
	}
}
