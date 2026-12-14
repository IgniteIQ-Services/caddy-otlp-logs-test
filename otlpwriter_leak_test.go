// Package otlplogs: regression tests for the OTLP writer memory leaks
// (WAL replay unbounded load, whole-file truncation, blocking retries,
// count-only batch cap, unbounded Close, missing Caddyfile subdirectives).
//
// NOTE: these tests were written on a host without a Go toolchain and were
// NOT executed there. Run them with:
//
//	go test -count=1 -v .
//
// The tests only use configuration knobs that exist in the public
// OTLPWriter/Caddyfile surface; knobs introduced by the fix
// (max_batch_bytes, shutdown_timeout) are set through UnmarshalCaddyfile
// strings and asserted through behaviour (TestBatchQueueIsByteBounded,
// TestByteCapDropMixedSizesRecoveredFromWAL, TestCloseIsBoundedAndIdempotent)
// - no test references a struct field, method, constant or package symbol
// added by the fix, so the whole suite compiles against the pre-fix commit
// (verified identifier-by-identifier in evidence/static/base-compile-audit.txt)
// and fails there for the root causes (parse rejection or behaviour), then
// goes green on the fix.
package otlplogs

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/caddyserver/caddy/v2"
	"github.com/caddyserver/caddy/v2/caddyconfig/caddyfile"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	collectorlogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	"google.golang.org/grpc"
	grpcCodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

// leakCollector is an in-process OTLP collector whose failure modes can be
// flipped at runtime: gate (block all exports), delay, fail-first-N.
type leakCollector struct {
	collectorlogspb.UnimplementedLogsServiceServer
	records        atomic.Int64
	requests       atomic.Int64
	failFirstN     atomic.Int64
	delayMS        atomic.Int64
	failAboveBytes atomic.Int64 // >0: fail exports containing a body larger than this
	gate           atomic.Bool
	gateOpen       atomic.Bool
	gateCh         chan struct{}
}

func newLeakCollector() *leakCollector {
	c := &leakCollector{gateCh: make(chan struct{})}
	c.gateOpen.Store(true)
	return c
}

func (c *leakCollector) ungate() {
	if c.gateOpen.CompareAndSwap(true, false) {
		close(c.gateCh)
	}
}

func (c *leakCollector) Export(ctx context.Context, req *collectorlogspb.ExportLogsServiceRequest) (*collectorlogspb.ExportLogsServiceResponse, error) {
	c.requests.Add(1)

	if c.gate.Load() {
		select {
		case <-c.gateCh:
		case <-ctx.Done():
			return nil, status.Error(grpcCodes.Canceled, "client cancelled while collector blocked")
		}
	}
	if n := c.requests.Load(); n <= c.failFirstN.Load() {
		return nil, status.Error(grpcCodes.Unavailable, "injected failure")
	}
	if limit := c.failAboveBytes.Load(); limit > 0 {
		// Fail any export containing an oversized record body, while
		// exports of smaller records keep succeeding. Used to pin down the
		// byte-cap drop recovery: the drain must not be able to deliver the
		// large record before the in-memory batch flush advances the offset.
		for _, rl := range req.ResourceLogs {
			for _, sl := range rl.ScopeLogs {
				for _, rec := range sl.LogRecords {
					if rec.Body != nil && int64(len(rec.Body.GetStringValue())) > limit {
						return nil, status.Error(grpcCodes.Unavailable, "injected failure: record body too large")
					}
				}
			}
		}
	}
	if d := c.delayMS.Load(); d > 0 {
		select {
		case <-time.After(time.Duration(d) * time.Millisecond):
		case <-ctx.Done():
			return nil, status.Error(grpcCodes.Canceled, "client cancelled during delay")
		}
	}

	count := int64(0)
	for _, rl := range req.ResourceLogs {
		for _, sl := range rl.ScopeLogs {
			count += int64(len(sl.LogRecords))
		}
	}
	c.records.Add(count)
	return &collectorlogspb.ExportLogsServiceResponse{}, nil
}

func startLeakCollector(t *testing.T) (*leakCollector, string) {
	t.Helper()
	coll := newLeakCollector()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer()
	collectorlogspb.RegisterLogsServiceServer(srv, coll)
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { srv.Stop() })
	return coll, ln.Addr().String()
}

// writerFromCaddyfile builds an OTLPWriter by parsing the body of an
// `output otlp { ... }` block, exercising the real Caddyfile path -
// including subdirectives that only exist after the fix.
func writerFromCaddyfile(t *testing.T, blockBody string) *OTLPWriter {
	t.Helper()
	w := new(OTLPWriter)
	input := "otlp {\n" + blockBody + "\n}"
	require.NoError(t, w.UnmarshalCaddyfile(caddyfile.NewTestDispenser(input)),
		"UnmarshalCaddyfile must accept:\n%s", input)
	return w
}

func openLeakWriter(t *testing.T, w *OTLPWriter) io.WriteCloser {
	t.Helper()
	require.NoError(t, w.Provision(caddy.Context{}))
	wc, err := w.OpenWriter()
	require.NoError(t, err)
	t.Cleanup(func() { _ = wc.Close() })
	return wc
}

// makeLogLine builds a JSON log entry whose msg is ~size bytes.
func makeLogLine(i, size int) []byte {
	entry := map[string]interface{}{
		"level": "info",
		"ts":    float64(1700000000 + i),
		"msg":   fmt.Sprintf("rec-%06d-%s", i, strings.Repeat("x", size)),
	}
	b, err := json.Marshal(entry)
	if err != nil {
		panic(err)
	}
	return b
}

// preloadWAL writes n LogRecord JSON lines (the WAL on-disk format) and
// returns the byte size written.
func preloadWAL(t *testing.T, walPath string, n, recordSize int) int64 {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(walPath), 0o755))
	f, err := os.Create(walPath)
	require.NoError(t, err)
	defer f.Close()
	bw := bufio.NewWriter(f)
	var total int64
	for i := 0; i < n; i++ {
		rec := &logspb.LogRecord{
			TimeUnixNano: uint64(i + 1),
			Body: &commonpb.AnyValue{
				Value: &commonpb.AnyValue_StringValue{StringValue: strings.Repeat("w", recordSize)},
			},
		}
		b, err := json.Marshal(rec)
		require.NoError(t, err)
		_, err = bw.Write(b)
		require.NoError(t, err)
		require.NoError(t, bw.WriteByte('\n'))
		total += int64(len(b)) + 1
	}
	require.NoError(t, bw.Flush())
	require.NoError(t, f.Sync())
	return total
}

func waitForRecords(t *testing.T, c *leakCollector, want int64, timeout time.Duration) bool {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if c.records.Load() >= want {
			return true
		}
		time.Sleep(20 * time.Millisecond)
	}
	return c.records.Load() >= want
}

func goroutineBaseline() int {
	runtime.GC()
	return runtime.NumGoroutine()
}

func heapInuse() uint64 {
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return ms.HeapInuse
}

func newTestMeterReader(t *testing.T) *sdkmetric.ManualReader {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	otel.SetMeterProvider(mp)
	t.Cleanup(func() {
		_ = mp.Shutdown(context.Background())
		otel.SetMeterProvider(nil)
	})
	return reader
}

// metricSumByAttr sums the datapoints of the named counter, grouped by the
// value of the given attribute key.
func metricSumByAttr(t *testing.T, reader *sdkmetric.ManualReader, name, attrKey string) (int64, map[string]int64) {
	t.Helper()
	byAttr := map[string]int64{}
	var total int64
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		return 0, byAttr
	}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			if sum, ok := m.Data.(metricdata.Sum[int64]); ok {
				for _, dp := range sum.DataPoints {
					total += dp.Value
					key := ""
					if v, ok := dp.Attributes.Value(attribute.Key(attrKey)); ok {
						key = v.AsString()
					}
					byAttr[key] += dp.Value
				}
			}
		}
	}
	return total, byAttr
}

// heapPeakSampler samples the live heap (forcing GC first) until stopped.
type heapPeakSampler struct {
	stop    chan struct{}
	stopped chan struct{}
	peak    uint64
}

func startHeapPeakSampler() *heapPeakSampler {
	s := &heapPeakSampler{stop: make(chan struct{}), stopped: make(chan struct{})}
	go func() {
		defer close(s.stopped)
		for {
			select {
			case <-s.stop:
				return
			default:
			}
			runtime.GC()
			var ms runtime.MemStats
			runtime.ReadMemStats(&ms)
			if ms.HeapAlloc > s.peak {
				s.peak = ms.HeapAlloc
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()
	return s
}

func (s *heapPeakSampler) finish() uint64 {
	close(s.stop)
	<-s.stopped
	return s.peak
}

// ---------------------------------------------------------------------------
// L-1: WAL replay must stream bounded chunks, never drop replayed records,
// never load the whole WAL into memory, and handle >64KB lines.
// ---------------------------------------------------------------------------

// TestWALReplayStreamsAllRecordsWithoutSilentDrops preloads more records
// than max_batch_size and requires every one of them to be delivered: the
// old replay dumped records into the count-capped batch and silently
// dropped the rest.
func TestWALReplayStreamsAllRecordsWithoutSilentDrops(t *testing.T) {
	coll, addr := startLeakCollector(t)
	walPath := filepath.Join(t.TempDir(), "wal.log")
	const total = 15000
	preloadWAL(t, walPath, total, 200)

	gBase := goroutineBaseline()

	w := writerFromCaddyfile(t, `
		endpoint `+addr+`
		protocol grpc
		insecure true
		batch_size 200
		batch_timeout 200ms
		max_batch_size 500
	`)
	w.WALPath = walPath
	wc := openLeakWriter(t, w)

	if !waitForRecords(t, coll, total, 60*time.Second) {
		t.Fatalf("WAL replay delivered %d of %d records: records past max_batch_size were silently dropped", coll.records.Load(), total)
	}

	require.NoError(t, wc.Close())
	if g := goroutineBaseline(); g > gBase+3 {
		t.Fatalf("goroutines after replay+close: %d, baseline %d", g, gBase)
	}
}

// TestWALReplayMemoryBounded preloads a ~40MB WAL and requires the live
// heap during replay to stay far below the decoded size of the whole WAL:
// the old replay loaded every record into one slice before sending.
func TestWALReplayMemoryBounded(t *testing.T) {
	coll, addr := startLeakCollector(t)
	walPath := filepath.Join(t.TempDir(), "wal.log")
	const total = 20000
	const lineSize = 2048
	written := preloadWAL(t, walPath, total, lineSize)
	require.Greater(t, written, int64(30*1024*1024)) // really a multi-MB WAL

	w := writerFromCaddyfile(t, `
		endpoint `+addr+`
		protocol grpc
		insecure true
		batch_size 1000
		batch_timeout 200ms
		max_batch_size 1000000
		max_batch_bytes 1048576
	`)
	w.WALPath = walPath

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	sampler := startHeapPeakSampler()
	wc := openLeakWriter(t, w)
	ok := waitForRecords(t, coll, total, 120*time.Second)
	peak := sampler.finish()
	require.NoError(t, wc.Close())

	if !ok {
		t.Fatalf("WAL replay did not finish: %d of %d records delivered", coll.records.Load(), total)
	}
	grew := int64(peak) - int64(before.HeapAlloc)
	if grew > 24*1024*1024 {
		t.Fatalf("live heap grew by %d bytes (> 24MB) while replaying a %d byte WAL: replay loads records without a memory bound", grew, written)
	}
}

// TestWALReplayHandlesOversizedLines puts >64KB lines (the bufio.Scanner
// token limit the old replay used) in the WAL and requires them to be
// delivered too.
func TestWALReplayHandlesOversizedLines(t *testing.T) {
	coll, addr := startLeakCollector(t)
	walPath := filepath.Join(t.TempDir(), "wal.log")

	f, err := os.Create(walPath)
	require.NoError(t, err)
	sizes := []int{100, 200 * 1024, 100, 300 * 1024, 100}
	var total int64
	for i, sz := range sizes {
		rec := &logspb.LogRecord{
			TimeUnixNano: uint64(i + 1),
			Body: &commonpb.AnyValue{
				Value: &commonpb.AnyValue_StringValue{StringValue: strings.Repeat("w", sz)},
			},
		}
		b, err := json.Marshal(rec)
		require.NoError(t, err)
		_, err = f.Write(append(b, '\n'))
		require.NoError(t, err)
		total++
	}
	require.NoError(t, f.Close())

	w := writerFromCaddyfile(t, `
		endpoint `+addr+`
		protocol grpc
		insecure true
		batch_size 10
		batch_timeout 100ms
		max_batch_size 1000
		max_batch_bytes 4194304
	`)
	w.WALPath = walPath
	openLeakWriter(t, w)

	if !waitForRecords(t, coll, total, 30*time.Second) {
		t.Fatalf("WAL replay delivered %d of %d records: oversized (>64KB) WAL lines were skipped", coll.records.Load(), total)
	}
}

// TestWALSentOffsetPreservesConcurrentAppends reproduces the whole-WAL
// truncate data-loss bug: records that were durably appended to the WAL
// while a batch was in flight (and dropped from the capped in-memory
// batch) are wiped by truncateWAL on the first successful send and lost
// forever; with a durable sent offset they must survive to be replayed.
func TestWALSentOffsetPreservesConcurrentAppends(t *testing.T) {
	coll, addr := startLeakCollector(t)
	coll.delayMS.Store(300) // the first export is in flight for a while
	walPath := filepath.Join(t.TempDir(), "wal.log")

	block := `
		endpoint `+addr+`
		protocol grpc
		insecure true
		batch_size 10
		batch_timeout 5s
		max_batch_size 10
		max_retries 3
		retry_delay 100ms
		timeout 5s
	`
	w := writerFromCaddyfile(t, block)
	w.WALPath = walPath
	wc := openLeakWriter(t, w)

	// Fill the batch exactly: a flush starts and blocks 300ms server-side.
	for i := 0; i < 10; i++ {
		_, err := wc.Write(makeLogLine(i, 64))
		require.NoError(t, err)
	}
	time.Sleep(150 * time.Millisecond)

	// These land in the WAL while the flush is in flight; the capped batch
	// can only hold ten more, so the last ten are WAL-only: only the WAL can
	// deliver them.
	for i := 10; i < 30; i++ {
		_, err := wc.Write(makeLogLine(i, 64))
		require.NoError(t, err)
	}

	time.Sleep(2 * time.Second)
	require.NoError(t, wc.Close())

	// Reopen the same WAL with a healthy collector: the concurrently
	// appended records must still be there.
	w2 := writerFromCaddyfile(t, block)
	w2.WALPath = walPath
	openLeakWriter(t, w2)

	if !waitForRecords(t, coll, 30, 30*time.Second) {
		t.Fatalf("records appended during an in-flight send were lost by the whole-WAL truncate: %d of 30 delivered", coll.records.Load())
	}
}

// TestWALReplayResumesFromSentOffset reopens a fully-drained WAL and
// requires the durable sent offset to prevent a full duplicate replay.
func TestWALReplayResumesFromSentOffset(t *testing.T) {
	coll, addr := startLeakCollector(t)
	walPath := filepath.Join(t.TempDir(), "wal.log")
	const total = 500
	preloadWAL(t, walPath, total, 128)

	block := `
		endpoint `+addr+`
		protocol grpc
		insecure true
		batch_size 100
		batch_timeout 100ms
	`
	w := writerFromCaddyfile(t, block)
	w.WALPath = walPath
	wc := openLeakWriter(t, w)
	require.True(t, waitForRecords(t, coll, total, 30*time.Second),
		"initial replay failed: %d/%d delivered", coll.records.Load(), total)
	require.NoError(t, wc.Close())

	time.Sleep(200 * time.Millisecond)
	after := coll.records.Load()

	w2 := writerFromCaddyfile(t, block)
	w2.WALPath = walPath
	wc2 := openLeakWriter(t, w2)
	time.Sleep(time.Second)
	require.NoError(t, wc2.Close())

	dupes := coll.records.Load() - after
	t.Logf("reopen re-delivered %d records", dupes)
	if dupes > total/10 {
		t.Fatalf("reopen re-delivered %d of %d already-acked records: sent offset not durable", dupes, total)
	}
}

// ---------------------------------------------------------------------------
// L-2: Close must be bounded, idempotent, and repeated Provision ->
// OpenWriter -> Write -> Close -> Cleanup cycles must not stack goroutines
// or memory.
// ---------------------------------------------------------------------------

// TestCloseIsBoundedAndIdempotent points the writer at a collector slower
// than the per-call timeout: Close must still return within the shutdown
// budget (the old Close waited out every inline retry sleep), and a second
// Close must be safe.
func TestCloseIsBoundedAndIdempotent(t *testing.T) {
	coll, addr := startLeakCollector(t)
	coll.delayMS.Store(3000) // longer than the 2s per-call timeout

	w := writerFromCaddyfile(t, `
		endpoint `+addr+`
		protocol grpc
		insecure true
		batch_size 5
		batch_timeout 1s
		timeout 2s
		max_retries 3
		retry_delay 1s
		shutdown_timeout 1s
	`)
	w.WALPath = filepath.Join(t.TempDir(), "wal.log")
	wc := openLeakWriter(t, w)

	for i := 0; i < 5; i++ {
		_, err := wc.Write(makeLogLine(i, 64))
		require.NoError(t, err)
	}
	time.Sleep(200 * time.Millisecond) // the flush is now stuck server-side

	start := time.Now()
	require.NoError(t, wc.Close())
	elapsed := time.Since(start)
	// The registered t.Cleanup closes again: that doubles as the
	// double-close safety check (it must not panic).
	if elapsed > 8*time.Second {
		t.Fatalf("Close blocked for %v behind in-flight retries: it must stay bounded by shutdown_timeout", elapsed)
	}
	t.Logf("Close returned in %v", elapsed)
}

// TestRepeatedWriterLifecycleStaysFlat runs config-reload cycles against a
// healthy (slightly slow) collector and requires goroutines and heap to
// return to baseline and stay flat across cycles.
func TestRepeatedWriterLifecycleStaysFlat(t *testing.T) {
	coll, addr := startLeakCollector(t)
	coll.delayMS.Store(50)

	gBase := goroutineBaseline()
	hBase := heapInuse()

	const cycles = 8
	for cycle := 0; cycle < cycles; cycle++ {
		w := writerFromCaddyfile(t, `
			endpoint `+addr+`
			protocol grpc
			insecure true
			batch_size 10
			batch_timeout 100ms
			shutdown_timeout 1s
		`)
		w.WALPath = filepath.Join(t.TempDir(), "wal.log")
		require.NoError(t, w.Provision(caddy.Context{}))
		wc, err := w.OpenWriter()
		require.NoError(t, err)
		for i := 0; i < 25; i++ {
			_, err := wc.Write(makeLogLine(i, 256))
			require.NoError(t, err)
		}
		start := time.Now()
		require.NoError(t, wc.Close())
		require.Less(t, time.Since(start), 8*time.Second,
			"cycle %d: Close must stay bounded", cycle)
		require.NoError(t, w.Cleanup())

		if g := goroutineBaseline(); g > gBase+3 {
			t.Fatalf("cycle %d: goroutines %d, baseline %d (writers stacking across reloads)", cycle, g, gBase)
		}
	}

	runtime.GC()
	if grew := int64(heapInuse()) - int64(hBase); grew > 32*1024*1024 {
		t.Fatalf("heap grew by %d bytes after %d reload cycles", grew, cycles)
	}
}

// TestRepeatedLifecycleWithBlockedCollector runs reload cycles while the
// collector blocks every export: Close must stay bounded each cycle and
// goroutines must return to baseline.
func TestRepeatedLifecycleWithBlockedCollector(t *testing.T) {
	coll, addr := startLeakCollector(t)
	coll.gate.Store(true)
	defer coll.ungate()

	gBase := goroutineBaseline()
	for cycle := 0; cycle < 3; cycle++ {
		w := writerFromCaddyfile(t, `
			endpoint `+addr+`
			protocol grpc
			insecure true
			batch_size 5
			batch_timeout 100ms
			timeout 1s
			shutdown_timeout 1s
		`)
		w.WALPath = filepath.Join(t.TempDir(), "wal.log")
		require.NoError(t, w.Provision(caddy.Context{}))
		wc, err := w.OpenWriter()
		require.NoError(t, err)
		for i := 0; i < 10; i++ {
			_, err := wc.Write(makeLogLine(i, 64))
			require.NoError(t, err)
		}
		start := time.Now()
		require.NoError(t, wc.Close())
		elapsed := time.Since(start)
		require.Less(t, elapsed, 8*time.Second, "cycle %d: Close must stay bounded with a dead collector", cycle)
		require.NoError(t, w.Cleanup())
		if g := goroutineBaseline(); g > gBase+3 {
			t.Fatalf("cycle %d: goroutines %d, baseline %d", cycle, g, gBase)
		}
	}
}

// ---------------------------------------------------------------------------
// L-4: the in-memory batch must be byte-bounded in addition to
// count-bounded, with drops counted in otlp_logs_dropped_total.
// ---------------------------------------------------------------------------

func TestBatchQueueIsByteBounded(t *testing.T) {
	reader := newTestMeterReader(t)
	coll, addr := startLeakCollector(t)
	coll.gate.Store(true) // hold every export until released

	w := writerFromCaddyfile(t, `
		endpoint `+addr+`
		protocol grpc
		insecure true
		batch_size 10000
		batch_timeout 10s
		max_batch_size 10000
		max_batch_bytes 65536
	`)
	w.WALPath = filepath.Join(t.TempDir(), "wal.log")
	wc := openLeakWriter(t, w)

	hBase := heapInuse()
	const n = 60
	for i := 0; i < n; i++ {
		_, err := wc.Write(makeLogLine(i, 4096)) // ~240KB of payload vs a 64KB cap
		require.NoError(t, err)
	}
	time.Sleep(300 * time.Millisecond)

	if grew := int64(heapInuse()) - int64(hBase); grew > 16*1024*1024 {
		t.Fatalf("queued batch memory grew by %d bytes with a 64KB byte cap: the in-memory batch is not byte-bounded", grew)
	}

	total, byReason := metricSumByAttr(t, reader, "otlp_logs_dropped_total", "reason")
	if byReason["max_batch_bytes_exceeded"] == 0 && total == 0 {
		t.Fatalf("no records dropped with a 64KB byte cap after %d x 4KB writes: the in-memory batch is not byte-bounded", n)
	}
	t.Logf("dropped %d records (by reason: %v) of %d", total, byReason, n)

	coll.ungate()
	// Everything written must eventually be delivered: the queued prefix
	// via the flush and every byte-capped record via the WAL drain.
	if !waitForRecords(t, coll, n, 25*time.Second) {
		t.Fatalf("records were not all exported after unblocking the collector: %d of %d delivered (byte-capped records must be recovered from the WAL)", coll.records.Load(), n)
	}
}

// TestByteCapDropMixedSizesRecoveredFromWAL pins down the byte-cap drop
// recovery with mixed record sizes: a small record A is admitted, a large
// record B is dropped by max_batch_bytes, and a small record C that would
// still fit must not be able to extend the flushed WAL range past B's
// bytes - B (and C) must be recovered from the WAL, with zero silent loss.
// The collector fails every export containing the large record during the
// first phase so the drain cannot deliver B before the in-memory batch
// flush advances the sent offset, which is exactly the window where a
// dropped record used to be skipped forever.
func TestByteCapDropMixedSizesRecoveredFromWAL(t *testing.T) {
	reader := newTestMeterReader(t)
	coll, addr := startLeakCollector(t)
	coll.failAboveBytes.Store(8192) // exports containing B fail until phase 2

	w := writerFromCaddyfile(t, `
		endpoint `+addr+`
		protocol grpc
		insecure true
		batch_size 100
		batch_timeout 300ms
		timeout 500ms
		max_retries 0
		retry_delay 100ms
		max_batch_size 100
		max_batch_bytes 8192
	`)
	w.WALPath = filepath.Join(t.TempDir(), "wal.log")
	wc := openLeakWriter(t, w)

	// A (~150B) fits the empty batch; B (~16KB) exceeds the remaining byte
	// budget and is dropped from the batch; C (~150B) would still fit the
	// byte budget if the batch had not been frozen by B's rejection.
	for _, i := range []int{0, 1, 2} {
		size := 64
		if i == 1 {
			size = 16384 // B
		}
		_, err := wc.Write(makeLogLine(i, size))
		require.NoError(t, err)
	}

	// Let the frozen batch flush and the drain hit the large record.
	time.Sleep(1500 * time.Millisecond)

	_, byReason := metricSumByAttr(t, reader, "otlp_logs_dropped_total", "reason")
	if byReason["max_batch_bytes_exceeded"] < 1 {
		t.Fatalf("the large record rejected by max_batch_bytes was not counted under reason=max_batch_bytes_exceeded (by reason: %v)", byReason)
	}

	// Phase 2: the collector accepts everything again. A, B and C must ALL
	// be delivered - the byte-capped records from the WAL, never silently
	// lost by the sent offset skipping over them.
	coll.failAboveBytes.Store(0)
	if !waitForRecords(t, coll, 3, 25*time.Second) {
		t.Fatalf("byte-cap-dropped records were silently lost: %d of 3 delivered", coll.records.Load())
	}
	require.NoError(t, wc.Close())
}

// ---------------------------------------------------------------------------
// L-3: retries must be recorded, respect cancellation, and exports must
// resume once the collector recovers, without losing WAL-backed records.
// ---------------------------------------------------------------------------

func TestRetriesAreContextAwareAndRecover(t *testing.T) {
	reader := newTestMeterReader(t)
	coll, addr := startLeakCollector(t)
	coll.failFirstN.Store(3) // the first three exports fail

	w := writerFromCaddyfile(t, `
		endpoint `+addr+`
		protocol grpc
		insecure true
		batch_size 5
		batch_timeout 200ms
		timeout 2s
		max_retries 5
		retry_delay 50ms
	`)
	w.WALPath = filepath.Join(t.TempDir(), "wal.log")
	wc := openLeakWriter(t, w)

	for i := 0; i < 5; i++ {
		_, err := wc.Write(makeLogLine(i, 128))
		require.NoError(t, err)
	}

	if !waitForRecords(t, coll, 5, 15*time.Second) {
		t.Fatalf("exports did not resume after the collector recovered: %d of 5 delivered", coll.records.Load())
	}

	retries, _ := metricSumByAttr(t, reader, "otlp_retry_attempts_total", "attempt")
	if retries < 2 {
		t.Fatalf("expected retry attempts to be recorded, got %d", retries)
	}

	start := time.Now()
	require.NoError(t, wc.Close())
	require.Less(t, time.Since(start), 8*time.Second, "Close must stay bounded after retries")
}

// ---------------------------------------------------------------------------
// L-7: every subdirective used by test-deployment/Caddyfile (and the new
// ones) must parse.
// ---------------------------------------------------------------------------

func extractOTLPBlock(t *testing.T, caddyfileSrc string) string {
	t.Helper()
	lines := strings.Split(caddyfileSrc, "\n")
	var body []string
	inBlock := false
	for _, ln := range lines {
		trimmed := strings.TrimSpace(ln)
		if !inBlock {
			if strings.HasPrefix(trimmed, "output otlp") {
				inBlock = true
			}
			continue
		}
		if trimmed == "}" {
			break
		}
		body = append(body, ln)
	}
	require.True(t, inBlock, "no `output otlp { ... }` block found")
	require.NotEmpty(t, body, "empty otlp block")
	return "otlp {\n" + strings.Join(body, "\n") + "\n}"
}

func TestDeploymentCaddyfilesParse(t *testing.T) {
	for _, name := range []string{"Caddyfile", "Caddyfile.simple"} {
		t.Run(name, func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join("test-deployment", name))
			require.NoError(t, err)
			block := extractOTLPBlock(t, string(raw))

			w := new(OTLPWriter)
			require.NoError(t, w.UnmarshalCaddyfile(caddyfile.NewTestDispenser(block)),
				"%s uses subdirectives UnmarshalCaddyfile must accept", name)
			require.NoError(t, w.Provision(caddy.Context{}))

			assert.Equal(t, "otlp-server:4317", w.Endpoint)
			assert.Equal(t, "grpc", w.Protocol)
			assert.Equal(t, 50, w.BatchSize)
			assert.Equal(t, caddy.Duration(2*time.Second), w.BatchTimeout)
			assert.Equal(t, 10000, w.MaxBatchSize)
			assert.Equal(t, int64(104857600), w.MaxWALSize)
			assert.Equal(t, 3, w.MaxRetries)
			assert.Equal(t, caddy.Duration(time.Second), w.RetryDelay)
			assert.True(t, w.Insecure)
			assert.Equal(t, "/tmp/caddy-otlp-wal", w.WALPath)
		})
	}
}

// TestCaddyfileNewDirectivesParse drives the fix-added directives
// (max_batch_bytes, shutdown_timeout) through the real UnmarshalCaddyfile
// + Provision path. The new knobs are asserted through behaviour (the byte
// cap in TestBatchQueueIsByteBounded and
// TestByteCapDropMixedSizesRecoveredFromWAL, the shutdown budget in
// TestCloseIsBoundedAndIdempotent), not through their struct fields:
// referencing fix-added fields here would break compilation against the
// pre-fix commit, which this suite must stay compatible with. Fields that
// already exist at the pre-fix commit are asserted directly.
func TestCaddyfileNewDirectivesParse(t *testing.T) {
	w := writerFromCaddyfile(t, `
		endpoint 127.0.0.1:4317
		protocol grpc
		insecure true
		batch_size 100
		batch_timeout 1s
		max_batch_size 5000
		max_batch_bytes 8388608
		max_wal_size 52428800
		max_retries 2
		retry_delay 250ms
		shutdown_timeout 2s
	`)
	require.NoError(t, w.Provision(caddy.Context{}))
	assert.Equal(t, int64(52428800), w.MaxWALSize)
	assert.Equal(t, 5000, w.MaxBatchSize)
	assert.Equal(t, caddy.Duration(250*time.Millisecond), w.RetryDelay)
}

// TestCaddyfileNewDirectiveValuesRejected checks the fix-added directives
// reject invalid values with UnmarshalCaddyfile errors. Like the rest of
// the suite it references only the pre-fix API surface (new(OTLPWriter) +
// UnmarshalCaddyfile), so it compiles at the pre-fix commit, where every
// case is red because the whole directive is rejected as unrecognized.
func TestCaddyfileNewDirectiveValuesRejected(t *testing.T) {
	for _, tc := range []struct {
		name  string
		block string
		want  string
	}{
		{"max_batch_bytes zero", "max_batch_bytes 0", "max_batch_bytes must be > 0"},
		{"max_batch_bytes negative", "max_batch_bytes -1", "max_batch_bytes must be > 0"},
		{"max_batch_bytes not a number", "max_batch_bytes eight", "invalid max_batch_bytes"},
		{"shutdown_timeout zero", "shutdown_timeout 0s", "shutdown_timeout must be > 0"},
		{"shutdown_timeout not a duration", "shutdown_timeout soon", "invalid shutdown_timeout"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := new(OTLPWriter)
			err := w.UnmarshalCaddyfile(caddyfile.NewTestDispenser("otlp {\n\t" + tc.block + "\n}"))
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}
