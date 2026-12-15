package otlplogs

// WAL replay tests: what the write-ahead log must guarantee across a restart
// during an export outage. At the base commit replay is dead — the WAL is
// written with encoding/json and read back into a protobuf message whose
// oneof wrapper fields encoding/json cannot unmarshal — so every record ever
// written to the WAL is lost on restart.

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/caddyserver/caddy/v2"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	collectorlogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protojson"
)

// walRecordLine renders one WAL line: the record as the writer's codec must
// write it. The request_id attribute is what the leak test handler counts.
func walRecordLine(id string, pad int) string {
	rec := &logspb.LogRecord{
		TimeUnixNano: uint64(time.Now().UnixNano()),
		SeverityText: "INFO",
		Body: &commonpb.AnyValue{
			Value: &commonpb.AnyValue_StringValue{StringValue: "replayed " + id},
		},
		Attributes: []*commonpb.KeyValue{{
			Key: "request_id",
			Value: &commonpb.AnyValue{
				Value: &commonpb.AnyValue_StringValue{StringValue: id},
			},
		}},
	}
	if pad > 0 {
		rec.Attributes[0].Value.Value.(*commonpb.AnyValue_StringValue).StringValue = id + strings.Repeat("p", pad)
	}
	line, err := protojson.Marshal(rec)
	if err != nil {
		panic(err)
	}
	return string(line)
}

func writeWALLines(t *testing.T, walPath string, lines ...string) {
	t.Helper()
	f, err := os.Create(walPath)
	require.NoError(t, err)
	bw := bufio.NewWriter(f)
	for _, l := range lines {
		bw.WriteString(l)
		bw.WriteByte('\n')
	}
	require.NoError(t, bw.Flush())
	require.NoError(t, f.Close())
}

// writeManyWALLines writes count unique records (~700 bytes each) at once;
// used for WALs big enough that holding them whole in memory would show.
func writeManyWALLines(t *testing.T, walPath string, count int) {
	t.Helper()
	f, err := os.Create(walPath)
	require.NoError(t, err)
	bw := bufio.NewWriterSize(f, 1<<20)
	for i := 0; i < count; i++ {
		bw.WriteString(walRecordLine(fmt.Sprintf("wal-%06d", i), 500))
		bw.WriteByte('\n')
	}
	require.NoError(t, bw.Flush())
	require.NoError(t, f.Close())
}

// slowLeakHandler answers after a delay, so a replay takes a while to drain
// and its memory profile can be sampled mid-flight.
type slowLeakHandler struct {
	*leakOTLPHandler
	delay time.Duration
}

func (h *slowLeakHandler) Export(ctx context.Context, req *collectorlogspb.ExportLogsServiceRequest) (*collectorlogspb.ExportLogsServiceResponse, error) {
	select {
	case <-time.After(h.delay):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return h.leakOTLPHandler.Export(ctx, req)
}

// createSlowLeakServer is createLeakServer for the delaying handler.
func createSlowLeakServer(t *testing.T, h *slowLeakHandler) (*grpc.Server, string) {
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

func readCounterTotal(t *testing.T, reader *sdkmetric.ManualReader, name string) int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			if data, ok := m.Data.(metricdata.Sum[int64]); ok {
				var v int64
				for _, dp := range data.DataPoints {
					v += dp.Value
				}
				return v
			}
		}
	}
	return 0
}

// newManualMetricReader installs a meter provider backed by a manual reader
// for one test and restores the previous provider on cleanup, so a test can
// read the writer's own counters with readCounterTotal.
func newManualMetricReader(t *testing.T) *sdkmetric.ManualReader {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	prev := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() {
		otel.SetMeterProvider(prev)
		_ = reader.Shutdown(context.Background())
	})
	return reader
}

// waitForWriterExported waits until the writer itself has resolved the export
// of n records: its otlp_logs_exported_total counter is incremented only
// after the gRPC call has returned. Waiting for the endpoint's received count
// is not enough: the endpoint counts a request before it answers it, so a
// test that closes the writer while the last answer is still on its way
// cancels that call (Close cancels every send context); the writer then
// re-holds the chunk and Close's final flush exports it once more, which the
// writer's at-least-once design allows, and the test's exactly-once
// assertions fail. Once the writer's own counter has counted a record, no
// call carrying it is in flight, so Close cannot cancel one.
func waitForWriterExported(t *testing.T, reader *sdkmetric.ManualReader, n int) {
	t.Helper()
	waitFor(t, 60*time.Second, func() bool {
		return readCounterTotal(t, reader, "otlp_logs_exported_total") >= int64(n)
	}, fmt.Sprintf("the writer never resolved the export of %d records", n))
}

// TestWALReplaysRecordsWrittenDuringOutage is the core WAL guarantee: records
// accepted while the endpoint was down sit in the WAL and must be exported,
// exactly once, after a restart against a healthy endpoint — and the WAL must
// be truncated once the export succeeded.
func TestWALReplaysRecordsWrittenDuringOutage(t *testing.T) {
	h := newLeakHandler(endpointFails)
	_, addr := createLeakServer(t, h)
	walPath := filepath.Join(t.TempDir(), "wal")

	// Phase 1: the endpoint is down; every record lands in the WAL.
	w := leakTestWriter(t, addr, walPath, func(w *OTLPWriter) {
		w.BatchSize = 100
		w.MaxRetries = 1
		w.RetryDelay = caddy.Duration(20 * time.Millisecond)
		w.Timeout = caddy.Duration(500 * time.Millisecond)
	})
	wr := openWriterForTest(t, w)
	const n = 300
	for i := 0; i < n; i++ {
		_, b := leakEntry()
		_, err := wr.Write(b)
		require.NoError(t, err)
	}
	time.Sleep(300 * time.Millisecond) // let a few failed export attempts happen
	require.NoError(t, wr.Close())

	data, err := os.ReadFile(walPath)
	require.NoError(t, err)
	require.Greater(t, len(data), 0, "records written during the outage never reached the WAL")

	// Phase 2: restart against a healthy endpoint and expect a full replay.
	h.mode.Store(endpointAnswers)
	w2 := leakTestWriter(t, addr, walPath, func(w *OTLPWriter) {
		w.BatchSize = 50
		w.BatchTimeout = caddy.Duration(100 * time.Millisecond)
		w.MaxRetries = 3
		w.RetryDelay = caddy.Duration(20 * time.Millisecond)
		w.Timeout = caddy.Duration(2 * time.Second)
	})
	openWriterForTest(t, w2)

	waitFor(t, 20*time.Second, func() bool {
		total, unique, _, _ := h.stats()
		return total >= int(n) && unique >= int(n)
	}, "records written during the outage were not replayed after the restart")

	total, unique, dupes, _ := h.stats()
	require.Equal(t, int(n), unique, "each record written during the outage must be replayed")
	require.Equal(t, int(n), total, "replayed records must be exported exactly once")
	require.Equal(t, 0, dupes, "replayed records must not be exported twice")

	waitFor(t, 10*time.Second, func() bool {
		info, err := os.Stat(walPath)
		return err == nil && info.Size() == 0
	}, "WAL was not truncated after the replayed records were exported")
}

// TestWALReplaySkipsUndecodableLinesCountedOnce: a line the codec cannot
// decode is skipped and counted, with a single warning for the whole replay,
// and the decodable lines around it still export. The line written in the
// base commit's own encoding (encoding/json of the protobuf record) is such a
// line for the fixed codec: skipped and counted, never fatal.
func TestWALReplaySkipsUndecodableLinesCountedOnce(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	prev := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() {
		otel.SetMeterProvider(prev)
		_ = reader.Shutdown(context.Background())
	})

	h := newLeakHandler(endpointAnswers)
	_, addr := createLeakServer(t, h)
	walPath := filepath.Join(t.TempDir(), "wal")

	writeWALLines(t, walPath,
		`{"not": "a log record"`,
		walRecordLine("wal-ok-1", 0),
		`garbage`,
		`{"body":{"Value":{"stringValue":"a line in the base commit's encoding"}}}`,
		walRecordLine("wal-ok-2", 0),
	)

	// The writer's warnings go to the warnSink hook, set before OpenWriter
	// starts its goroutines, and are read only after Close has waited for
	// them (wg.Wait orders the buffer's writes before the read). A swap of
	// the process-wide os.Stderr — the test's earlier shape — races with any
	// goroutine that still reads os.Stderr in warnf: a writer another test
	// left behind, or this one's own send goroutine, warns while the swap or
	// the restore is in flight, and the race detector stops the binary.
	var warns bytes.Buffer
	w := leakTestWriter(t, addr, walPath, func(w *OTLPWriter) {
		w.warnSink = &warns
		w.BatchSize = 10
		w.BatchTimeout = caddy.Duration(100 * time.Millisecond)
		w.MaxRetries = 3
		w.RetryDelay = caddy.Duration(20 * time.Millisecond)
		w.Timeout = caddy.Duration(2 * time.Second)
	})
	wr := openWriterForTest(t, w)

	waitFor(t, 20*time.Second, func() bool {
		total, unique, _, _ := h.stats()
		return total >= 2 && unique >= 2
	}, "the decodable WAL lines were not replayed")
	// The endpoint counts a request before it answers it: wait for the
	// writer's own counter, or Close cancels the last in-flight answer and
	// re-exports its chunk (at-least-once).
	waitForWriterExported(t, reader, 2)
	require.NoError(t, wr.Close())

	total, unique, _, _ := h.stats()
	require.Equal(t, 2, total, "only the two decodable lines may be exported")
	require.Equal(t, 2, unique, "both decodable lines carry a distinct request_id")

	skipped := readCounterTotal(t, reader, "otlp_logs_wal_replay_skipped_total")
	require.Equal(t, int64(3), skipped, "every skipped line must be counted in otlp_logs_wal_replay_skipped_total")

	warnings := 0
	for _, line := range strings.Split(warns.String(), "\n") {
		if strings.Contains(line, "[WARN OTLP]") && strings.Contains(line, "WAL") {
			warnings++
		}
	}
	require.Equal(t, 1, warnings, "one warning for the whole replay, not one per skipped line")
}

// TestWALReplayToleratesLineLongerThan64KiB: a WAL line larger than the
// default bufio.Scanner limit (64 KiB) must not end the replay; the lines
// after it still export.
func TestWALReplayToleratesLineLongerThan64KiB(t *testing.T) {
	h := newLeakHandler(endpointAnswers)
	_, addr := createLeakServer(t, h)
	walPath := filepath.Join(t.TempDir(), "wal")

	const small = 100
	lines := make([]string, 0, small+1)
	lines = append(lines, walRecordLine("wal-big", 200000)) // ~200 KiB of pad
	for i := 0; i < small; i++ {
		lines = append(lines, walRecordLine(fmt.Sprintf("wal-after-%04d", i), 0))
	}
	writeWALLines(t, walPath, lines...)

	w := leakTestWriter(t, addr, walPath, func(w *OTLPWriter) {
		w.BatchSize = 10
		w.BatchTimeout = caddy.Duration(100 * time.Millisecond)
		w.MaxRetries = 3
		w.RetryDelay = caddy.Duration(20 * time.Millisecond)
		w.Timeout = caddy.Duration(2 * time.Second)
	})
	openWriterForTest(t, w)

	waitFor(t, 20*time.Second, func() bool {
		total, unique, _, _ := h.stats()
		return total >= small+1 && unique >= small+1
	}, "the lines after the 200 KiB WAL line were not replayed")
}

// TestWALReplayStreamsThroughBoundedMemory: replaying a WAL far larger than
// the retention bound must stream through the bounded batch instead of
// holding the whole WAL in memory.
func TestWALReplayStreamsThroughBoundedMemory(t *testing.T) {
	reader := newManualMetricReader(t)
	h := &slowLeakHandler{leakOTLPHandler: newLeakHandler(endpointAnswers), delay: 20 * time.Millisecond}
	_, addr := createSlowLeakServer(t, h)
	walPath := filepath.Join(t.TempDir(), "wal")

	const count = 20000 // ~14 MiB of WAL
	writeManyWALLines(t, walPath, count)

	w := leakTestWriter(t, addr, walPath, func(w *OTLPWriter) {
		w.BatchSize = 100
		w.BatchTimeout = caddy.Duration(100 * time.Millisecond)
		w.MaxRetries = 3
		w.RetryDelay = caddy.Duration(20 * time.Millisecond)
		w.Timeout = caddy.Duration(2 * time.Second)
	})
	wr := openWriterForTest(t, w)

	maxHeap := 0.0
	done := make(chan struct{})
	sampleStop := make(chan struct{})
	// The sampler's loop ends with the replay; if a wait gives up before
	// that (t.Fatal), the cleanup stops it instead of leaving it sampling
	// for the rest of the binary's run, and waits so maxHeap is settled.
	t.Cleanup(func() { close(sampleStop); <-done })
	go func() {
		defer close(done)
		for {
			select {
			case <-sampleStop:
				return
			default:
			}
			total, _, _, _ := h.stats()
			if total >= count {
				return
			}
			if heap := liveHeapMiB(); heap > maxHeap {
				maxHeap = heap
			}
			time.Sleep(25 * time.Millisecond)
		}
	}()
	waitFor(t, 20*time.Second, func() bool {
		total, _, _, _ := h.stats()
		return total >= count
	}, "the large WAL was never fully replayed")
	// The endpoint counts a request before it answers it: wait for the
	// writer's own counter, or Close cancels the last in-flight answer and
	// re-exports its chunk (at-least-once).
	waitForWriterExported(t, reader, count)
	require.NoError(t, wr.Close())
	<-done

	total, unique, dupes, _ := h.stats()
	require.Equal(t, count, total, "every record in the WAL must be exported exactly once")
	require.Equal(t, count, unique, "every record in the WAL must be exported")
	require.Equal(t, 0, dupes, "replayed records must not be exported twice")

	t.Logf("replay of a %d-record WAL: max live heap %.1f MiB", count, maxHeap)
	if maxHeap > 48 {
		t.Errorf("replay held %.1f MiB of live heap for a WAL drained through a bounded batch; want at most 48 MiB", maxHeap)
	}
}

// TestCloseDuringWALReplayReturnsPromptly is a pin (it must keep holding):
// closing the writer while a large replay is draining into an endpoint that
// accepts connections and never answers must return in seconds, and no
// goroutine may outlive the Close.
func TestCloseDuringWALReplayReturnsPromptly(t *testing.T) {
	h := newLeakHandler(endpointHangs)
	_, addr := createLeakServer(t, h)
	walPath := filepath.Join(t.TempDir(), "wal")

	writeManyWALLines(t, walPath, 20000)

	w := leakTestWriter(t, addr, walPath, func(w *OTLPWriter) {
		w.BatchSize = 100
		w.BatchTimeout = caddy.Duration(100 * time.Millisecond)
		w.MaxRetries = 1
		w.RetryDelay = caddy.Duration(10 * time.Millisecond)
		w.Timeout = caddy.Duration(500 * time.Millisecond)
	})
	g0 := runtime.NumGoroutine()
	wr := openWriterForTest(t, w)

	time.Sleep(time.Second) // let the replay get underway
	start := time.Now()
	require.NoError(t, wr.Close())
	elapsed := time.Since(start)
	t.Logf("Close during a 20000-record replay into a hanging endpoint took %s", elapsed)
	if elapsed > 8*time.Second {
		t.Errorf("Close took %s during WAL replay into an endpoint that never answers; want well under 10s", elapsed)
	}

	time.Sleep(time.Second)
	if g := runtime.NumGoroutine(); g > g0+3 {
		t.Errorf("goroutines after Close during replay: %d before, %d after", g0, g)
	}
}

// TestWALReplayStopsAtTheFrontierWrittenDuringReplay: entries written while
// a large WAL is still replaying belong to this run - the Write path adds
// them to the batch itself, so replaying past the frontier (the file size
// when the writer opened) would export them twice. No request_id may be
// exported twice, and every record of the WAL and of the new entries must be
// exported exactly once.
func TestWALReplayStopsAtTheFrontierWrittenDuringReplay(t *testing.T) {
	reader := newManualMetricReader(t)
	// A short answer delay: with the count bound below the totals (see
	// MaxBatchSize below), nothing pins the replay at a full batch any more,
	// so the replay streams the whole file in a few hundred milliseconds -
	// the first export must answer, and the concurrent writes land, well
	// inside that window.
	h := &slowLeakHandler{leakOTLPHandler: newLeakHandler(endpointAnswers), delay: 20 * time.Millisecond}
	_, addr := createSlowLeakServer(t, h)
	walPath := filepath.Join(t.TempDir(), "wal")

	// Small records, so the retention bound holds the whole replay plus the
	// concurrent writes without dropping anything: nothing may be dropped
	// here, the assertion is on what is exported.
	const walCount = 20000
	f, err := os.Create(walPath)
	require.NoError(t, err)
	bw := bufio.NewWriterSize(f, 1<<20)
	for i := 0; i < walCount; i++ {
		bw.WriteString(walRecordLine(fmt.Sprintf("wal-%06d", i), 0))
		bw.WriteByte('\n')
	}
	require.NoError(t, bw.Flush())
	require.NoError(t, f.Close())

	w := leakTestWriter(t, addr, walPath, func(w *OTLPWriter) {
		w.BatchSize = 100
		w.BatchTimeout = caddy.Duration(100 * time.Millisecond)
		w.MaxRetries = 3
		w.RetryDelay = caddy.Duration(20 * time.Millisecond)
		w.Timeout = caddy.Duration(2 * time.Second)
		// The waiting batch must never meet a retention bound while the
		// concurrent writes arrive, or the Write path drops them
		// (max_batch_size_exceeded). The count bound sits above the totals:
		// the replay plus the fresh entries are 20300 records. The byte
		// bound cannot be met either: the whole run holds at most
		// 20000*1452 + 300*7572 = 31311772 bytes (recordHeapBytes), under
		// the 32 MiB cap, whatever the scheduling.
		w.MaxBatchSize = 30000
	})
	wr := openWriterForTest(t, w)

	// Wait until the replay is streaming out (an export has happened) but
	// the WAL is far from fully exported, then write new entries while it
	// runs: they land in the WAL beyond the frontier and in the batch via
	// the Write path.
	waitFor(t, 30*time.Second, func() bool {
		total, _, _, _ := h.stats()
		return total >= 1
	}, "the replaying WAL never began to export")
	if total, _, _, _ := h.stats(); total >= walCount {
		t.Fatal("the WAL was fully exported before any concurrent write; the test did not exercise the replay window")
	}
	const fresh = 300
	for i := 0; i < fresh; i++ {
		_, b := sizedEntry(0)
		_, err := wr.Write(b)
		require.NoError(t, err)
	}

	waitFor(t, 60*time.Second, func() bool {
		total, unique, _, _ := h.stats()
		return total == walCount+fresh && unique == walCount+fresh
	}, "the WAL and the concurrent entries were not all exported exactly once")
	// The endpoint counts a request before it answers it: wait for the
	// writer's own counter, or Close cancels the last in-flight answer and
	// re-exports its chunk (at-least-once).
	waitForWriterExported(t, reader, walCount+fresh)
	require.NoError(t, wr.Close())

	total, unique, dupes, _ := h.stats()
	require.Equal(t, walCount+fresh, total, "every WAL record and every concurrent entry must be exported")
	require.Equal(t, walCount+fresh, unique, "every record must be exported exactly once")
	require.Zero(t, dupes, "entries written during the replay must not be exported twice (the replay frontier)")
}
