package otlplogs

// Chunk-level export tests: the writer sends a batch in chunks of at most
// maxExportRequestBytes, and a chunk the endpoint confirmed must never be
// sent again by a later attempt of the same batch. A chunk whose call failed
// without an answer (deadline, cancellation, connection lost) may have
// reached the endpoint, so delivering it again is at-least-once, by design.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/caddyserver/caddy/v2"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	collectorlogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// sizedEntry returns a Caddy-shaped access-log entry whose bulk is a pad of
// the given size inside the nested request object, with a unique request_id.
func sizedEntry(pad int) (string, []byte) {
	n := int(leakEntrySeq.Add(1))
	id := fmt.Sprintf("req-%07d", n)
	entry := fmt.Sprintf(`{"level":"info","ts":1700000000.123456,"logger":"http.log.access.log0","msg":"handled request","request_id":"%s","request":{"remote_ip":"10.0.8.21","proto":"HTTP/1.1","method":"GET","host":"www.example.com","uri":"/api/items?pad=%s"},"duration":0.004213,"size":18432,"status":200}`,
		id, strings.Repeat("x", pad))
	return id, []byte(entry)
}

// sizeBoundHandler answers like a collector with the usual 4 MiB message
// limit: every request within the bound is accepted and counted, every
// request above it is refused with ResourceExhausted (what a gRPC server
// does to an oversized message).
type sizeBoundHandler struct {
	*leakOTLPHandler
}

func (h *sizeBoundHandler) Export(ctx context.Context, req *collectorlogspb.ExportLogsServiceRequest) (*collectorlogspb.ExportLogsServiceResponse, error) {
	size := proto.Size(req)
	h.mu.Lock()
	if size > h.maxReq {
		h.maxReq = size
	}
	h.mu.Unlock()
	if size > testMaxExportRequestBytes {
		return nil, status.Error(codes.ResourceExhausted, "message too large")
	}
	return h.leakOTLPHandler.Export(ctx, req)
}

// failCallsHandler answers every network call except the 1-based call
// numbers in fail, which it refuses with Unavailable (a deterministic
// chunk failure). net counts the calls this wrapper saw — the embedded
// handler only counts the ones it answered.
type failCallsHandler struct {
	*leakOTLPHandler
	fail map[int]bool
	net  atomic.Int64
}

func (h *failCallsHandler) Export(ctx context.Context, req *collectorlogspb.ExportLogsServiceRequest) (*collectorlogspb.ExportLogsServiceResponse, error) {
	if h.fail[int(h.net.Add(1))] {
		return nil, status.Error(codes.Unavailable, "endpoint down")
	}
	return h.leakOTLPHandler.Export(ctx, req)
}

// firstCallOnlyHandler answers the first network call and refuses every
// later one while fail is set; clearing fail lets the endpoint answer
// again (the recovery phase of a test).
type firstCallOnlyHandler struct {
	*leakOTLPHandler
	net  atomic.Int64
	fail atomic.Bool
}

func (h *firstCallOnlyHandler) Export(ctx context.Context, req *collectorlogspb.ExportLogsServiceRequest) (*collectorlogspb.ExportLogsServiceResponse, error) {
	if n := h.net.Add(1); h.fail.Load() && n > 1 {
		return nil, status.Error(codes.Unavailable, "endpoint down")
	}
	return h.leakOTLPHandler.Export(ctx, req)
}

// expectedChunkCount packs records built the way Write builds them into
// chunks under the writer's budget, and returns the chunk count — the
// number of successful Export calls a full batch needs.
func expectedChunkCount(t *testing.T, entries [][]byte) int {
	t.Helper()
	const chunkBudget = testMaxExportRequestBytes - 64*1024
	chunks, size := 1, 0
	for _, b := range entries {
		var entry map[string]interface{}
		require.NoError(t, json.Unmarshal(b, &entry))
		record := &logspb.LogRecord{Body: toAnyValue(entry["msg"]), Attributes: toAttributes(entry)}
		n := proto.Size(record)
		if size > 0 && size+n > chunkBudget {
			chunks++
			size = n
			continue
		}
		size += n
	}
	return chunks
}

// readDroppedByReason reads otlp_logs_dropped_total for one drop reason.
func readDroppedByReason(t *testing.T, reader *sdkmetric.ManualReader, reason string) int64 {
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
					for it := dp.Attributes.Iter(); it.Next(); {
						kv := it.Attribute()
						if string(kv.Key) == "reason" && kv.Value.AsString() == reason {
							sum += dp.Value
						}
					}
				}
			}
		}
	}
	return sum
}

// createChunkServer serves any Export handler on 127.0.0.1 with a receive
// limit far above testMaxExportRequestBytes, like createLeakServer.
func createChunkServer(t *testing.T, srv collectorlogspb.LogsServiceServer) (*grpc.Server, string) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer(grpc.MaxRecvMsgSize(64<<20), grpc.MaxSendMsgSize(64<<20))
	collectorlogspb.RegisterLogsServiceServer(server, srv)
	go func() {
		if err := server.Serve(listener); err != nil {
			t.Logf("Server error: %v", err)
		}
	}()
	t.Cleanup(server.Stop)
	return server, listener.Addr().String()
}

// TestOTLPWriter_ChunkRetrySendsConfirmedChunksOnce is the reviewer's case:
// small records followed by one record no request can ever carry (above the
// chunk budget, so the endpoint refuses it with ResourceExhausted like any
// collector with the usual 4 MiB limit) and more small records behind it.
// Every small record must be exported exactly once, no request may exceed
// the bound, and the oversized record must be dropped and counted as such.
func TestOTLPWriter_ChunkRetrySendsConfirmedChunksOnce(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	prev := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() {
		otel.SetMeterProvider(prev)
		_ = reader.Shutdown(context.Background())
	})

	h := &sizeBoundHandler{leakOTLPHandler: newLeakHandler(endpointAnswers)}
	_, addr := createChunkServer(t, h)

	w := leakTestWriter(t, addr, filepath.Join(t.TempDir(), "wal"), func(w *OTLPWriter) {
		w.BatchSize = 1000000 // the count trigger never fires; the ticker drives the sends
		w.BatchTimeout = caddy.Duration(300 * time.Millisecond)
		w.MaxRetries = 2
		w.RetryDelay = caddy.Duration(100 * time.Millisecond)
		w.Timeout = caddy.Duration(2 * time.Second)
	})
	wr, err := w.OpenWriter()
	require.NoError(t, err)

	const smallsBefore, smallsAfter = 100, 50
	for i := 0; i < smallsBefore; i++ {
		_, b := sizedEntry(900)
		_, err := wr.Write(b)
		require.NoError(t, err)
	}
	_, huge := sizedEntry(5 << 20)
	_, err = wr.Write(huge)
	require.NoError(t, err)
	for i := 0; i < smallsAfter; i++ {
		_, b := sizedEntry(900)
		_, err := wr.Write(b)
		require.NoError(t, err)
	}

	deadline := time.Now().Add(90 * time.Second)
	for {
		exported, unique, dupes, _ := h.stats()
		if dupes > 0 {
			require.FailNow(t, "records of an already-confirmed chunk were exported again",
				"exported=%d unique=%d dupes=%d: every retry must resume after the last chunk the endpoint confirmed", exported, unique, dupes)
		}
		if unique == smallsBefore+smallsAfter && exported == unique {
			break
		}
		if time.Now().After(deadline) {
			exported, unique, dupes, maxReq := h.stats()
			t.Fatalf("records were not all exported exactly once: exported=%d unique=%d dupes=%d maxReqBytes=%d",
				exported, unique, dupes, maxReq)
		}
		time.Sleep(50 * time.Millisecond)
	}

	// The endpoint counts a request before it answers it: wait for the
	// writer's own counter, or Close cancels the last in-flight answer and
	// re-exports its chunk (at-least-once).
	waitForWriterExported(t, reader, smallsBefore+smallsAfter)
	require.NoError(t, wr.Close())
	_, unique, dupes, maxReq := h.stats()
	require.Zero(t, dupes, "a chunk the endpoint confirmed must never be sent again")
	require.Equal(t, smallsBefore+smallsAfter, unique, "every record the endpoint can carry must be exported once")
	if maxReq > testMaxExportRequestBytes {
		t.Errorf("largest export request was %d bytes; want at most %d", maxReq, testMaxExportRequestBytes)
	}
	if dropped := readDroppedByReason(t, reader, "record_exceeds_request_budget"); dropped != 1 {
		t.Errorf("records dropped for exceeding the request budget = %d; want exactly 1 (the record no request can carry)", dropped)
	}
}

// TestOTLPWriter_ChunkFailureRetriesOnlyUnsentChunks: the second chunk fails
// twice and the endpoint answers everything after. Every record is exported
// exactly once, and the endpoint sees exactly one call per chunk plus the two
// failed attempts - the confirmed first chunk is never re-sent.
func TestOTLPWriter_ChunkFailureRetriesOnlyUnsentChunks(t *testing.T) {
	reader := newManualMetricReader(t)
	h := &failCallsHandler{leakOTLPHandler: newLeakHandler(endpointAnswers), fail: map[int]bool{2: true, 3: true}}
	_, addr := createChunkServer(t, h)

	w := leakTestWriter(t, addr, filepath.Join(t.TempDir(), "wal"), func(w *OTLPWriter) {
		w.BatchSize = 100 // the count trigger fires the send when the last record lands
		w.BatchTimeout = caddy.Duration(30 * time.Second)
		w.MaxRetries = 2
		w.RetryDelay = caddy.Duration(50 * time.Millisecond)
		w.Timeout = caddy.Duration(2 * time.Second)
	})
	wr, err := w.OpenWriter()
	require.NoError(t, err)

	// ~50 KiB records: two chunks of at most 4 MiB, so the second chunk can
	// fail while the first is confirmed. The pad stays at 50 KiB because the
	// heap estimate counts it (4x at any depth): the whole batch must stay
	// under the 32 MiB retention bound or the Write path starts dropping
	// records the test expects to see exported.
	const total = 100
	entries := make([][]byte, 0, total)
	for i := 0; i < total; i++ {
		_, b := sizedEntry(50_000)
		entries = append(entries, b)
	}
	for _, b := range entries {
		_, err := wr.Write(b)
		require.NoError(t, err)
	}

	waitFor(t, 30*time.Second, func() bool {
		_, unique, _, _ := h.stats()
		return unique == total
	}, "the batch was never fully exported")
	// The endpoint counts a request before it answers it: only once the
	// writer's own counter has resolved the batch is no answer in flight,
	// so Close cannot cancel one and re-export its chunk (at-least-once).
	waitForWriterExported(t, reader, total)
	require.NoError(t, wr.Close())

	exported, unique, dupes, maxReq := h.stats()
	require.Equal(t, total, exported, "every record must be exported")
	require.Equal(t, total, unique, "every record must be exported exactly once")
	require.Zero(t, dupes, "a chunk the endpoint confirmed must never be sent again")
	// One network call per chunk plus the two failed attempts of the second
	// chunk: the confirmed first chunk is never re-sent.
	require.Equal(t, expectedChunkCount(t, entries)+2, int(h.net.Load()),
		"export calls must be one per chunk plus the two failures")
	if maxReq > testMaxExportRequestBytes {
		t.Errorf("largest export request was %d bytes; want at most %d", maxReq, testMaxExportRequestBytes)
	}
}

// TestOTLPWriter_RetriedOutBatchReholdsOnlyUnsentRecords: when the retries of
// a partly sent batch run out, exactly the records no chunk confirmed are
// re-held (count and estimated bytes), and once the endpoint answers each of
// them is exported once and nothing else is.
func TestOTLPWriter_RetriedOutBatchReholdsOnlyUnsentRecords(t *testing.T) {
	reader := newManualMetricReader(t)
	h := &firstCallOnlyHandler{leakOTLPHandler: newLeakHandler(endpointAnswers)}
	h.fail.Store(true)
	_, addr := createChunkServer(t, h)

	w := leakTestWriter(t, addr, filepath.Join(t.TempDir(), "wal"), func(w *OTLPWriter) {
		w.BatchSize = 100
		w.BatchTimeout = caddy.Duration(30 * time.Second) // no ticker send while the test inspects the re-held batch
		w.MaxRetries = 2
		w.RetryDelay = caddy.Duration(50 * time.Millisecond)
		w.Timeout = caddy.Duration(2 * time.Second)
	})
	wr, err := w.OpenWriter()
	require.NoError(t, err)
	ow := wr.(*otlpWriter)

	// ~50 KiB records (see TestOTLPWriter_ChunkFailureRetriesOnlyUnsentChunks
	// for why the pad must stay small): two chunks, the first confirmed.
	const total = 100
	for i := 0; i < total; i++ {
		_, b := sizedEntry(50_000)
		_, err := wr.Write(b)
		require.NoError(t, err)
	}

	// The first chunk is confirmed (call 1), every later call fails, the
	// retries run out and the unsent records are re-held.
	waitFor(t, 30*time.Second, func() bool { return h.net.Load() >= 4 },
		"the retry cycle never ran out")
	time.Sleep(200 * time.Millisecond) // let the re-queue land

	ow.mu.Lock()
	reheld, reheldBytes := len(ow.batch), ow.batchBytes
	ow.mu.Unlock()
	received, _, _, _ := h.stats()
	require.Greater(t, received, 0, "the first chunk must have been confirmed before the failures")
	require.Less(t, received, total, "some records must remain unsent")
	require.Equal(t, total-received, reheld,
		"only the records no chunk confirmed may be re-held after the retries run out (confirmed records must not be re-held with them)")

	ow.mu.Lock()
	wantBytes := 0
	for _, r := range ow.batch {
		wantBytes += recordHeapBytes(r)
	}
	ow.mu.Unlock()
	require.Equal(t, wantBytes, reheldBytes,
		"the re-held byte count must cover only the unsent records, counted again")

	// The endpoint answers again: each unsent record is exported once, and
	// nothing that was already confirmed is exported again.
	h.fail.Store(false)
	select {
	case ow.batchCh <- struct{}{}:
	default:
	}
	waitFor(t, 30*time.Second, func() bool {
		exported, unique, _, _ := h.stats()
		return exported == total && unique == total
	}, "the re-held records were never exported")
	// The endpoint counts a request before it answers it: wait for the
	// writer's own counter, or Close cancels the last in-flight answer and
	// re-exports its chunk (at-least-once).
	waitForWriterExported(t, reader, total)
	require.NoError(t, wr.Close())

	exported, unique, dupes, _ := h.stats()
	require.Equal(t, total, exported, "every record must be exported once in the end")
	require.Equal(t, total, unique, "every record must be exported once in the end")
	require.Zero(t, dupes, "a chunk the endpoint confirmed must never be sent again")
}

// TestOTLPWriter_AbandonedSendNamesUnsentRecords: when the context is done
// while a partly sent batch is between attempts, the writer says how many
// records are not sent, and no record is sent again after the cancellation.
func TestOTLPWriter_AbandonedSendNamesUnsentRecords(t *testing.T) {
	h := &firstCallOnlyHandler{leakOTLPHandler: newLeakHandler(endpointAnswers)}
	h.fail.Store(true)
	_, addr := createChunkServer(t, h)

	// The writer's warnings go to a sink set before OpenWriter starts its
	// goroutines, and are read only after Close has waited for them: a swap
	// of os.Stderr around Close races with warnf's read of it in the
	// goroutine (still inside sendBatchWithRetry when Close returns), and a
	// message printed before the swap would be lost to the pipe.
	var warns bytes.Buffer
	w := leakTestWriter(t, addr, filepath.Join(t.TempDir(), "wal"), func(w *OTLPWriter) {
		w.warnSink = &warns
		w.BatchSize = 100
		w.BatchTimeout = caddy.Duration(30 * time.Second)
		w.MaxRetries = 5
		w.RetryDelay = caddy.Duration(2 * time.Second) // the abandonment lands inside this delay
		w.Timeout = caddy.Duration(2 * time.Second)
	})
	wr, err := w.OpenWriter()
	require.NoError(t, err)

	// ~50 KiB records (see TestOTLPWriter_ChunkFailureRetriesOnlyUnsentChunks
	// for why the pad must stay small): two chunks, the first confirmed.
	const total = 100
	for i := 0; i < total; i++ {
		_, b := sizedEntry(50_000)
		_, err := wr.Write(b)
		require.NoError(t, err)
	}

	// Wait until the first chunk is confirmed and a later chunk has failed,
	// so the send is between attempts when Close cancels the context.
	waitFor(t, 30*time.Second, func() bool { return h.net.Load() >= 2 },
		"the partly sent batch never reached its retry delay")

	// Close cancels the send context; the goroutine abandons the batch and
	// names the unsent records in the sink on its way out (wg.Wait is what
	// orders the buffer's writes before this read).
	closeErr := wr.Close()
	require.NoError(t, closeErr)
	logBytes := warns.Bytes()

	m := regexp.MustCompile(`batch send abandoned, (\d+) records left to the WAL`).FindSubmatch(logBytes)
	require.NotNil(t, m, "no abandonment message after the context was cancelled; stderr: %s", logBytes)
	received, _, _, _ := h.stats()
	require.Greater(t, received, 0, "the first chunk must have been confirmed before the cancellation")
	named, err := strconv.Atoi(string(m[1]))
	require.NoError(t, err)
	require.Equal(t, total-received, named,
		"the abandonment message must name the records not sent, not the whole batch")

	// Nothing is sent again after the cancellation.
	time.Sleep(300 * time.Millisecond)
	after, _, _, _ := h.stats()
	require.Equal(t, received, after, "no record may be sent again after the context was cancelled")
}
