package otlplogs

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/caddyserver/caddy/v2"
	collectorlogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// testMaxBatchBytesDefault mirrors the product default MaxBatchBytes (see
// Provision). Keep in sync: the writer must never retain more than this many
// bytes of unsent log records, no matter how large individual records are.
const testMaxBatchBytesDefault = 8 << 20 // 8 MiB

// stubUnavailableCollector is an OTLP logs collector that is up but always
// fails exports, like a collector during an outage.
type stubUnavailableCollector struct {
	collectorlogspb.UnimplementedLogsServiceServer
	calls atomic.Int64
	addr  string
}

func (s *stubUnavailableCollector) Export(ctx context.Context, req *collectorlogspb.ExportLogsServiceRequest) (*collectorlogspb.ExportLogsServiceResponse, error) {
	s.calls.Add(1)
	return nil, status.Error(codes.Unavailable, "simulated collector outage")
}

// bigAccessLogLine builds a Caddy access-log entry whose request carries
// kbSize large headers. Caddy logs request headers in full, so records this
// size are normal traffic for deployments behind header-heavy clients.
func bigAccessLogLine(tb testing.TB, kbSize int) []byte {
	tb.Helper()
	headers := make(map[string]interface{}, kbSize)
	for i := 0; i < kbSize; i++ {
		headers[fmt.Sprintf("X-Session-Context-%d", i)] = []interface{}{fmt.Sprintf("%0256d", i)}
	}
	entry := map[string]interface{}{
		"level": "info", "ts": 1734700000.123456, "logger": "http.log.access.log0",
		"msg": "handled request",
		"request": map[string]interface{}{
			"remote_addr": "10.0.0.15:35412", "proto": "HTTP/1.1", "method": "GET",
			"host": "localhost:8080", "uri": "/test/some/path", "headers": headers,
		},
		"duration": 0.001234, "size": 5321, "status": 200,
	}
	line, err := json.Marshal(entry)
	if err != nil {
		tb.Fatalf("marshal entry: %v", err)
	}
	return line
}

// startUnavailableCollector starts an OTLP/gRPC collector that always fails.
func startUnavailableCollector(tb testing.TB) (*stubUnavailableCollector, func()) {
	tb.Helper()
	stub := &stubUnavailableCollector{}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatalf("listen: %v", err)
	}
	server := grpc.NewServer()
	collectorlogspb.RegisterLogsServiceServer(server, stub)
	go server.Serve(listener)
	stub.addr = listener.Addr().String()
	return stub, server.Stop
}

// retainedBatchBytes reports how many bytes of unsent records the writer is
// currently retaining in its batch.
func retainedBatchBytes(ow *otlpWriter) (int64, int) {
	ow.mu.Lock()
	defer ow.mu.Unlock()
	var total int64
	for _, r := range ow.batch {
		total += int64(proto.Size(r))
	}
	return total, len(ow.batch)
}

func newOutageWriter(tb testing.TB, endpoint string, batchSize int, batchTimeout time.Duration) *otlpWriter {
	tb.Helper()
	w := &OTLPWriter{
		Endpoint: endpoint, Protocol: "grpc", Insecure: true, ServiceName: "batchbytes-test",
		BatchSize: batchSize, BatchTimeout: caddy.Duration(batchTimeout), MaxBatchSize: 10000,
		// MaxWALSize 1 keeps the WAL out of the way: the invariant under test is
		// the in-memory batch, and this avoids thousands of WAL fsyncs.
		MaxWALSize: 1, MaxRetries: 3, RetryDelay: caddy.Duration(100 * time.Millisecond),
		Timeout: caddy.Duration(1 * time.Second),
		WALPath: filepath.Join(os.TempDir(), fmt.Sprintf("batchbytes-test-%d.wal", time.Now().UnixNano())),
		Debug:   false,
	}
	if err := w.Provision(caddy.Context{}); err != nil {
		tb.Fatalf("provision: %v", err)
	}
	wc, err := w.OpenWriter()
	if err != nil {
		tb.Fatalf("open writer: %v", err)
	}
	ow := wc.(*otlpWriter)
	tb.Cleanup(func() {
		wc.Close()
		os.Remove(w.WALPath)
	})
	return ow
}

// TestBatchBytesBoundRetainedBatchDuringOutage is the regression test for the
// swarm memory-exhaustion report: with a failing collector and large access-log
// records, the writer must not retain an unbounded number of bytes. The record
// COUNT cap (MaxBatchSize) does not bound bytes at all, so an outage under
// header-heavy traffic used to retain hundreds of MB in a 256M container until
// the OOM killer reaped the task.
func TestBatchBytesBoundRetainedBatchDuringOutage(t *testing.T) {
	stub, stopCollector := startUnavailableCollector(t)
	defer stopCollector()

	// No flush can fire during the flood (batch count far below BatchSize,
	// timeout long), so everything written is retained when we measure.
	ow := newOutageWriter(t, stub.addr, 10000, 60*time.Second)

	line := bigAccessLogLine(t, 40) // ~13 KB per record
	for i := 0; i < 1000; i++ {
		if _, err := ow.Write(line); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}

	retained, records := retainedBatchBytes(ow)
	t.Logf("retained batch: %d bytes over %d records after %d export attempts", retained, records, stub.calls.Load())
	if retained > testMaxBatchBytesDefault {
		t.Fatalf("writer retained %d bytes (%.1f MB) of unsent records during a collector outage; the batch must stay under %d bytes",
			retained, float64(retained)/(1024*1024), testMaxBatchBytesDefault)
	}
}

// TestBatchBytesCounterResetsAfterDrain guards the byte budget's accounting:
// after a batch is drained (sent-and-dropped during the outage), the budget
// must be available again, so later records are still admitted.
func TestBatchBytesCounterResetsAfterDrain(t *testing.T) {
	stub, stopCollector := startUnavailableCollector(t)
	defer stopCollector()

	ow := newOutageWriter(t, stub.addr, 100, 60*time.Second)

	line := bigAccessLogLine(t, 40)
	// Flood well past several 100-record flush cycles. Every cycle drains the
	// batch and drops it after failed retries.
	for i := 0; i < 800; i++ {
		if _, err := ow.Write(line); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	// Let in-flight retry cycles settle.
	time.Sleep(2 * time.Second)

	// These records must still be admitted: the drained batches gave their
	// byte budget back.
	for i := 0; i < 10; i++ {
		if _, err := ow.Write(line); err != nil {
			t.Fatalf("post-drain write %d: %v", i, err)
		}
	}

	ow.mu.Lock()
	retained := int64(0)
	records := len(ow.batch)
	for _, r := range ow.batch {
		retained += int64(proto.Size(r))
	}
	ow.mu.Unlock()
	if records == 0 {
		t.Fatalf("no records admitted after batch drains: byte budget was not given back (retained=%d)", retained)
	}
	if retained > testMaxBatchBytesDefault {
		t.Fatalf("retained %d bytes after drains; budget is %d", retained, testMaxBatchBytesDefault)
	}
}
