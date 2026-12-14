// Regression tests for the OTLP writer memory leak (task otlp-log-writer-leaks).
//
// Each test below pins one way the writer's memory was able to grow without
// bound, driving the writer the way Caddy does (Provision, OpenWriter, Write,
// Close) against an in-process OTLP endpoint:
//
//   - TestOTLPWriter_ReplayExportsAllWALRecords: WAL replay must stream the
//     WAL through the bounded in-memory batch; the leak loaded the whole WAL
//     and then silently dropped everything above the batch cap.
//   - TestOTLPWriter_ReplayMemoryStaysBounded: replaying a large WAL must not
//     materialize the whole file as live Go objects (the leak did, which is
//     what exhausted the memory of small containers after a restart).
//   - TestOTLPWriter_BatchMemoryBoundedByBytes: the in-memory batch must be
//     bounded by bytes, not only by record count, so large log records cannot
//     accumulate without bound while the endpoint is slow or down.
//   - TestOTLPWriter_CloseCompletesDuringReplay: Close must terminate and
//     release the WAL file and goroutines even while a replay is in progress,
//     and the writer must be usable for repeated open/close (reload) cycles.
package otlplogs

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/caddyserver/caddy/v2"
	"github.com/stretchr/testify/require"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	collectorlogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// leakTestHandler is an in-process OTLP endpoint for the leak tests. It counts
// exported records and can delay every export, block every export, or fail
// every export immediately (endpoint down).
type leakTestHandler struct {
	collectorlogspb.UnimplementedLogsServiceServer
	exported atomic.Int64
	delay    time.Duration // per-export delay when succeeding
	blockFor time.Duration // per-export block (longer than the send timeout)
	failAll  bool          // fail every export immediately
}

func (h *leakTestHandler) Export(ctx context.Context, req *collectorlogspb.ExportLogsServiceRequest) (*collectorlogspb.ExportLogsServiceResponse, error) {
	if h.failAll {
		return nil, status.Error(codes.Unavailable, "leak test: endpoint down")
	}
	if h.blockFor > 0 {
		time.Sleep(h.blockFor)
	} else if h.delay > 0 {
		time.Sleep(h.delay)
	}
	n := int64(0)
	for _, rl := range req.ResourceLogs {
		for _, sl := range rl.ScopeLogs {
			n += int64(len(sl.LogRecords))
		}
	}
	h.exported.Add(n)
	return &collectorlogspb.ExportLogsServiceResponse{}, nil
}

// writeTestWAL writes n log records to path in the writer's own WAL format:
// one json.Marshal'ed logspb.LogRecord per line.
func writeTestWAL(t *testing.T, path string, n int, bodySize int) {
	t.Helper()
	f, err := os.Create(path)
	require.NoError(t, err)
	defer f.Close()

	bw := bufio.NewWriter(f)
	body := strings.Repeat("x", bodySize)
	for i := 0; i < n; i++ {
		rec := &logspb.LogRecord{
			TimeUnixNano: uint64(i) + 1,
			Body: &commonpb.AnyValue{
				Value: &commonpb.AnyValue_StringValue{
					StringValue: fmt.Sprintf("%06d %s", i, body),
				},
			},
		}
		data, err := json.Marshal(rec)
		require.NoError(t, err)
		_, err = bw.Write(data)
		require.NoError(t, err)
		require.NoError(t, bw.WriteByte('\n'))
	}
	require.NoError(t, bw.Flush())
}

func TestOTLPWriter_ReplayExportsAllWALRecords(t *testing.T) {
	handler := &leakTestHandler{delay: 20 * time.Millisecond}
	server, addr := createMockOTLPServer(t, handler)
	defer server.Stop()

	walPath := filepath.Join(t.TempDir(), "wal")
	writeTestWAL(t, walPath, 3000, 200)

	w := &OTLPWriter{
		Endpoint:     addr,
		Protocol:     "grpc",
		Insecure:     true,
		ServiceName:  "leak-test",
		BatchSize:    32,
		BatchTimeout: caddy.Duration(50 * time.Millisecond),
		MaxBatchSize: 64,
		MaxRetries:   1,
		RetryDelay:   caddy.Duration(10 * time.Millisecond),
		Timeout:      caddy.Duration(2 * time.Second),
		WALPath:      walPath,
	}
	require.NoError(t, w.Provision(caddy.Context{}))

	writer, err := w.OpenWriter()
	require.NoError(t, err)
	defer writer.Close()

	// The endpoint delays each export by 20ms, far longer than replay takes to
	// walk the WAL, so with the leak every record beyond the batch cap (64) is
	// dropped before more than a couple of batches can drain.
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) && handler.exported.Load() < 3000 {
		time.Sleep(10 * time.Millisecond)
	}
	require.Equal(t, int64(3000), handler.exported.Load(),
		"WAL replay exported only %d of 3000 records; replay must stream records through the batch instead of loading the whole WAL and dropping the rest",
		handler.exported.Load())
}

func TestOTLPWriter_ReplayMemoryStaysBounded(t *testing.T) {
	handler := &leakTestHandler{failAll: true}
	server, addr := createMockOTLPServer(t, handler)
	defer server.Stop()

	walPath := filepath.Join(t.TempDir(), "wal")
	writeTestWAL(t, walPath, 30000, 3000) // ~90 MB WAL, under the 100 MB cap

	w := &OTLPWriter{
		Endpoint:     addr,
		Protocol:     "grpc",
		Insecure:     true,
		ServiceName:  "leak-test",
		BatchSize:    2000,
		BatchTimeout: caddy.Duration(100 * time.Millisecond),
		MaxBatchSize: 2000,
		MaxRetries:   1,
		RetryDelay:   caddy.Duration(5 * time.Millisecond),
		Timeout:      caddy.Duration(1 * time.Second),
		WALPath:      walPath,
	}
	require.NoError(t, w.Provision(caddy.Context{}))

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	writer, err := w.OpenWriter()
	require.NoError(t, err)
	defer writer.Close()

	// Sample the live heap while the replay runs. With the leak the whole WAL
	// is materialized as live LogRecord objects (at least the file size, here
	// ~90 MB); a fixed writer holds at most one bounded batch (~6 MB here).
	var peak uint64
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		runtime.GC()
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		if ms.HeapAlloc > peak {
			peak = ms.HeapAlloc
		}
		time.Sleep(25 * time.Millisecond)
	}
	delta := int64(peak) - int64(before.HeapAlloc)
	require.Less(t, delta, int64(48<<20),
		"live heap grew by %d MiB during WAL replay of a 90 MB WAL; replay must stream, not load the whole WAL into memory",
		delta>>20)
}

func TestOTLPWriter_BatchMemoryBoundedByBytes(t *testing.T) {
	handler := &leakTestHandler{blockFor: 30 * time.Second}
	server, addr := createMockOTLPServer(t, handler)
	defer server.Stop()

	walPath := filepath.Join(t.TempDir(), "wal")

	// The count caps are set high so they never trigger: with the leak the
	// retained batch is bounded only by record count, and 300 records of 64 KiB
	// stay live in memory while the (blocked) endpoint never drains them.
	w := &OTLPWriter{
		Endpoint:     addr,
		Protocol:     "grpc",
		Insecure:     true,
		ServiceName:  "leak-test",
		BatchSize:    100000,
		BatchTimeout: caddy.Duration(50 * time.Millisecond),
		MaxBatchSize: 100000,
		MaxRetries:   0,
		RetryDelay:   caddy.Duration(time.Millisecond),
		Timeout:      caddy.Duration(5 * time.Second),
		WALPath:      walPath,
	}
	require.NoError(t, w.Provision(caddy.Context{}))

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	writer, err := w.OpenWriter()
	require.NoError(t, err)
	defer writer.Close()

	body := strings.Repeat("y", 64*1024)
	for i := 0; i < 300; i++ {
		entry := fmt.Sprintf(`{"level":"info","ts":1700000000,"msg":"leak probe %d","request":{"uri":"/test/%d","body":%q}}`, i, i, body)
		_, err := writer.Write([]byte(entry))
		require.NoError(t, err)
	}

	time.Sleep(500 * time.Millisecond)
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	delta := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	require.Less(t, delta, int64(14<<20),
		"live heap grew by %d MiB while buffering 300 records of 64 KiB against a blocked endpoint; the batch must be bounded by bytes as well as count",
		delta>>20)
}

func TestOTLPWriter_CloseCompletesDuringReplay(t *testing.T) {
	handler := &leakTestHandler{failAll: true}
	server, addr := createMockOTLPServer(t, handler)
	defer server.Stop()

	walPath := filepath.Join(t.TempDir(), "wal")
	writeTestWAL(t, walPath, 4000, 300)

	goroutinesBefore := runtime.NumGoroutine()

	// Repeated open/write/close cycles stand for configuration reloads: each
	// cycle must release the previous writer completely.
	for cycle := 0; cycle < 3; cycle++ {
		w := &OTLPWriter{
			Endpoint:     addr,
			Protocol:     "grpc",
			Insecure:     true,
			ServiceName:  "leak-test",
			BatchSize:    64,
			BatchTimeout: caddy.Duration(50 * time.Millisecond),
			MaxBatchSize: 128,
			MaxRetries:   1,
			RetryDelay:   caddy.Duration(5 * time.Millisecond),
			Timeout:      caddy.Duration(1 * time.Second),
			WALPath:      walPath,
		}
		require.NoError(t, w.Provision(caddy.Context{}))

		writer, err := w.OpenWriter()
		require.NoError(t, err)
		_, err = writer.Write([]byte(`{"level":"info","msg":"reload cycle"}`))
		require.NoError(t, err)

		closed := make(chan error, 1)
		go func() {
			closed <- writer.Close()
		}()
		select {
		case err := <-closed:
			require.NoError(t, err)
		case <-time.After(10 * time.Second):
			t.Fatal("writer.Close() did not return within 10s while WAL replay was in progress")
		}

		ow := writer.(*otlpWriter)
		require.Nil(t, ow.walFile, "WAL file must be closed after Close")

		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) && runtime.NumGoroutine() > goroutinesBefore+2 {
			time.Sleep(20 * time.Millisecond)
		}
		require.LessOrEqual(t, runtime.NumGoroutine(), goroutinesBefore+2,
			"goroutine count did not return to baseline after Close (leaked writer goroutines)")
	}
}
