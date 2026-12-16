package otlplogs

// Tests for recordHeapBytes, the estimate the retention bound counts: it
// must count every string, bytes value and wrapper of a record at any depth
// (a Caddy access-log entry keeps its bulk in nested maps like request and
// request.headers), so that the bound bounds the heap the waiting records
// really retain.

import (
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/caddyserver/caddy/v2"
	"github.com/stretchr/testify/require"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	"google.golang.org/protobuf/proto"
)

func strAttr(key, value string) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: key, Value: &commonpb.AnyValue{
		Value: &commonpb.AnyValue_StringValue{StringValue: value},
	}}
}

func kvAttr(key string, values ...*commonpb.KeyValue) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: key, Value: &commonpb.AnyValue{
		Value: &commonpb.AnyValue_KvlistValue{KvlistValue: &commonpb.KeyValueList{Values: values}},
	}}
}

// TestRecordHeapBytesCountsNestedValues: a record whose bulk sits in nested
// Kvlist attributes (the shape toAttributes builds for a Caddy entry's
// request object) must be estimated in the same proportion as a record whose
// bulk sits in top-level strings — several times its marshalled size, never a
// fraction of it.
func TestRecordHeapBytesCountsNestedValues(t *testing.T) {
	bulk := strings.Repeat("n", 100_000)
	flat := &logspb.LogRecord{
		Attributes: []*commonpb.KeyValue{
			strAttr("a", bulk), strAttr("b", bulk), strAttr("c", bulk),
		},
	}
	nested := &logspb.LogRecord{
		Attributes: []*commonpb.KeyValue{
			kvAttr("request", strAttr("a", bulk), strAttr("b", bulk), strAttr("c", bulk)),
		},
	}

	estFlat, estNested := recordHeapBytes(flat), recordHeapBytes(nested)
	sizeFlat, sizeNested := proto.Size(flat), proto.Size(nested)
	t.Logf("flat: estimate=%d proto.Size=%d; nested: estimate=%d proto.Size=%d",
		estFlat, sizeFlat, estNested, sizeNested)

	require.GreaterOrEqual(t, estFlat, sizeFlat, "the flat estimate must cover the marshalled size")
	require.GreaterOrEqual(t, estNested, sizeNested,
		"a record whose bulk is nested must be estimated at least at its marshalled size")
	// The same factors apply at every depth: the nested estimate stands in
	// the same proportion to its marshalled size as the flat one does.
	require.GreaterOrEqual(t, estNested, estFlat-4096,
		"nesting the same strings must not shrink the estimate")
}

// TestRecordHeapBytesNeverBelowMarshalledSize walks record shapes and checks
// the estimate never falls below the marshalled size of the record.
func TestRecordHeapBytesNeverBelowMarshalledSize(t *testing.T) {
	bulk := strings.Repeat("z", 8192)
	shapes := []struct {
		name   string
		record *logspb.LogRecord
	}{
		{"flat strings", &logspb.LogRecord{Attributes: []*commonpb.KeyValue{
			strAttr("uri", bulk), strAttr("agent", bulk),
		}}},
		{"flat scalars", &logspb.LogRecord{Attributes: []*commonpb.KeyValue{
			{Key: "status", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: 200}}},
			{Key: "ok", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: true}}},
			{Key: "duration", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_DoubleValue{DoubleValue: 0.42}}},
		}}},
		{"nested maps three deep", &logspb.LogRecord{Attributes: []*commonpb.KeyValue{
			kvAttr("request", kvAttr("headers", kvAttr("accept", strAttr("value", bulk)))),
		}}},
		{"arrays of maps", &logspb.LogRecord{Attributes: []*commonpb.KeyValue{
			{Key: "items", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_ArrayValue{ArrayValue: &commonpb.ArrayValue{
				Values: []*commonpb.AnyValue{
					{Value: &commonpb.AnyValue_KvlistValue{KvlistValue: &commonpb.KeyValueList{Values: []*commonpb.KeyValue{strAttr("name", bulk)}}}},
					{Value: &commonpb.AnyValue_KvlistValue{KvlistValue: &commonpb.KeyValueList{Values: []*commonpb.KeyValue{strAttr("name", bulk)}}}},
				},
			}}}},
		}}},
		{"bytes", &logspb.LogRecord{Attributes: []*commonpb.KeyValue{
			{Key: "raw", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_BytesValue{BytesValue: []byte(bulk)}}},
		}}},
		{"empty values", &logspb.LogRecord{Attributes: []*commonpb.KeyValue{
			strAttr("empty", ""),
			{Key: "nilvalue", Value: &commonpb.AnyValue{}},
			kvAttr("emptylist"),
			{Key: "nilkvlist", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_KvlistValue{}}},
		}}},
		{"nil fields", &logspb.LogRecord{}},
		{"body string", &logspb.LogRecord{Body: &commonpb.AnyValue{
			Value: &commonpb.AnyValue_StringValue{StringValue: bulk},
		}}},
	}

	for _, shape := range shapes {
		estimate, size := recordHeapBytes(shape.record), proto.Size(shape.record)
		t.Logf("%s: estimate=%d proto.Size=%d", shape.name, estimate, size)
		require.GreaterOrEqualf(t, estimate, size,
			"the estimate for a record of shape %s must cover its marshalled size", shape.name)
	}
	require.GreaterOrEqual(t, recordHeapBytes(nil), 0)
}

// TestOTLPWriter_MemoryBoundedDuringOutageNestedBulk is the outage memory
// test for entries whose bulk is nested (the shape of a real Caddy access
// log entry: the long strings sit inside the request object), with the same
// ceiling as the flat case: the retention bound must hold for that shape too.
func TestOTLPWriter_MemoryBoundedDuringOutageNestedBulk(t *testing.T) {
	h := newLeakHandler(endpointFails)
	_, addr := createLeakServer(t, h)

	w := leakTestWriter(t, addr, filepath.Join(t.TempDir(), "wal"), func(w *OTLPWriter) {
		w.MaxBatchSize = 1 << 30
		w.MaxWALSize = 2 << 30 // the nested-bulk entries fill the default cap long before the run ends
		w.MaxRetries = 1
		w.RetryDelay = caddy.Duration(10 * time.Second)
	})
	wr := openWriterForTest(t, w)

	// ~24 KiB of bulk inside the nested request object per entry.
	const target = 6000
	var written atomic.Int64
	stop, wait := writeSized(t, wr, target, &written, 24_000)

	sampleDone := make(chan struct{})
	stopSampling := sync.OnceFunc(func() { close(sampleDone) })
	// The sampler must not outlive the test either (see writeFrom's
	// cleanup for the writer's own goroutines).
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
			return fmt.Sprintf("writes did not reach %d: %d were done after %s with no write landing for the last 60 s", target, written.Load(), elapsed)
		})
	stop()
	wait()
	stopSampling()
	require.NoError(t, wr.Close())

	sampleMu.Lock()
	defer sampleMu.Unlock()
	sorted := append([]float64(nil), samples...)
	sort.Float64s(sorted)
	t.Logf("memory during outage (nested bulk): written=%d heapSamples=%d heapFirst=%.1f MiB heapPeak=%.1f MiB heapLast=%.1f MiB",
		written.Load(), len(samples), samples[0], sorted[len(sorted)-1], samples[len(samples)-1])
	if peak := sorted[len(sorted)-1]; peak > 72 {
		t.Errorf("live heap peaked at %.1f MiB with the endpoint down; the retention bound must count the nested bulk of the entries", peak)
	}
}

// writeSized is writeFrom for sizedEntry records: 4 goroutines writing
// unique nested-bulk entries until written reaches target. Like writeFrom
// it stops and waits from a registered cleanup, so it cannot outlive the
// test (writeFrom's comment says why).
func writeSized(t *testing.T, wr interface{ Write([]byte) (int, error) }, target int64, written *atomic.Int64, pad int) (stop func(), wait func()) {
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
				_, b := sizedEntry(pad)
				if _, err := wr.Write(b); err != nil {
					return
				}
				time.Sleep(time.Millisecond)
			}
		}()
	}
	stop = sync.OnceFunc(func() { close(stopCh) })
	wait = wg.Wait
	t.Cleanup(func() { stop(); wait() })
	return stop, wait
}
