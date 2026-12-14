// Package otlplogs provides a Caddy log writer that exports logs via OpenTelemetry Protocol (OTLP).
package otlplogs

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/caddyserver/caddy/v2"
	"github.com/caddyserver/caddy/v2/caddyconfig/caddyfile"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.opentelemetry.io/otel/trace"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	collectorlogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
)

func init() {
	caddy.RegisterModule(OTLPWriter{})

	// Configure global text map propagator
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))
}

// OTLPWriter is an OTLP writer with WAL support for reliability
type OTLPWriter struct {
	// Basic configuration
	Endpoint    string            `json:"endpoint,omitempty"`
	Protocol    string            `json:"protocol,omitempty"`
	Headers     map[string]string `json:"headers,omitempty"`
	Timeout     caddy.Duration    `json:"timeout,omitempty"`
	Insecure    bool              `json:"insecure,omitempty"`
	ServiceName string            `json:"service_name,omitempty"`

	// Resource attributes
	ResourceAttributes map[string]string `json:"resource_attributes,omitempty"`

	// WAL configuration
	WALPath      string         `json:"wal_path,omitempty"`
	BatchSize    int            `json:"batch_size,omitempty"`
	BatchTimeout caddy.Duration `json:"batch_timeout,omitempty"`
	MaxBatchSize int            `json:"max_batch_size,omitempty"` // Maximum batch size to prevent unbounded growth
	MaxWALSize   int64          `json:"max_wal_size,omitempty"`   // Maximum WAL file size in bytes (0 = unlimited)

	// Retry configuration
	MaxRetries int            `json:"max_retries,omitempty"`
	RetryDelay caddy.Duration `json:"retry_delay,omitempty"`

	// TLS
	CACert     string `json:"ca_cert,omitempty"`
	ClientCert string `json:"client_cert,omitempty"`
	ClientKey  string `json:"client_key,omitempty"`

	// Compression
	Compression string `json:"compression,omitempty"`

	// Debug
	Debug bool `json:"debug,omitempty"`

	writer *otlpWriter
}

// otlpWriter handles the actual log writing with WAL
type otlpWriter struct {
	config       OTLPWriter
	resource     *resourcepb.Resource
	grpcConn     *grpc.ClientConn
	grpcClient   collectorlogspb.LogsServiceClient

	// WAL
	walFile   *os.File
	walMu     sync.Mutex
	walPath   string
	walBroken bool // Track if WAL is in broken state

	// Replay state: while a replay is reading the WAL, truncation is deferred
	// so records the replay has not read yet are not lost.
	walReplaying       bool
	walTruncatePending bool

	// Batching
	mu         sync.Mutex
	batch      []*logspb.LogRecord
	batchBytes int // encoded size of the records currently in batch
	batchCh    chan struct{}
	stopCh     chan struct{}
	wg         sync.WaitGroup
	closed     bool

	// Telemetry
	tracer         trace.Tracer
	meter          metric.Meter
	logsExported   metric.Int64Counter
	exportFailures metric.Int64Counter
	exportDuration metric.Float64Histogram
	batchSize      metric.Float64Histogram
	droppedLogs    metric.Int64Counter
	retryAttempts  metric.Int64Counter
}

// Interface guards
var (
	_ caddy.Provisioner     = (*OTLPWriter)(nil)
	_ caddy.WriterOpener    = (*OTLPWriter)(nil)
	_ caddyfile.Unmarshaler = (*OTLPWriter)(nil)
	_ caddy.CleanerUpper    = (*OTLPWriter)(nil)
)

// CaddyModule returns the Caddy module information
func (OTLPWriter) CaddyModule() caddy.ModuleInfo {
	return caddy.ModuleInfo{
		ID:  "caddy.logging.writers.otlp",
		New: func() caddy.Module { return new(OTLPWriter) },
	}
}

// String returns a string representation of the writer
func (w *OTLPWriter) String() string {
	return fmt.Sprintf("otlp writer to %s via %s", w.Endpoint, w.Protocol)
}

// WriterKey returns a unique key for this writer configuration
func (w *OTLPWriter) WriterKey() string {
	return fmt.Sprintf("otlp:%s:%s", w.Protocol, w.Endpoint)
}

// Provision sets up the writer
func (w *OTLPWriter) Provision(ctx caddy.Context) error {
	// Apply environment variables
	if w.Endpoint == "" {
		if ep := os.Getenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT"); ep != "" {
			w.Endpoint = ep
		} else if ep := os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"); ep != "" {
			w.Endpoint = ep
		}
	}

	if w.Protocol == "" {
		if proto := os.Getenv("OTEL_EXPORTER_OTLP_PROTOCOL"); proto != "" {
			w.Protocol = proto
		} else {
			w.Protocol = "grpc"
		}
	}

	// Apply timeout from environment if not set
	if w.Timeout == 0 {
		if timeout := os.Getenv("OTEL_EXPORTER_OTLP_LOGS_TIMEOUT"); timeout != "" {
			if d, err := time.ParseDuration(timeout); err == nil {
				w.Timeout = caddy.Duration(d)
			}
		} else if timeout := os.Getenv("OTEL_EXPORTER_OTLP_TIMEOUT"); timeout != "" {
			if d, err := time.ParseDuration(timeout); err == nil {
				w.Timeout = caddy.Duration(d)
			}
		}
	}

	// Set defaults
	if w.Timeout == 0 {
		w.Timeout = caddy.Duration(10 * time.Second)
	}
	if w.ServiceName == "" {
		if svc := os.Getenv("OTEL_SERVICE_NAME"); svc != "" {
			w.ServiceName = svc
		} else {
			w.ServiceName = "caddy"
		}
	}
	if w.BatchSize == 0 {
		w.BatchSize = 100
	}
	if w.BatchTimeout == 0 {
		w.BatchTimeout = caddy.Duration(5 * time.Second)
	}
	if w.MaxBatchSize == 0 {
		w.MaxBatchSize = 10000 // Default: prevent unbounded growth during outages
	}
	if w.MaxWALSize == 0 {
		w.MaxWALSize = 100 * 1024 * 1024 // Default: 100MB limit to prevent disk exhaustion
	}
	if w.MaxRetries == 0 {
		w.MaxRetries = 3
	}
	if w.RetryDelay == 0 {
		w.RetryDelay = caddy.Duration(1 * time.Second)
	}
	if w.WALPath == "" {
		w.WALPath = filepath.Join(os.TempDir(), "caddy-otlp-wal")
	}

	// Apply insecure setting from environment if not explicitly set
	if !w.Insecure {
		if insecure := os.Getenv("OTEL_EXPORTER_OTLP_LOGS_INSECURE"); insecure == "true" {
			w.Insecure = true
		} else if insecure := os.Getenv("OTEL_EXPORTER_OTLP_INSECURE"); insecure == "true" {
			w.Insecure = true
		}
	}

	// Apply compression from environment if not set
	if w.Compression == "" {
		if comp := os.Getenv("OTEL_EXPORTER_OTLP_LOGS_COMPRESSION"); comp != "" {
			w.Compression = comp
		} else if comp := os.Getenv("OTEL_EXPORTER_OTLP_COMPRESSION"); comp != "" {
			w.Compression = comp
		}
	}

	// Apply certificate paths from environment if not set
	if w.CACert == "" {
		if cert := os.Getenv("OTEL_EXPORTER_OTLP_LOGS_CERTIFICATE"); cert != "" {
			w.CACert = cert
		} else if cert := os.Getenv("OTEL_EXPORTER_OTLP_CERTIFICATE"); cert != "" {
			w.CACert = cert
		}
	}

	if w.ClientCert == "" {
		if cert := os.Getenv("OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE"); cert != "" {
			w.ClientCert = cert
		}
	}

	if w.ClientKey == "" {
		if key := os.Getenv("OTEL_EXPORTER_OTLP_CLIENT_KEY"); key != "" {
			w.ClientKey = key
		}
	}

	// Check for debug environment variable
	if os.Getenv("CADDY_OTLP_DEBUG") == "true" {
		w.Debug = true
	}

	// Parse headers from environment
	if w.Headers == nil {
		w.Headers = make(map[string]string)
	}
	w.parseHeadersFromEnv("OTEL_EXPORTER_OTLP_LOGS_HEADERS")
	w.parseHeadersFromEnv("OTEL_EXPORTER_OTLP_HEADERS")

	// Parse resource attributes from environment
	if w.ResourceAttributes == nil {
		w.ResourceAttributes = make(map[string]string)
	}
	if attrs := os.Getenv("OTEL_RESOURCE_ATTRIBUTES"); attrs != "" {
		pairs := strings.Split(attrs, ",")
		for _, pair := range pairs {
			kv := strings.SplitN(pair, "=", 2)
			if len(kv) == 2 {
				w.ResourceAttributes[strings.TrimSpace(kv[0])] = strings.TrimSpace(kv[1])
			}
		}
	}

	// Validate protocol
	switch strings.ToLower(w.Protocol) {
	case "grpc":
		// Valid
	default:
		return fmt.Errorf("unsupported protocol: %s (only grpc supported)", w.Protocol)
	}

	return nil
}

// Cleanup cleans up resources
func (w *OTLPWriter) Cleanup() error {
	// The actual cleanup happens when the WriteCloser is closed
	return nil
}

// OpenWriter creates a new writer instance
func (w *OTLPWriter) OpenWriter() (io.WriteCloser, error) {
	ow := &otlpWriter{
		config:  *w,
		walPath: w.WALPath,
		batchCh: make(chan struct{}, 1),
		stopCh:  make(chan struct{}),
	}

	// Initialize WAL
	if err := ow.initWAL(); err != nil {
		return nil, fmt.Errorf("failed to initialize WAL: %w", err)
	}

	// Initialize telemetry
	ow.initTelemetry()

	// Initialize resource
	if err := ow.initResource(); err != nil {
		ow.closeWAL()
		return nil, fmt.Errorf("failed to initialize resource: %w", err)
	}

	// Initialize gRPC client
	if err := ow.initGRPC(); err != nil {
		ow.closeWAL()
		return nil, fmt.Errorf("failed to initialize gRPC: %w", err)
	}

	// Start batch processor
	ow.wg.Add(1)
	go ow.processBatches()

	// Replay WAL on startup - track with WaitGroup
	ow.wg.Add(1)
	go func() {
		defer ow.wg.Done()
		ow.replayWAL()
	}()

	return ow, nil
}

// parseHeadersFromEnv parses headers from environment variable
func (w *OTLPWriter) parseHeadersFromEnv(envVar string) {
	if headers := os.Getenv(envVar); headers != "" {
		pairs := strings.Split(headers, ",")
		for _, pair := range pairs {
			kv := strings.SplitN(pair, "=", 2)
			if len(kv) == 2 {
				key := strings.TrimSpace(kv[0])
				value := strings.TrimSpace(kv[1])
				// Only set if not already set
				if _, exists := w.Headers[key]; !exists {
					w.Headers[key] = value
				}
			}
		}
	}
}

// initTelemetry initializes OpenTelemetry tracing and metrics
func (ow *otlpWriter) initTelemetry() {
	ow.tracer = otel.Tracer("caddy-otlp-logs", trace.WithInstrumentationVersion("1.0.0"))
	ow.meter = otel.Meter("caddy-otlp-logs", metric.WithInstrumentationVersion("1.0.0"))

	// Initialize metrics
	var err error
	ow.logsExported, err = ow.meter.Int64Counter(
		"otlp_logs_exported_total",
		metric.WithDescription("Total number of logs successfully exported"),
		metric.WithUnit("1"),
	)
	if err != nil {
		ow.debugf("failed to create logs_exported metric: %v", err)
	}

	ow.exportFailures, err = ow.meter.Int64Counter(
		"otlp_export_failures_total",
		metric.WithDescription("Total number of failed export attempts"),
		metric.WithUnit("1"),
	)
	if err != nil {
		ow.debugf("failed to create export_failures metric: %v", err)
	}

	ow.exportDuration, err = ow.meter.Float64Histogram(
		"otlp_export_duration_seconds",
		metric.WithDescription("Duration of export operations in seconds"),
		metric.WithUnit("s"),
	)
	if err != nil {
		ow.debugf("failed to create export_duration metric: %v", err)
	}

	ow.batchSize, err = ow.meter.Float64Histogram(
		"otlp_batch_size",
		metric.WithDescription("Size of log batches sent"),
		metric.WithUnit("1"),
	)
	if err != nil {
		ow.debugf("failed to create batch_size metric: %v", err)
	}

	ow.droppedLogs, err = ow.meter.Int64Counter(
		"otlp_logs_dropped_total",
		metric.WithDescription("Total number of logs dropped due to full channel"),
		metric.WithUnit("1"),
	)
	if err != nil {
		ow.debugf("failed to create dropped_logs metric: %v", err)
	}

	ow.retryAttempts, err = ow.meter.Int64Counter(
		"otlp_retry_attempts_total",
		metric.WithDescription("Total number of retry attempts"),
		metric.WithUnit("1"),
	)
	if err != nil {
		ow.debugf("failed to create retry_attempts metric: %v", err)
	}
}

// initWAL initializes the Write-Ahead Log
func (ow *otlpWriter) initWAL() error {
	// Create WAL directory if it doesn't exist
	walDir := filepath.Dir(ow.walPath)
	if err := os.MkdirAll(walDir, 0755); err != nil {
		return fmt.Errorf("failed to create WAL directory: %w", err)
	}

	// Open WAL file in append mode
	f, err := os.OpenFile(ow.walPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("failed to open WAL file: %w", err)
	}

	ow.walFile = f
	ow.infof("WAL initialized: %s", ow.walPath)
	return nil
}

// closeWAL closes the WAL file
func (ow *otlpWriter) closeWAL() {
	ow.walMu.Lock()
	defer ow.walMu.Unlock()

	if ow.walFile != nil {
		ow.walFile.Close()
		ow.walFile = nil
	}
}

// initResource creates the OTLP resource
func (ow *otlpWriter) initResource() error {
	attrs := []attribute.KeyValue{
		attribute.String("service.name", ow.config.ServiceName),
	}

	// Add resource attributes from config
	for k, v := range ow.config.ResourceAttributes {
		attrs = append(attrs, attribute.String(k, v))
	}

	res, err := resource.New(context.Background(),
		resource.WithAttributes(attrs...),
		resource.WithHost(),
		resource.WithProcess(),
	)
	if err != nil {
		return err
	}

	// Convert to protobuf
	ow.resource = &resourcepb.Resource{
		Attributes: make([]*commonpb.KeyValue, 0, len(res.Attributes())),
	}
	for _, attr := range res.Attributes() {
		ow.resource.Attributes = append(ow.resource.Attributes, toKeyValue(attr))
	}

	return nil
}

// initGRPC initializes the gRPC client
func (ow *otlpWriter) initGRPC() error {
	opts := []grpc.DialOption{}

	if ow.config.Insecure {
		opts = append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	} else {
		tlsConfig := &tls.Config{}

		// Load CA cert if specified
		if ow.config.CACert != "" {
			caCert, err := os.ReadFile(ow.config.CACert)
			if err != nil {
				return fmt.Errorf("failed to read CA cert: %w", err)
			}
			caCertPool := x509.NewCertPool()
			if !caCertPool.AppendCertsFromPEM(caCert) {
				return fmt.Errorf("failed to parse CA cert")
			}
			tlsConfig.RootCAs = caCertPool
		}

		// Load client cert if specified
		if ow.config.ClientCert != "" && ow.config.ClientKey != "" {
			clientCert, err := tls.LoadX509KeyPair(ow.config.ClientCert, ow.config.ClientKey)
			if err != nil {
				return fmt.Errorf("failed to load client cert: %w", err)
			}
			tlsConfig.Certificates = []tls.Certificate{clientCert}
		}

		opts = append(opts, grpc.WithTransportCredentials(credentials.NewTLS(tlsConfig)))
	}

	// Add compression if specified
	if ow.config.Compression == "gzip" {
		opts = append(opts, grpc.WithDefaultCallOptions(grpc.UseCompressor("gzip")))
	}

	// Add headers if specified
	if len(ow.config.Headers) > 0 {
		opts = append(opts, grpc.WithUnaryInterceptor(ow.headerInterceptor()))
	}

	// Parse endpoint
	endpoint := ow.config.Endpoint
	if u, err := url.Parse(endpoint); err == nil && u.Scheme != "" {
		endpoint = u.Host
		if endpoint == "" {
			endpoint = ow.config.Endpoint
		}
	}

	conn, err := grpc.Dial(endpoint, opts...)
	if err != nil {
		return fmt.Errorf("failed to dial gRPC: %w", err)
	}

	ow.grpcConn = conn
	ow.grpcClient = collectorlogspb.NewLogsServiceClient(conn)

	ow.infof("gRPC client initialized: %s", ow.config.Endpoint)
	return nil
}

// headerInterceptor adds headers to gRPC requests
func (ow *otlpWriter) headerInterceptor() grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply interface{}, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		md := metadata.New(ow.config.Headers)
		ctx = metadata.NewOutgoingContext(ctx, md)
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

// Write implements io.Writer
func (ow *otlpWriter) Write(p []byte) (int, error) {
	ctx := context.Background()
	ctx, span := ow.tracer.Start(ctx, "otlp.Write",
		trace.WithAttributes(
			attribute.Int("log.size", len(p)),
		),
	)
	defer span.End()

	// Parse log entry
	var entry map[string]interface{}
	if err := json.Unmarshal(p, &entry); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to parse log entry")
		ow.debugf("failed to parse log entry: %v", err)
		return len(p), nil // Skip invalid entries
	}

	// Convert to OTLP log record
	record := &logspb.LogRecord{
		TimeUnixNano: uint64(time.Now().UnixNano()),
		Body:         toAnyValue(entry),
	}

	// Extract fields
	if level, ok := entry["level"].(string); ok {
		record.SeverityNumber = toSeverityNumber(level)
		record.SeverityText = level
		span.SetAttributes(attribute.String("log.level", level))
	}
	if ts, ok := entry["ts"].(float64); ok {
		record.TimeUnixNano = uint64(ts * 1e9)
	}
	if msg, ok := entry["msg"].(string); ok {
		record.Body = toAnyValue(msg)
		record.Attributes = toAttributes(entry)
	}

	// Extract trace context - check both snake_case and camelCase
	var hasTraceContext bool
	var traceIDStr string
	if traceID, ok := entry["trace_id"].(string); ok {
		traceIDStr = traceID
	} else if traceID, ok := entry["traceID"].(string); ok {
		traceIDStr = traceID
	}

	if traceIDStr != "" {
		if tid := parseTraceID(traceIDStr); tid != nil {
			record.TraceId = tid
			hasTraceContext = true
			span.SetAttributes(attribute.String("log.trace_id", traceIDStr))
		}
	}

	var spanIDStr string
	if spanID, ok := entry["span_id"].(string); ok {
		spanIDStr = spanID
	} else if spanID, ok := entry["spanID"].(string); ok {
		spanIDStr = spanID
	}

	if spanIDStr != "" {
		if sid := parseSpanID(spanIDStr); sid != nil {
			record.SpanId = sid
			hasTraceContext = true
			span.SetAttributes(attribute.String("log.span_id", spanIDStr))
		}
	}
	span.SetAttributes(attribute.Bool("log.has_trace_context", hasTraceContext))

	// Write to WAL first; the encoded length doubles as the estimate of the
	// record's in-memory size.
	walLen, err := ow.writeToWAL(record)
	if err != nil {
		span.RecordError(err)
		ow.warnf("Failed to write to WAL: %v", err)
	}

	// Add to batch
	ow.addToBatch(record, walLen)

	span.SetStatus(codes.Ok, "log added to batch")
	return len(p), nil
}

// writeToWAL writes a log record to the WAL and returns the encoded length
// of the written line.
func (ow *otlpWriter) writeToWAL(record *logspb.LogRecord) (int, error) {
	ow.walMu.Lock()
	defer ow.walMu.Unlock()

	// Check if WAL is in broken state
	if ow.walBroken {
		return 0, fmt.Errorf("WAL is in broken state")
	}

	if ow.walFile == nil {
		return 0, fmt.Errorf("WAL not initialized")
	}

	// Check WAL file size limit
	if ow.config.MaxWALSize > 0 {
		if stat, err := ow.walFile.Stat(); err == nil {
			if stat.Size() >= ow.config.MaxWALSize {
				ow.warnf("WAL size limit (%d bytes) reached, dropping log", ow.config.MaxWALSize)
				if ow.droppedLogs != nil {
					ctx := context.Background()
					ow.droppedLogs.Add(ctx, 1, metric.WithAttributes(
						attribute.String("reason", "wal_size_limit_exceeded"),
					))
				}
				return 0, fmt.Errorf("WAL size limit exceeded")
			}
		}
	}

	// Marshal record to JSON (simple format)
	data, err := json.Marshal(record)
	if err != nil {
		return 0, err
	}

	// Write to WAL with newline delimiter
	if _, err := ow.walFile.Write(append(data, '\n')); err != nil {
		// Mark WAL as broken on write errors
		ow.walBroken = true
		ow.errorf("WAL write failed, marking as broken: %v", err)
		return 0, err
	}

	// Sync to disk
	if err := ow.walFile.Sync(); err != nil {
		// Mark WAL as broken on sync errors
		ow.walBroken = true
		ow.errorf("WAL sync failed, marking as broken: %v", err)
		return 0, err
	}

	return len(data) + 1, nil
}

// maxInMemoryBatchBytes caps the memory held by the in-memory batch. The
// batch is already bounded by record count (max_batch_size), but records are
// as large as the log entries Caddy writes, so a count cap alone does not
// bound memory. Records dropped here are already in the WAL.
const maxInMemoryBatchBytes = 8 << 20 // 8 MiB

// addToBatch adds a record of the given encoded size to the current batch.
// The batch is bounded both by record count and by bytes.
func (ow *otlpWriter) addToBatch(record *logspb.LogRecord, size int) {
	ow.mu.Lock()
	defer ow.mu.Unlock()

	if ow.closed {
		return
	}

	// Prevent unbounded batch growth during network outages
	if len(ow.batch) >= ow.config.MaxBatchSize {
		ow.warnf("Batch size limit (%d) reached, dropping log to prevent memory exhaustion", ow.config.MaxBatchSize)
		if ow.droppedLogs != nil {
			ctx := context.Background()
			ow.droppedLogs.Add(ctx, 1, metric.WithAttributes(
				attribute.String("reason", "max_batch_size_exceeded"),
			))
		}
		return
	}

	// Bound the batch in bytes as well: a few large log records must not be
	// able to hold as much memory as thousands of small ones. The first
	// record of a batch is always accepted, so a single large record is
	// still exported.
	if len(ow.batch) > 0 && ow.batchBytes+size > maxInMemoryBatchBytes {
		ow.warnf("Batch memory limit (%d bytes) reached, dropping log to prevent memory exhaustion", maxInMemoryBatchBytes)
		if ow.droppedLogs != nil {
			ctx := context.Background()
			ow.droppedLogs.Add(ctx, 1, metric.WithAttributes(
				attribute.String("reason", "max_batch_bytes_exceeded"),
			))
		}
		return
	}

	ow.batch = append(ow.batch, record)
	ow.batchBytes += size

	// Trigger batch send if size threshold reached
	if len(ow.batch) >= ow.config.BatchSize {
		select {
		case ow.batchCh <- struct{}{}:
		default:
		}
	}
}

// awaitBatchRoom blocks until the in-memory batch can take another record,
// or the writer shuts down. It returns false when the writer is closing, so
// callers streaming records into the batch can stop.
func (ow *otlpWriter) awaitBatchRoom() bool {
	for {
		ow.mu.Lock()
		closed := ow.closed
		room := len(ow.batch) < ow.config.MaxBatchSize &&
			ow.batchBytes < maxInMemoryBatchBytes
		ow.mu.Unlock()
		if closed || room {
			return !closed
		}
		select {
		case <-ow.stopCh:
			return false
		case <-time.After(2 * time.Millisecond):
		}
	}
}

// processBatches processes batches periodically or when threshold reached
func (ow *otlpWriter) processBatches() {
	defer ow.wg.Done()

	ticker := time.NewTicker(time.Duration(ow.config.BatchTimeout))
	defer ticker.Stop()

	for {
		select {
		case <-ow.batchCh:
			ow.sendBatchWithRetry()
		case <-ticker.C:
			ow.sendBatchWithRetry()
		case <-ow.stopCh:
			ow.sendBatchWithRetry() // Final flush
			return
		}
	}
}

// sendBatchWithRetry sends a batch with retry logic
func (ow *otlpWriter) sendBatchWithRetry() {
	ow.mu.Lock()
	if len(ow.batch) == 0 {
		ow.mu.Unlock()
		return
	}

	batch := ow.batch
	ow.batch = nil
	ow.batchBytes = 0
	ow.mu.Unlock()

	ctx := context.Background()
	ctx, span := ow.tracer.Start(ctx, "otlp.sendBatchWithRetry",
		trace.WithAttributes(
			attribute.Int("batch.size", len(batch)),
			attribute.Int("max_retries", ow.config.MaxRetries),
		),
	)
	defer span.End()

	var lastErr error

	for attempt := 0; attempt <= ow.config.MaxRetries; attempt++ {
		if attempt > 0 {
			// Record retry attempt metric
			if ow.retryAttempts != nil {
				ow.retryAttempts.Add(ctx, 1,
					metric.WithAttributes(
						attribute.Int("attempt", attempt),
					),
				)
			}

			delay := time.Duration(ow.config.RetryDelay) * time.Duration(attempt)
			ow.debugf("retrying batch send after %v (attempt %d/%d)", delay, attempt, ow.config.MaxRetries)
			span.AddEvent("retry_delay", trace.WithAttributes(
				attribute.Int("attempt", attempt),
				attribute.String("delay", delay.String()),
			))
			time.Sleep(delay)
		}

		err := ow.sendBatch(ctx, batch)

		if err == nil {
			ow.debugf("successfully sent batch of %d logs", len(batch))
			span.SetStatus(codes.Ok, "batch sent successfully")
			span.SetAttributes(attribute.Int("attempts", attempt+1))
			return
		}

		lastErr = err
		span.RecordError(err, trace.WithAttributes(
			attribute.Int("attempt", attempt+1),
		))
		ow.warnf("failed to send batch (attempt %d/%d): %v", attempt+1, ow.config.MaxRetries, err)
	}

	// All retries failed
	// Record export failure metric
	if ow.exportFailures != nil {
		ow.exportFailures.Add(ctx, 1,
			metric.WithAttributes(
				attribute.String("reason", "max_retries_exceeded"),
			),
		)
	}

	span.SetStatus(codes.Error, "max retries exceeded")
	span.SetAttributes(attribute.Int("attempts", ow.config.MaxRetries+1))
	ow.errorf("failed to send batch after %d attempts: %v", ow.config.MaxRetries+1, lastErr)
}

// sendBatch sends the current batch over the network
func (ow *otlpWriter) sendBatch(ctx context.Context, batch []*logspb.LogRecord) error {
	ctx, span := ow.tracer.Start(ctx, "otlp.sendBatch",
		trace.WithAttributes(
			attribute.Int("batch.size", len(batch)),
			attribute.String("protocol", ow.config.Protocol),
			attribute.String("endpoint", ow.config.Endpoint),
		),
	)
	defer span.End()

	// Record batch size metric
	if ow.batchSize != nil {
		ow.batchSize.Record(ctx, float64(len(batch)))
	}

	// Extract trace context from the first log that has it for propagation
	var traceID trace.TraceID
	var spanID trace.SpanID
	var hasTraceContext bool
	for _, log := range batch {
		if len(log.TraceId) == 16 && len(log.SpanId) == 8 {
			copy(traceID[:], log.TraceId)
			copy(spanID[:], log.SpanId)
			hasTraceContext = true
			break
		}
	}

	// If we found trace context, propagate it
	if hasTraceContext {
		spanCtx := trace.NewSpanContext(trace.SpanContextConfig{
			TraceID: traceID,
			SpanID:  spanID,
			Remote:  true,
		})
		ctx = trace.ContextWithSpanContext(ctx, spanCtx)
		span.SetAttributes(attribute.Bool("propagated_context", true))

		// Inject trace context as gRPC metadata headers
		propagator := otel.GetTextMapPropagator()
		carrier := propagation.MapCarrier{}
		propagator.Inject(ctx, carrier)

		// Convert to gRPC metadata
		md, ok := metadata.FromOutgoingContext(ctx)
		if !ok {
			md = metadata.New(nil)
		}
		for k, v := range carrier {
			md.Set(k, v)
		}
		ctx = metadata.NewOutgoingContext(ctx, md)
	}

	// Send via gRPC with timeout
	ctx, cancel := context.WithTimeout(ctx, time.Duration(ow.config.Timeout))
	defer cancel()

	req := &collectorlogspb.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{
			{
				Resource: ow.resource,
				ScopeLogs: []*logspb.ScopeLogs{
					{
						Scope: &commonpb.InstrumentationScope{
							Name:    "caddy",
							Version: "2.0.0",
						},
						LogRecords: batch,
					},
				},
			},
		},
	}

	startTime := time.Now()
	_, err := ow.grpcClient.Export(ctx, req)
	duration := time.Since(startTime).Seconds()

	// Record export duration
	if ow.exportDuration != nil {
		ow.exportDuration.Record(ctx, duration,
			metric.WithAttributes(
				attribute.String("protocol", ow.config.Protocol),
				attribute.Bool("success", err == nil),
			),
		)
	}

	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return err
	}

	// Record successful export
	if ow.logsExported != nil {
		ow.logsExported.Add(ctx, int64(len(batch)),
			metric.WithAttributes(
				attribute.String("protocol", ow.config.Protocol),
			),
		)
	}

	span.SetStatus(codes.Ok, "export successful")

	// On success, truncate WAL
	ow.truncateWAL()
	return nil
}

// truncateWAL truncates the WAL after successful send
func (ow *otlpWriter) truncateWAL() {
	ow.walMu.Lock()
	defer ow.walMu.Unlock()

	if ow.walReplaying {
		// A successful send while the WAL replay is still reading the file
		// must not truncate it: records the replay has not read yet would be
		// lost. Truncate once the replay has finished instead.
		ow.walTruncatePending = true
		ow.debugf("deferring WAL truncation until replay finishes")
		return
	}

	ow.truncateWALLocked()
}

// truncateWALLocked truncates the WAL; ow.walMu must be held.
func (ow *otlpWriter) truncateWALLocked() {
	if ow.walFile == nil {
		return
	}

	// Close old file first, checking for errors
	if err := ow.walFile.Close(); err != nil {
		ow.warnf("Error closing WAL during truncate: %v", err)
	}
	ow.walFile = nil // Set to nil immediately to prevent double-close

	// Attempt to reopen with truncate
	f, err := os.OpenFile(ow.walPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0644)
	if err != nil {
		ow.errorf("Failed to truncate WAL: %v", err)

		// Recovery: try to reopen in append mode to continue operations
		ow.debugf("Attempting WAL recovery by reopening in append mode")
		if recoverFile, recoverErr := os.OpenFile(ow.walPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644); recoverErr == nil {
			ow.walFile = recoverFile
			ow.walBroken = false // Clear broken state on successful recovery
			ow.infof("WAL recovered in append mode")
		} else {
			ow.errorf("WAL recovery failed: %v - WAL is now disabled", recoverErr)
			ow.walBroken = true // Mark as broken
		}
		return
	}

	ow.walFile = f
	ow.walBroken = false // Clear broken state on successful truncate
	ow.debugf("WAL truncated successfully")
}

// replayWAL replays unsent logs from the WAL. The WAL is streamed through
// the bounded in-memory batch: records are handed to the batch as fast as it
// drains, so replaying a WAL of any size holds at most one batch in memory
// (loading the whole WAL at once is what exhausted the memory of small
// containers after a restart).
func (ow *otlpWriter) replayWAL() {
	// Check if we're shutting down
	select {
	case <-ow.stopCh:
		return
	default:
	}

	ow.walMu.Lock()
	walPath := ow.walPath
	ow.walReplaying = true
	ow.walMu.Unlock()

	// Apply a truncation that was deferred while this replay was running
	// (a send succeeded mid-replay), but only after the whole file has been
	// read, so unread records are not wiped.
	defer func() {
		ow.walMu.Lock()
		ow.walReplaying = false
		pending := ow.walTruncatePending
		ow.walTruncatePending = false
		if pending {
			ow.truncateWALLocked()
		}
		ow.walMu.Unlock()
	}()

	// Open WAL for reading
	f, err := os.Open(walPath)
	if err != nil {
		return // No WAL to replay
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	replayed := 0

	for scanner.Scan() {
		// Check for shutdown signal periodically
		select {
		case <-ow.stopCh:
			ow.debugf("WAL replay interrupted by shutdown")
			return
		default:
		}

		var record logspb.LogRecord
		if err := json.Unmarshal(scanner.Bytes(), &record); err != nil {
			continue // Skip invalid entries
		}

		// Wait until the in-memory batch has room for this record: this is
		// what bounds the replay's memory to one batch instead of the whole
		// WAL, and what lets records be exported while the replay runs.
		if !ow.awaitBatchRoom() {
			ow.debugf("WAL replay aborted during batch addition")
			return
		}
		ow.addToBatch(&record, len(scanner.Bytes()))
		replayed++
	}

	if replayed == 0 {
		return
	}

	ow.infof("Replayed %d logs from WAL", replayed)

	// Trigger send
	select {
	case ow.batchCh <- struct{}{}:
	default:
	}
}

// Close implements io.Closer
func (ow *otlpWriter) Close() error {
	ow.mu.Lock()
	if ow.closed {
		ow.mu.Unlock()
		return nil
	}
	ow.closed = true
	ow.mu.Unlock()

	// Stop batch processor
	close(ow.stopCh)
	ow.wg.Wait()

	// Close batchCh to release resources (no more writes will happen after wg.Wait())
	close(ow.batchCh)

	// Close gRPC with context timeout for graceful shutdown
	if ow.grpcConn != nil {
		// Give gRPC connections time to drain
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		// Wait briefly for in-flight RPCs
		done := make(chan struct{})
		go func() {
			ow.grpcConn.Close()
			close(done)
		}()

		select {
		case <-done:
			ow.debugf("gRPC connection closed gracefully")
		case <-ctx.Done():
			ow.warnf("gRPC connection close timed out")
		}
	}

	// Close WAL
	ow.closeWAL()

	ow.infof("Writer closed")
	return nil
}

// Helper methods for logging
func (ow *otlpWriter) debugf(format string, args ...interface{}) {
	if ow.config.Debug {
		fmt.Fprintf(os.Stderr, "[DEBUG OTLP] "+format+"\n", args...)
	}
}

func (ow *otlpWriter) infof(format string, args ...interface{}) {
	fmt.Fprintf(os.Stderr, "[INFO OTLP] "+format+"\n", args...)
}

func (ow *otlpWriter) warnf(format string, args ...interface{}) {
	fmt.Fprintf(os.Stderr, "[WARN OTLP] "+format+"\n", args...)
}

func (ow *otlpWriter) errorf(format string, args ...interface{}) {
	fmt.Fprintf(os.Stderr, "[ERROR OTLP] "+format+"\n", args...)
}

// UnmarshalCaddyfile implements caddyfile.Unmarshaler
func (w *OTLPWriter) UnmarshalCaddyfile(d *caddyfile.Dispenser) error {
	for d.Next() {
		if d.NextArg() {
			return d.ArgErr()
		}

		for d.NextBlock(0) {
			switch d.Val() {
			case "endpoint":
				if !d.NextArg() {
					return d.ArgErr()
				}
				w.Endpoint = d.Val()
			case "protocol":
				if !d.NextArg() {
					return d.ArgErr()
				}
				w.Protocol = d.Val()
			case "service_name":
				if !d.NextArg() {
					return d.ArgErr()
				}
				w.ServiceName = d.Val()
			case "wal_path":
				if !d.NextArg() {
					return d.ArgErr()
				}
				w.WALPath = d.Val()
			case "batch_size":
				if !d.NextArg() {
					return d.ArgErr()
				}
				var size int
				_, err := fmt.Sscanf(d.Val(), "%d", &size)
				if err != nil {
					return d.Errf("invalid batch_size: %v", err)
				}
				w.BatchSize = size
			case "batch_timeout":
				if !d.NextArg() {
					return d.ArgErr()
				}
				dur, err := time.ParseDuration(d.Val())
				if err != nil {
					return d.Errf("invalid batch_timeout duration: %v", err)
				}
				w.BatchTimeout = caddy.Duration(dur)
			case "timeout":
				if !d.NextArg() {
					return d.ArgErr()
				}
				dur, err := time.ParseDuration(d.Val())
				if err != nil {
					return d.Errf("invalid timeout duration: %v", err)
				}
				w.Timeout = caddy.Duration(dur)
			case "max_retries":
				if !d.NextArg() {
					return d.ArgErr()
				}
				var retries int
				_, err := fmt.Sscanf(d.Val(), "%d", &retries)
				if err != nil {
					return d.Errf("invalid max_retries: %v", err)
				}
				w.MaxRetries = retries
			case "insecure":
				w.Insecure = true
			case "compression":
				if !d.NextArg() {
					return d.ArgErr()
				}
				w.Compression = d.Val()
			case "ca_cert":
				if !d.NextArg() {
					return d.ArgErr()
				}
				w.CACert = d.Val()
			case "client_cert":
				if !d.NextArg() {
					return d.ArgErr()
				}
				w.ClientCert = d.Val()
			case "client_key":
				if !d.NextArg() {
					return d.ArgErr()
				}
				w.ClientKey = d.Val()
			case "headers":
				if w.Headers == nil {
					w.Headers = make(map[string]string)
				}
				for d.NextBlock(1) {
					name := d.Val()
					if !d.NextArg() {
						return d.ArgErr()
					}
					w.Headers[name] = d.Val()
				}
			case "resource_attributes":
				if w.ResourceAttributes == nil {
					w.ResourceAttributes = make(map[string]string)
				}
				for d.NextBlock(1) {
					name := d.Val()
					if !d.NextArg() {
						return d.ArgErr()
					}
					w.ResourceAttributes[name] = d.Val()
				}
			case "debug":
				if d.NextArg() {
					val := d.Val()
					if val == "true" {
						w.Debug = true
					} else if val == "false" {
						w.Debug = false
					} else {
						return d.Errf("debug must be 'true' or 'false', got '%s'", val)
					}
				} else {
					w.Debug = true
				}
			default:
				return d.Errf("unrecognized subdirective: %s", d.Val())
			}
		}
	}
	return nil
}

// Helper functions for OTLP conversion

func toKeyValue(attr attribute.KeyValue) *commonpb.KeyValue {
	kv := &commonpb.KeyValue{
		Key: string(attr.Key),
	}

	switch attr.Value.Type() {
	case attribute.STRING:
		kv.Value = &commonpb.AnyValue{
			Value: &commonpb.AnyValue_StringValue{
				StringValue: attr.Value.AsString(),
			},
		}
	case attribute.BOOL:
		kv.Value = &commonpb.AnyValue{
			Value: &commonpb.AnyValue_BoolValue{
				BoolValue: attr.Value.AsBool(),
			},
		}
	case attribute.INT64:
		kv.Value = &commonpb.AnyValue{
			Value: &commonpb.AnyValue_IntValue{
				IntValue: attr.Value.AsInt64(),
			},
		}
	case attribute.FLOAT64:
		kv.Value = &commonpb.AnyValue{
			Value: &commonpb.AnyValue_DoubleValue{
				DoubleValue: attr.Value.AsFloat64(),
			},
		}
	default:
		kv.Value = &commonpb.AnyValue{
			Value: &commonpb.AnyValue_StringValue{
				StringValue: attr.Value.AsString(),
			},
		}
	}

	return kv
}

func toAnyValue(v interface{}) *commonpb.AnyValue {
	switch val := v.(type) {
	case string:
		return &commonpb.AnyValue{
			Value: &commonpb.AnyValue_StringValue{StringValue: val},
		}
	case bool:
		return &commonpb.AnyValue{
			Value: &commonpb.AnyValue_BoolValue{BoolValue: val},
		}
	case int, int32, int64:
		return &commonpb.AnyValue{
			Value: &commonpb.AnyValue_IntValue{IntValue: toInt64(val)},
		}
	case float32, float64:
		return &commonpb.AnyValue{
			Value: &commonpb.AnyValue_DoubleValue{DoubleValue: toFloat64(val)},
		}
	case map[string]interface{}:
		return &commonpb.AnyValue{
			Value: &commonpb.AnyValue_KvlistValue{
				KvlistValue: toKeyValueList(val),
			},
		}
	default:
		// Fallback to string representation
		return &commonpb.AnyValue{
			Value: &commonpb.AnyValue_StringValue{StringValue: fmt.Sprintf("%v", val)},
		}
	}
}

func toAttributes(m map[string]interface{}) []*commonpb.KeyValue {
	attrs := make([]*commonpb.KeyValue, 0, len(m))
	for k, v := range m {
		attrs = append(attrs, &commonpb.KeyValue{
			Key:   k,
			Value: toAnyValue(v),
		})
	}
	return attrs
}

func toKeyValueList(m map[string]interface{}) *commonpb.KeyValueList {
	return &commonpb.KeyValueList{
		Values: toAttributes(m),
	}
}

func toSeverityNumber(level string) logspb.SeverityNumber {
	switch strings.ToLower(level) {
	case "trace":
		return logspb.SeverityNumber_SEVERITY_NUMBER_TRACE
	case "debug":
		return logspb.SeverityNumber_SEVERITY_NUMBER_DEBUG
	case "info":
		return logspb.SeverityNumber_SEVERITY_NUMBER_INFO
	case "warn", "warning":
		return logspb.SeverityNumber_SEVERITY_NUMBER_WARN
	case "error":
		return logspb.SeverityNumber_SEVERITY_NUMBER_ERROR
	case "fatal":
		return logspb.SeverityNumber_SEVERITY_NUMBER_FATAL
	default:
		return logspb.SeverityNumber_SEVERITY_NUMBER_UNSPECIFIED
	}
}

func toInt64(v interface{}) int64 {
	switch val := v.(type) {
	case int:
		return int64(val)
	case int32:
		return int64(val)
	case int64:
		return val
	default:
		return 0
	}
}

func toFloat64(v interface{}) float64 {
	switch val := v.(type) {
	case float32:
		return float64(val)
	case float64:
		return val
	default:
		return 0
	}
}

// parseTraceID parses a trace ID from string to 16-byte array
func parseTraceID(traceID string) []byte {
	traceID = strings.ReplaceAll(traceID, "-", "")
	traceID = strings.ReplaceAll(traceID, " ", "")

	if len(traceID) == 32 {
		if b, err := hex.DecodeString(traceID); err == nil && len(b) == 16 {
			return b
		}
	}

	return nil
}

// parseSpanID parses a span ID from string to 8-byte array
func parseSpanID(spanID string) []byte {
	spanID = strings.ReplaceAll(spanID, "-", "")
	spanID = strings.ReplaceAll(spanID, " ", "")

	if len(spanID) == 16 {
		if b, err := hex.DecodeString(spanID); err == nil && len(b) == 8 {
			return b
		}
	}

	return nil
}