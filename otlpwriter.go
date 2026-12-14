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
	"strconv"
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
	"google.golang.org/protobuf/proto"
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

	// Memory bound for the in-memory batch (estimated bytes) and the
	// bounded shutdown budget for Close.
	MaxBatchBytes   int64          `json:"max_batch_bytes,omitempty"`   // Maximum estimated bytes held by the in-memory batch
	ShutdownTimeout caddy.Duration `json:"shutdown_timeout,omitempty"` // Bounded shutdown budget for Close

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

	// Lifecycle: ctx is cancelled by Close so in-flight exports and retry
	// waits abort promptly instead of blocking teardown.
	ctx       context.Context
	cancel    context.CancelFunc
	closeOnce sync.Once

	// WAL
	walFile    *os.File
	walMu      sync.Mutex
	walPath    string
	walBroken  bool       // Track if WAL is in broken state
	walEnd     int64      // Current WAL size (append offset), guarded by walMu
	sentOffset int64      // Bytes of the WAL durably exported, guarded by walMu

	// Batching
	mu              sync.Mutex
	batch           []*logspb.LogRecord
	batchBytes      int64               // Estimated bytes held by the current batch
	batchStartWAL   int64               // WAL offset where the current batch begins
	batchMaxWALEnd  int64               // End of the contiguous WAL range the batch covers
	batchFull       bool                // Byte cap rejected a record: refuse more until the flush
	batchContiguous bool                // [batchStartWAL, batchMaxWALEnd) has no gaps
	batchCh         chan struct{}
	stopCh          chan struct{}
	wg              sync.WaitGroup
	closed          bool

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
	if w.MaxBatchBytes == 0 {
		w.MaxBatchBytes = 16 * 1024 * 1024 // Default: 16MB byte bound for the in-memory batch
	}
	if w.MaxWALSize == 0 {
		w.MaxWALSize = 100 * 1024 * 1024 // Default: 100MB limit to prevent disk exhaustion
	}
	if w.MaxRetries == 0 {
		w.MaxRetries = 3
	}
	if w.MaxRetries < 0 {
		w.MaxRetries = 0 // never skip the export loop entirely
	}
	if w.RetryDelay == 0 {
		w.RetryDelay = caddy.Duration(1 * time.Second)
	}
	if w.ShutdownTimeout == 0 {
		w.ShutdownTimeout = caddy.Duration(5 * time.Second)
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
	// Caddy v2.8.4 lifecycle: the config module (OTLPWriter) is provisioned
	// once per config load, while OpenWriter may be called for the same
	// provisioned module by multiple log entries; the returned WriteCloser's
	// Close is called by Caddy when the writer is no longer referenced by
	// any active config. The WAL and the gRPC connection are owned by the
	// otlpWriter instances (per OpenWriter), not by this config module, so
	// there is deliberately nothing to release here: releasing shared state
	// in Cleanup would break writers still referenced by another config.
	return nil
}

// OpenWriter creates a new writer instance
func (w *OTLPWriter) OpenWriter() (io.WriteCloser, error) {
	ctx, cancel := context.WithCancel(context.Background())
	ow := &otlpWriter{
		config:  *w,
		walPath: w.WALPath,
		batchCh: make(chan struct{}, 1),
		stopCh:  make(chan struct{}),
		ctx:     ctx,
		cancel:  cancel,
	}

	// Initialize WAL
	if err := ow.initWAL(); err != nil {
		cancel()
		return nil, fmt.Errorf("failed to initialize WAL: %w", err)
	}

	// Initialize telemetry
	ow.initTelemetry()

	// Initialize resource
	if err := ow.initResource(); err != nil {
		cancel()
		ow.closeWAL()
		return nil, fmt.Errorf("failed to initialize resource: %w", err)
	}

	// Initialize gRPC client
	if err := ow.initGRPC(); err != nil {
		cancel()
		ow.closeWAL()
		return nil, fmt.Errorf("failed to initialize gRPC: %w", err)
	}

	// Start batch processor
	ow.wg.Add(1)
	go ow.processBatches()

	// Stream any WAL backlog (restart after an outage) - one bounded
	// goroutine that keeps draining until it catches up.
	ow.wg.Add(1)
	go ow.drainWAL()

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
	if stat, err := f.Stat(); err == nil {
		ow.walEnd = stat.Size()
	}

	// Load the durable sent offset: everything before it has already been
	// exported by a previous writer instance.
	ow.loadSentOffset()

	ow.infof("WAL initialized: %s (sent offset: %d)", ow.walPath, ow.sentOffset)
	return nil
}

// offsetPath is the sidecar file holding the durable sent offset
func (ow *otlpWriter) offsetPath() string {
	return ow.walPath + ".offset"
}

// loadSentOffset reads the durable sent offset and clamps it to the WAL size.
func (ow *otlpWriter) loadSentOffset() {
	data, err := os.ReadFile(ow.offsetPath())
	if err != nil {
		return // No offset file: nothing sent yet
	}
	off, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
	if err != nil || off < 0 {
		ow.warnf("Ignoring invalid WAL offset %q", string(data))
		return
	}
	if off > ow.walEnd {
		// Stale offset (crash between persist and swap): restart from the
		// beginning; at worst this re-sends records, it never loses any.
		ow.warnf("WAL offset %d beyond WAL size %d, resetting to 0", off, ow.walEnd)
		return
	}
	ow.sentOffset = off
}

// persistSentOffsetLocked durably stores the sent offset; caller holds walMu.
func (ow *otlpWriter) persistSentOffsetLocked() {
	f, err := os.OpenFile(ow.offsetPath(), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0644)
	if err != nil {
		ow.warnf("Failed to persist WAL offset: %v", err)
		return
	}
	if _, err := f.WriteString(strconv.FormatInt(ow.sentOffset, 10)); err != nil {
		ow.warnf("Failed to write WAL offset: %v", err)
	}
	if err := f.Sync(); err != nil {
		ow.warnf("Failed to sync WAL offset: %v", err)
	}
	f.Close()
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

	// Write to WAL first
	walStart, walEnd, err := ow.writeToWAL(record)
	if err != nil {
		span.RecordError(err)
		ow.warnf("Failed to write to WAL: %v", err)
	}

	// Add to batch
	ow.addToBatch(record, walStart, walEnd)

	span.SetStatus(codes.Ok, "log added to batch")
	return len(p), nil
}

// writeToWAL writes a log record to the WAL and returns the byte range the
// record occupies in the file (start, end). On failure the current append
// offset is returned for both so callers never see a bogus range.
func (ow *otlpWriter) writeToWAL(record *logspb.LogRecord) (int64, int64, error) {
	ow.walMu.Lock()
	defer ow.walMu.Unlock()

	// Check if WAL is in broken state
	if ow.walBroken {
		return ow.walEnd, ow.walEnd, fmt.Errorf("WAL is in broken state")
	}

	if ow.walFile == nil {
		return ow.walEnd, ow.walEnd, fmt.Errorf("WAL not initialized")
	}

	// Check WAL file size limit
	if ow.config.MaxWALSize > 0 {
		if ow.walEnd >= ow.config.MaxWALSize {
			ow.warnf("WAL size limit (%d bytes) reached, dropping log", ow.config.MaxWALSize)
			if ow.droppedLogs != nil {
				ctx := context.Background()
				ow.droppedLogs.Add(ctx, 1, metric.WithAttributes(
					attribute.String("reason", "wal_size_limit_exceeded"),
				))
			}
			return ow.walEnd, ow.walEnd, fmt.Errorf("WAL size limit exceeded")
		}
	}

	// Marshal record to JSON (simple format)
	data, err := json.Marshal(record)
	if err != nil {
		return ow.walEnd, ow.walEnd, err
	}

	start := ow.walEnd

	// Write to WAL with newline delimiter
	if _, err := ow.walFile.Write(append(data, '\n')); err != nil {
		// Mark WAL as broken on write errors
		ow.walBroken = true
		ow.errorf("WAL write failed, marking as broken: %v", err)
		return ow.walEnd, ow.walEnd, err
	}
	ow.walEnd += int64(len(data)) + 1

	// Sync to disk
	if err := ow.walFile.Sync(); err != nil {
		// Mark WAL as broken on sync errors
		ow.walBroken = true
		ow.errorf("WAL sync failed, marking as broken: %v", err)
		return ow.walEnd, ow.walEnd, err
	}

	return start, ow.walEnd, nil
}

// recordOverhead is the fixed per-record estimate added on top of the
// serialized record size when bounding batch memory.
const recordOverhead = 64

// addToBatch adds a record to the current batch. walStart/walEnd are the
// byte range the record occupies in the WAL, tracked so a successful batch
// send can advance the durable sent offset over exactly the records it
// exported. Two guards keep that bookkeeping lossless:
//
//   - When a cap (record count or estimated bytes) rejects a record, the
//     batch is full: no further record is admitted until the flush detaches
//     it, so a later, smaller record can never join a batch whose flushed
//     range would then skip the rejected record's WAL bytes.
//   - batchMaxWALEnd only covers a contiguous WAL range starting at
//     batchStartWAL. A record appended out of order (concurrent writers) or
//     after a rejected one marks the batch non-contiguous and stops the
//     range at the last contiguous end, so advanceSentOffset never jumps
//     over unsent bytes; the streaming drain re-exports whatever the batch
//     could not vouch for (at-least-once, never loss).
func (ow *otlpWriter) addToBatch(record *logspb.LogRecord, walStart, walEnd int64) {
	ow.mu.Lock()
	defer ow.mu.Unlock()

	if ow.closed {
		return
	}

	size := int64(proto.Size(record)) + recordOverhead

	// Prevent unbounded batch growth during network outages: cap both the
	// record count and the estimated bytes held in memory. The first record
	// is always admitted so a single oversized record cannot wedge the
	// pipeline (it is also durable in the WAL for the streaming drain).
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
	if ow.batchFull {
		// The byte cap already rejected a record for this batch: keep
		// refusing records (they stay durable in the WAL) until the flush
		// empties the batch, so a smaller record cannot extend the flushed
		// range past the rejected record's WAL bytes.
		if ow.droppedLogs != nil {
			ctx := context.Background()
			ow.droppedLogs.Add(ctx, 1, metric.WithAttributes(
				attribute.String("reason", "max_batch_bytes_exceeded"),
			))
		}
		return
	}
	if ow.config.MaxBatchBytes > 0 && len(ow.batch) > 0 && ow.batchBytes+size > ow.config.MaxBatchBytes {
		// Freeze the batch at the byte cap and flush it promptly: the
		// rejected record is durable in the WAL, and the streaming drain
		// delivers it (and anything refused while frozen) after this batch.
		ow.batchFull = true
		if ow.droppedLogs != nil {
			ctx := context.Background()
			ow.droppedLogs.Add(ctx, 1, metric.WithAttributes(
				attribute.String("reason", "max_batch_bytes_exceeded"),
			))
		}
		select {
		case ow.batchCh <- struct{}{}:
		default:
		}
		return
	}

	if len(ow.batch) == 0 {
		ow.batchStartWAL = walStart
		ow.batchMaxWALEnd = walEnd
		ow.batchContiguous = walEnd > walStart
	} else if ow.batchContiguous && walStart == ow.batchMaxWALEnd {
		// Contiguous extension: the batch still vouches for every byte in
		// [batchStartWAL, walEnd).
		ow.batchMaxWALEnd = walEnd
	} else {
		// Gap (concurrent writers, or a WAL write failure returned a
		// zero-width range): stop the flushable range at the last
		// contiguous end. Records past the gap are still exported with the
		// batch, but the sent offset is never advanced over the gap - the
		// drain re-exports from there.
		ow.batchContiguous = false
	}
	ow.batchBytes += size
	ow.batch = append(ow.batch, record)

	// Trigger batch send if size threshold reached
	if len(ow.batch) >= ow.config.BatchSize {
		select {
		case ow.batchCh <- struct{}{}:
		default:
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
			ow.sendBatchWithRetry(ow.ctx)
		case <-ticker.C:
			ow.sendBatchWithRetry(ow.ctx)
		case <-ow.stopCh:
			// Final flush under a bounded budget so Close never waits out
			// the full retry schedule; unsent records stay durable in the WAL.
			flushCtx, cancel := context.WithTimeout(ow.ctx, time.Duration(ow.config.ShutdownTimeout))
			ow.sendBatchWithRetry(flushCtx)
			cancel()
			return
		}
	}
}

// releaseChunk drops the slice's references to the exported records so the
// backing array does not pin them until it is overwritten.
func (ow *otlpWriter) releaseChunk(chunk []*logspb.LogRecord) {
	for i := range chunk {
		chunk[i] = nil
	}
}

// sendBatchWithRetry detaches the current in-memory batch and exports it.
// On failure the records remain durable in the WAL (the streaming drain
// re-exports them once the collector recovers), so the batch memory can be
// released immediately.
func (ow *otlpWriter) sendBatchWithRetry(ctx context.Context) {
	ow.mu.Lock()
	if len(ow.batch) == 0 {
		ow.mu.Unlock()
		return
	}
	batch := ow.batch
	start := ow.batchStartWAL
	end := ow.batchMaxWALEnd
	ow.batch = nil
	ow.batchBytes = 0
	ow.batchStartWAL = 0
	ow.batchMaxWALEnd = 0
	ow.batchFull = false
	ow.batchContiguous = true
	ow.mu.Unlock()

	err := ow.sendChunk(ctx, batch)
	ow.releaseChunk(batch)
	if err != nil {
		return // offset not advanced: records stay durable in the WAL
	}

	ow.advanceSentOffset(start, end)
}

// retryDelayCap bounds a single retry backoff so a long RetryDelay cannot
// stall the flush loop for tens of seconds per attempt.
const retryDelayCap = 10 * time.Second

// sendChunk exports one batch of records with bounded, context-aware
// retries. It returns a non-nil error only when the chunk was NOT exported.
func (ow *otlpWriter) sendChunk(ctx context.Context, batch []*logspb.LogRecord) error {
	ctx, span := ow.tracer.Start(ctx, "otlp.sendBatchWithRetry",
		trace.WithAttributes(
			attribute.Int("batch.size", len(batch)),
			attribute.Int("max_retries", ow.config.MaxRetries),
		),
	)
	defer span.End()

	var lastErr error

	// Total wall-clock retry budget for this chunk: once exhausted, the
	// chunk is given up on for this flush (it stays durable in the WAL and
	// the streaming drain re-exports it), so a dead collector cannot stall
	// the flush loop for the full timeout x attempts schedule.
	retryBudget := time.Duration(ow.config.RetryDelay) * time.Duration(ow.config.MaxRetries+1)
	if retryBudget > retryDelayCap {
		retryBudget = retryDelayCap
	}
	if retryBudget < time.Second {
		retryBudget = time.Second
	}
	chunkStart := time.Now()

	for attempt := 0; attempt <= ow.config.MaxRetries; attempt++ {
		if attempt > 0 {
			if time.Since(chunkStart) > retryBudget {
				ow.debugf("retry budget %v exhausted, giving up on this flush (records stay in the WAL)", retryBudget)
				break
			}
			// Record retry attempt metric
			if ow.retryAttempts != nil {
				ow.retryAttempts.Add(ctx, 1,
					metric.WithAttributes(
						attribute.Int("attempt", attempt),
					),
				)
			}

			delay := time.Duration(ow.config.RetryDelay) * time.Duration(attempt)
			if delay > retryDelayCap {
				delay = retryDelayCap
			}
			ow.debugf("retrying batch send after %v (attempt %d/%d)", delay, attempt, ow.config.MaxRetries)
			span.AddEvent("retry_delay", trace.WithAttributes(
				attribute.Int("attempt", attempt),
				attribute.String("delay", delay.String()),
			))

			timer := time.NewTimer(delay)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			}
		}

		err := ow.sendBatch(ctx, batch)

		if err == nil {
			ow.debugf("successfully sent batch of %d logs", len(batch))
			span.SetStatus(codes.Ok, "batch sent successfully")
			span.SetAttributes(attribute.Int("attempts", attempt+1))
			return nil
		}

		lastErr = err
		span.RecordError(err, trace.WithAttributes(
			attribute.Int("attempt", attempt+1),
		))
		ow.warnf("failed to send batch (attempt %d/%d): %v", attempt+1, ow.config.MaxRetries, err)

		if ctx.Err() != nil {
			// The writer is shutting down (or the flush budget expired):
			// stop retrying; the records are durable in the WAL.
			break
		}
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
	ow.errorf("failed to send batch after retries: %v", lastErr)
	return lastErr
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

	return nil
}

// advanceSentOffset marks [start, end) of the WAL as durably exported and
// compacts the file when it is safe. Two guards make this lossless:
// addToBatch freezes a batch whose cap rejected a record and never extends
// batchMaxWALEnd across a gap, so callers only pass ranges their batch
// covered contiguously; and this function only advances when the range is
// contiguous with the current offset. The sent offset therefore never
// jumps over unsent bytes - anything a batch could not vouch for is
// re-exported by the streaming drain (at-least-once).
func (ow *otlpWriter) advanceSentOffset(start, end int64) {
	ow.walMu.Lock()
	defer ow.walMu.Unlock()

	if start != ow.sentOffset || end <= ow.sentOffset {
		// Not contiguous (the drain has not caught up to this range yet):
		// leave the offset alone; the drain re-exports and advances.
		return
	}
	ow.sentOffset = end
	ow.persistSentOffsetLocked()
	ow.compactWALLocked()
}

// compactWALLocked reclaims WAL space once enough bytes have been exported.
// When everything is exported the file is truncated in place; otherwise, once
// at least a threshold has been exported, the unsent tail is streamed into a
// temp file that atomically replaces the WAL. The offset is persisted BEFORE
// any swap, so a crash at worst re-sends records - it never loses any.
// Caller holds walMu, so no append can be lost by the swap.
func (ow *otlpWriter) compactWALLocked() {
	if ow.walFile == nil || ow.walBroken || ow.sentOffset <= 0 {
		return
	}

	if ow.sentOffset >= ow.walEnd {
		// Everything exported: truncate in place (the O_APPEND handle writes
		// at the new end, which is 0).
		ow.sentOffset = 0
		ow.persistSentOffsetLocked()
		if err := ow.walFile.Truncate(0); err != nil {
			ow.warnf("Failed to truncate WAL: %v", err)
		}
		ow.walEnd = 0
		ow.debugf("WAL truncated successfully")
		return
	}

	threshold := int64(1 << 20) // 1MB
	if ow.config.MaxWALSize > 0 && ow.config.MaxWALSize/2 > threshold {
		threshold = ow.config.MaxWALSize / 2
	}
	if ow.sentOffset < threshold {
		return
	}

	// Rewrite the unsent tail [sentOffset, walEnd) into a temp file and swap.
	r, err := os.Open(ow.walPath)
	if err != nil {
		ow.warnf("Failed to open WAL for compaction: %v", err)
		return
	}
	if _, err := r.Seek(ow.sentOffset, io.SeekStart); err != nil {
		r.Close()
		ow.warnf("Failed to seek WAL for compaction: %v", err)
		return
	}
	tmpPath := ow.walPath + ".compact"
	tmp, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0644)
	if err != nil {
		r.Close()
		ow.warnf("Failed to create WAL compaction temp file: %v", err)
		return
	}
	n, copyErr := io.Copy(tmp, r)
	syncErr := tmp.Sync()
	tmp.Close()
	r.Close()
	if copyErr != nil || syncErr != nil {
		ow.warnf("Failed to compact WAL (copy=%v, sync=%v)", copyErr, syncErr)
		os.Remove(tmpPath)
		return
	}

	// Point of commitment: persist offset 0 first (crash-safe: worst case is
	// a full re-send), then swap the file.
	ow.sentOffset = 0
	ow.persistSentOffsetLocked()
	if err := ow.walFile.Close(); err != nil {
		ow.warnf("Error closing WAL during compaction: %v", err)
	}
	ow.walFile = nil
	if err := os.Rename(tmpPath, ow.walPath); err != nil {
		ow.warnf("Failed to swap compacted WAL into place: %v", err)
		os.Remove(tmpPath)
	}
	f, err := os.OpenFile(ow.walPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		ow.errorf("WAL recovery after compaction failed: %v - WAL is now disabled", err)
		ow.walBroken = true
		return
	}
	ow.walFile = f
	ow.walBroken = false
	if stat, err := f.Stat(); err == nil {
		ow.walEnd = stat.Size()
	} else {
		ow.walEnd = n
	}
	ow.debugf("WAL compacted, %d bytes now at offset 0", n)
}

// drainWAL streams the unsent WAL backlog to the collector in bounded
// chunks (one goroutine per writer). It runs at startup (restart with a
// populated WAL) and keeps polling, so a backlog built during a collector
// outage is drained as soon as the collector recovers.
func (ow *otlpWriter) drainWAL() {
	defer ow.wg.Done()

	for {
		select {
		case <-ow.stopCh:
			return
		case <-ow.ctx.Done():
			return
		default:
		}

		progressed, err := ow.drainOneChunk()
		if err != nil {
			ow.debugf("WAL drain chunk failed: %v", err)
		}
		if progressed {
			continue
		}

		// Caught up (or a failed chunk): wait before polling again, but stay
		// responsive to shutdown.
		wait := time.Duration(ow.config.BatchTimeout)
		if wait <= 0 {
			wait = time.Second
		}
		if err != nil && wait > time.Second {
			wait = time.Second
		}
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-ow.stopCh:
			timer.Stop()
			return
		case <-ow.ctx.Done():
			timer.Stop()
			return
		}
	}
}

// drainOneChunk reads one bounded chunk of unsent records from the WAL
// (bounded by BOTH BatchSize and MaxBatchBytes) and exports it directly -
// replayed records never enter the count-capped in-memory batch, so they
// cannot be silently dropped. Lines longer than any buffer limit are
// handled by ReadBytes (no bufio.Scanner token limit). It returns whether
// a chunk was exported.
func (ow *otlpWriter) drainOneChunk() (bool, error) {
	ow.walMu.Lock()
	start := ow.sentOffset
	walPath := ow.walPath
	ow.walMu.Unlock()

	f, err := os.Open(walPath)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	defer f.Close()

	if _, err := f.Seek(start, io.SeekStart); err != nil {
		return false, err
	}

	reader := bufio.NewReaderSize(f, 64*1024)
	var chunk []*logspb.LogRecord
	var chunkBytes int64
	off := start

	for int64(len(chunk)) < int64(ow.config.BatchSize) &&
		(ow.config.MaxBatchBytes <= 0 || chunkBytes < ow.config.MaxBatchBytes) {

		select {
		case <-ow.stopCh:
			return false, nil
		case <-ow.ctx.Done():
			return false, nil
		default:
		}

		line, readErr := reader.ReadBytes('\n')
		if len(line) > 0 {
			clean := line
			if clean[len(clean)-1] == '\n' {
				clean = clean[:len(clean)-1]
			}
			if len(strings.TrimSpace(string(clean))) > 0 {
				var record logspb.LogRecord
				if uerr := json.Unmarshal(clean, &record); uerr == nil {
					chunk = append(chunk, &record)
					chunkBytes += int64(proto.Size(&record)) + recordOverhead
				} else {
					ow.debugf("skipping invalid WAL entry: %v", uerr)
				}
			}
			off += int64(len(line))
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return false, readErr
		}
	}

	if len(chunk) == 0 {
		return false, nil
	}

	if serr := ow.sendChunk(ow.ctx, chunk); serr != nil {
		ow.releaseChunk(chunk)
		return false, serr
	}
	ow.releaseChunk(chunk)
	ow.advanceSentOffset(start, off)
	return true, nil
}

// Close implements io.Closer. It is idempotent (a sync.Once guards the
// channel close, so double-Close cannot panic) and bounded: the shutdown
// budget caps the wait for the final flush, then the writer context is
// cancelled to abort any in-flight gRPC call or retry wait. Unsent records
// stay durable in the WAL; the next writer streams them back.
func (ow *otlpWriter) Close() error {
	ow.closeOnce.Do(func() {
		ow.mu.Lock()
		ow.closed = true
		ow.mu.Unlock()

		close(ow.stopCh)

		done := make(chan struct{})
		go func() {
			ow.wg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(time.Duration(ow.config.ShutdownTimeout)):
			ow.warnf("shutdown timeout after %v: aborting in-flight flushes (unsent records stay in the WAL)",
				time.Duration(ow.config.ShutdownTimeout))
		}
		ow.cancel()

		// Close gRPC with a context timeout for graceful shutdown
		if ow.grpcConn != nil {
			// Give gRPC connections time to drain
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			// Wait briefly for in-flight RPCs
			grpcDone := make(chan struct{})
			go func() {
				ow.grpcConn.Close()
				close(grpcDone)
			}()

			select {
			case <-grpcDone:
				ow.debugf("gRPC connection closed gracefully")
			case <-ctx.Done():
				ow.warnf("gRPC connection close timed out")
			}
		}

		// Close WAL
		ow.closeWAL()

		ow.infof("Writer closed")
	})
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
				if retries < 0 {
					return d.Errf("max_retries must be >= 0")
				}
				w.MaxRetries = retries
			case "retry_delay":
				if !d.NextArg() {
					return d.ArgErr()
				}
				dur, err := time.ParseDuration(d.Val())
				if err != nil {
					return d.Errf("invalid retry_delay duration: %v", err)
				}
				if dur <= 0 {
					return d.Errf("retry_delay must be > 0")
				}
				w.RetryDelay = caddy.Duration(dur)
			case "max_batch_size":
				if !d.NextArg() {
					return d.ArgErr()
				}
				var size int
				_, err := fmt.Sscanf(d.Val(), "%d", &size)
				if err != nil {
					return d.Errf("invalid max_batch_size: %v", err)
				}
				if size <= 0 {
					return d.Errf("max_batch_size must be > 0")
				}
				w.MaxBatchSize = size
			case "max_batch_bytes":
				if !d.NextArg() {
					return d.ArgErr()
				}
				var size int64
				_, err := fmt.Sscanf(d.Val(), "%d", &size)
				if err != nil {
					return d.Errf("invalid max_batch_bytes: %v", err)
				}
				if size <= 0 {
					return d.Errf("max_batch_bytes must be > 0")
				}
				w.MaxBatchBytes = size
			case "max_wal_size":
				if !d.NextArg() {
					return d.ArgErr()
				}
				var size int64
				_, err := fmt.Sscanf(d.Val(), "%d", &size)
				if err != nil {
					return d.Errf("invalid max_wal_size: %v", err)
				}
				if size < 0 {
					return d.Errf("max_wal_size must be >= 0")
				}
				w.MaxWALSize = size
			case "shutdown_timeout":
				if !d.NextArg() {
					return d.ArgErr()
				}
				dur, err := time.ParseDuration(d.Val())
				if err != nil {
					return d.Errf("invalid shutdown_timeout duration: %v", err)
				}
				if dur <= 0 {
					return d.Errf("shutdown_timeout must be > 0")
				}
				w.ShutdownTimeout = caddy.Duration(dur)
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