package otlplogs

import (
	"testing"
	"time"

	"github.com/caddyserver/caddy/v2/caddyconfig/caddyfile"
)

// The writer must accept every directive used by the shipped
// test-deployment/Caddyfile and the README's full configuration example.
// Before the fix, `insecure true`, `max_batch_size`, `max_wal_size` and
// `retry_delay` were all rejected with "unrecognized subdirective", so the
// documented deployment could not even start.
func TestUnmarshalCaddyfileAcceptsShippedDirectives(t *testing.T) {
	input := `otlp {
		endpoint otlp-server:4317
		protocol grpc
		insecure true
		service_name caddy-test
		batch_size 50
		batch_timeout 2s
		timeout 10s
		max_batch_size 10000
		max_wal_size 104857600
		max_retries 3
		retry_delay 1s
		max_batch_bytes 8388608
		wal_path /tmp/caddy-otlp-wal
		debug
	}`
	w := &OTLPWriter{}
	if err := w.UnmarshalCaddyfile(caddyfile.NewTestDispenser(input)); err != nil {
		t.Fatalf("shipped Caddyfile directives must parse: %v", err)
	}
	if w.Endpoint != "otlp-server:4317" {
		t.Errorf("endpoint = %q", w.Endpoint)
	}
	if w.Protocol != "grpc" {
		t.Errorf("protocol = %q", w.Protocol)
	}
	if !w.Insecure {
		t.Errorf("insecure = false, want true")
	}
	if w.ServiceName != "caddy-test" {
		t.Errorf("service_name = %q", w.ServiceName)
	}
	if w.BatchSize != 50 {
		t.Errorf("batch_size = %d, want 50", w.BatchSize)
	}
	if time.Duration(w.BatchTimeout) != 2*time.Second {
		t.Errorf("batch_timeout = %v, want 2s", time.Duration(w.BatchTimeout))
	}
	if time.Duration(w.Timeout) != 10*time.Second {
		t.Errorf("timeout = %v, want 10s", time.Duration(w.Timeout))
	}
	if w.MaxBatchSize != 10000 {
		t.Errorf("max_batch_size = %d, want 10000", w.MaxBatchSize)
	}
	if w.MaxWALSize != 104857600 {
		t.Errorf("max_wal_size = %d, want 104857600", w.MaxWALSize)
	}
	if w.MaxBatchBytes != 8388608 {
		t.Errorf("max_batch_bytes = %d, want 8388608", w.MaxBatchBytes)
	}
	if w.MaxRetries != 3 {
		t.Errorf("max_retries = %d, want 3", w.MaxRetries)
	}
	if time.Duration(w.RetryDelay) != 1*time.Second {
		t.Errorf("retry_delay = %v, want 1s", time.Duration(w.RetryDelay))
	}
	if w.WALPath != "/tmp/caddy-otlp-wal" {
		t.Errorf("wal_path = %q", w.WALPath)
	}
	if !w.Debug {
		t.Errorf("debug = false, want true")
	}
}

func TestUnmarshalCaddyfileInsecureBare(t *testing.T) {
	input := `otlp {
		endpoint otlp-server:4317
		protocol grpc
		insecure
	}`
	w := &OTLPWriter{}
	if err := w.UnmarshalCaddyfile(caddyfile.NewTestDispenser(input)); err != nil {
		t.Fatalf("bare `insecure` must keep parsing: %v", err)
	}
	if !w.Insecure {
		t.Errorf("insecure = false, want true")
	}
}

func TestUnmarshalCaddyfileInsecureFalse(t *testing.T) {
	input := `otlp {
		endpoint otlp-server:4317
		protocol grpc
		insecure false
	}`
	w := &OTLPWriter{}
	if err := w.UnmarshalCaddyfile(caddyfile.NewTestDispenser(input)); err != nil {
		t.Fatalf("`insecure false` must parse: %v", err)
	}
	if w.Insecure {
		t.Errorf("insecure = true, want false")
	}
}
