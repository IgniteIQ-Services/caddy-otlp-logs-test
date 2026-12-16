package otlplogs

// Caddyfile acceptance tests for the writer's options. Each option the
// deployment suite ships (test-deployment/Caddyfile*) must load through the
// module's own Caddyfile unmarshalling — the same Dispenser the Caddyfile
// adapter hands the module — and land in the documented field.

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/caddyserver/caddy/v2"
	"github.com/caddyserver/caddy/v2/caddyconfig/caddyfile"
	"github.com/stretchr/testify/require"
)

// parseWriterOptions dispenses an otlp output block (the inner options only)
// through UnmarshalCaddyfile and returns the resulting writer.
func parseWriterOptions(t *testing.T, block string) *OTLPWriter {
	t.Helper()
	var w OTLPWriter
	d := caddyfile.NewTestDispenser("otlp {\n" + block + "\n}")
	require.NoError(t, w.UnmarshalCaddyfile(d))
	return &w
}

// parseWriterOptionsErr returns the error the block produces.
func parseWriterOptionsErr(t *testing.T, block string) error {
	t.Helper()
	var w OTLPWriter
	d := caddyfile.NewTestDispenser("otlp {\n" + block + "\n}")
	err := w.UnmarshalCaddyfile(d)
	require.Error(t, err, "expected the block to be refused")
	return err
}

const commonOptions = `
	endpoint 127.0.0.1:4317
	protocol grpc
`

func TestCaddyfileMaxBatchSize(t *testing.T) {
	w := parseWriterOptions(t, commonOptions+"max_batch_size 2500\n")
	require.Equal(t, 2500, w.MaxBatchSize)

	// the option needs its value
	parseWriterOptionsErr(t, commonOptions+"max_batch_size\n")
}

func TestCaddyfileMaxWALSize(t *testing.T) {
	w := parseWriterOptions(t, commonOptions+"max_wal_size 52428800\n")
	require.EqualValues(t, 52428800, w.MaxWALSize)

	// the option needs its value
	parseWriterOptionsErr(t, commonOptions+"max_wal_size\n")
}

func TestCaddyfileRetryDelay(t *testing.T) {
	w := parseWriterOptions(t, commonOptions+"retry_delay 2s\n")
	require.Equal(t, caddy.Duration(2*time.Second), w.RetryDelay)

	// not a duration
	parseWriterOptionsErr(t, commonOptions+"retry_delay soon\n")
}

func TestCaddyfileInsecure(t *testing.T) {
	// bare flag keeps its old meaning
	w := parseWriterOptions(t, commonOptions+"insecure\n")
	require.True(t, w.Insecure)

	w = parseWriterOptions(t, commonOptions+"insecure true\n")
	require.True(t, w.Insecure)

	w = parseWriterOptions(t, commonOptions+"insecure false\n")
	require.False(t, w.Insecure)

	// anything else is refused, like the debug option
	err := parseWriterOptionsErr(t, commonOptions+"insecure yes\n")
	require.Contains(t, err.Error(), "insecure")
}

// extractOTLPBlock returns the options inside the `output otlp { ... }`
// block of a Caddyfile.
func extractOTLPBlock(t *testing.T, caddyfileText string) string {
	t.Helper()
	idx := strings.Index(caddyfileText, "output otlp")
	require.GreaterOrEqual(t, idx, 0, "no `output otlp` block in the Caddyfile")
	rest := caddyfileText[idx:]
	open := strings.Index(rest, "{")
	require.GreaterOrEqual(t, open, 0, "no block opened after `output otlp`")
	depth := 0
	for i := open; i < len(rest); i++ {
		switch rest[i] {
		case '{':
			depth++
		case '}':
			depth--
			if depth == 0 {
				return rest[open+1 : i]
			}
		}
	}
	t.Fatal("otlp block not closed")
	return ""
}

// TestCaddyfileTestDeploymentWritersParse adapts every Caddyfile shipped in
// test-deployment/: their otlp writer options must all be recognized.
func TestCaddyfileTestDeploymentWritersParse(t *testing.T) {
	matches, err := filepath.Glob(filepath.Join("test-deployment", "Caddyfile*"))
	require.NoError(t, err)
	require.NotEmpty(t, matches, "no test-deployment Caddyfiles found")

	for _, path := range matches {
		t.Run(filepath.Base(path), func(t *testing.T) {
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			block := extractOTLPBlock(t, string(data))
			w := parseWriterOptions(t, block)
			require.NotEmpty(t, w.Endpoint, "the otlp writer has no endpoint")
			require.True(t, w.Insecure, "the deployment Caddyfiles set insecure true")
		})
	}
}
