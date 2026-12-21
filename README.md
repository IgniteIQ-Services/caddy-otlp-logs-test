# Caddy OTLP Log Writer Module

This module provides a Caddy log writer that exports logs directly to an OpenTelemetry Protocol (OTLP) endpoint with built-in durability through Write-Ahead Logging (WAL).

## Features

- **WAL (Write-Ahead Log)**: Logs are persisted to disk before network transmission for reliability
- **Automatic WAL Replay**: Unsent logs are replayed on startup after crashes or restarts
- **Retry Logic**: Configurable exponential backoff retry mechanism
- **OTLP gRPC Protocol**: Native gRPC support for efficient log shipping
- **Trace Context Correlation**: Supports both `trace_id`/`span_id` and `traceID`/`spanID` field names
- **Full OpenTelemetry Instrumentation**: Built-in traces and metrics for observability
- **Environment Variable Support**: Complete OTLP specification compliance
- **TLS/mTLS Support**: Custom certificates and mutual TLS
- **Compression**: gzip compression support
- **Resource Attributes**: Semantic conventions and custom attributes
- **Structured Attributes**: All log fields preserved as OTLP attributes

## Architecture

The module uses a **Write-Ahead Log** pattern to ensure no logs are lost:

1. **Write to WAL**: Every log is written to disk first
2. **Batch in Memory**: Logs are collected in batches
3. **Send via gRPC**: Batches are sent to OTLP endpoint with retry
4. **Truncate WAL**: On successful send, the WAL is cleared
5. **Replay on Startup**: Any unsent logs in the WAL are replayed automatically

This architecture ensures logs survive process crashes, network failures, and restarts.

## Configuration

### Minimal Configuration with Environment Variables

```caddyfile
{
    log {
        output otlp
    }
}
```

Set environment variables:
```bash
export OTEL_EXPORTER_OTLP_ENDPOINT=https://otlp.example.com:4317
export OTEL_SERVICE_NAME=my-caddy-service
export OTEL_EXPORTER_OTLP_HEADERS="Authorization=Bearer mytoken"
caddy run
```

### Full Caddyfile Configuration

```caddyfile
{
    log {
        output otlp {
            # Network configuration
            endpoint localhost:4317
            protocol grpc
            insecure true
            timeout 30s

            # Batching configuration
            batch_size 100
            batch_timeout 5s
            # Bound memory retained while the collector is unreachable
            max_batch_size 10000
            max_batch_bytes 8388608

            # Retry configuration
            max_retries 3
            retry_delay 1s

            # WAL configuration
            wal_path /var/lib/caddy/otlp-wal

            # Service identification
            service_name my-service
            resource_attributes {
                environment production
                region us-west-2
                version 1.0.0
            }

            # Security
            ca_cert /path/to/ca.crt
            client_cert /path/to/client.crt
            client_key /path/to/client.key

            # Headers
            headers {
                Authorization "Bearer token"
                X-Custom-Header "value"
            }

            # Compression
            compression gzip

            # Debug logging
            debug true
        }
    }
}
```

### JSON Configuration

```json
{
  "logging": {
    "logs": {
      "default": {
        "writer": {
          "output": "otlp",
          "endpoint": "localhost:4317",
          "protocol": "grpc",
          "batch_size": 100,
          "batch_timeout": "5s",
          "max_batch_size": 10000,
          "max_batch_bytes": 8388608,
          "max_retries": 3,
          "retry_delay": "1s",
          "wal_path": "/var/lib/caddy/otlp-wal",
          "service_name": "caddy",
          "resource_attributes": {
            "environment": "production",
            "version": "1.0.0"
          },
          "headers": {
            "X-Auth-Token": "your-token"
          },
          "compression": "gzip",
          "ca_cert": "/path/to/ca.crt",
          "debug": false
        }
      }
    }
  }
}
```

## Environment Variables

The module fully supports the standard OpenTelemetry environment variables as defined in the [OTLP specification](https://opentelemetry.io/docs/specs/otel/protocol/exporter/):

### Endpoint Configuration
- `OTEL_EXPORTER_OTLP_ENDPOINT` - Base endpoint URL for any signal type
- `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT` - Endpoint URL specifically for logs (takes precedence)

### Protocol Configuration
- `OTEL_EXPORTER_OTLP_PROTOCOL` - Transport protocol (only `grpc` supported)
- `OTEL_EXPORTER_OTLP_LOGS_PROTOCOL` - Protocol specifically for logs (takes precedence)

### Headers Configuration
- `OTEL_EXPORTER_OTLP_HEADERS` - Headers as comma-separated key=value pairs
- `OTEL_EXPORTER_OTLP_LOGS_HEADERS` - Headers specifically for logs (takes precedence)

Example: `Authorization=Bearer token,X-Custom=value`

### Security Configuration
- `OTEL_EXPORTER_OTLP_INSECURE` - Set to `true` to disable TLS verification
- `OTEL_EXPORTER_OTLP_LOGS_INSECURE` - Insecure mode specifically for logs (takes precedence)

### Certificate Configuration
- `OTEL_EXPORTER_OTLP_CERTIFICATE` - Path to CA certificate file
- `OTEL_EXPORTER_OTLP_LOGS_CERTIFICATE` - CA certificate specifically for logs (takes precedence)
- `OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE` - Path to client certificate for mTLS
- `OTEL_EXPORTER_OTLP_CLIENT_KEY` - Path to client key for mTLS

### Timeout Configuration
- `OTEL_EXPORTER_OTLP_TIMEOUT` - Export timeout (e.g., `30s`, `1m`)
- `OTEL_EXPORTER_OTLP_LOGS_TIMEOUT` - Timeout specifically for logs (takes precedence)

### Compression Configuration
- `OTEL_EXPORTER_OTLP_COMPRESSION` - Compression type (`gzip` or empty for none)
- `OTEL_EXPORTER_OTLP_LOGS_COMPRESSION` - Compression specifically for logs (takes precedence)

### Service Configuration
- `OTEL_SERVICE_NAME` - Sets the service.name resource attribute
- `OTEL_RESOURCE_ATTRIBUTES` - Additional resource attributes as comma-separated key=value pairs

Example: `service.name=myapp,service.version=1.0.0,deployment.environment=prod`

### Debug Configuration
- `CADDY_OTLP_DEBUG` - Set to `true` to enable debug logging (Caddy-specific)

### Precedence Rules
1. Configuration values explicitly set in Caddyfile or JSON take precedence over environment variables
2. Signal-specific environment variables (e.g., `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT`) take precedence over general ones
3. Empty environment variable values are treated the same as unset variables

## Installation

### Using xcaddy

```bash
xcaddy build \
  --with github.com/xorfox-llc/caddy-otlp-logs
```

### Local Development

```bash
xcaddy build \
  --with github.com/xorfox-llc/caddy-otlp-logs=/path/to/caddy-otlp-logs
```

## How It Works

1. **Log Ingestion**: Caddy generates JSON-formatted logs
2. **WAL Persistence**: Each log is written to the Write-Ahead Log on disk
3. **Batching**: Logs are accumulated in memory batches
4. **OTLP Conversion**: Logs are converted to OTLP format with:
   - Severity level mapping
   - Trace context extraction (both field name formats)
   - All fields preserved as OTLP attributes
   - Resource attributes attached
5. **Network Export**: Batches are sent via gRPC with retry logic
6. **WAL Cleanup**: On successful export, the WAL is truncated
7. **Replay on Restart**: Any unsent logs are automatically replayed on startup

## Log Format

The module expects Caddy's JSON log format. It automatically:
- Extracts log level and converts to OTLP severity numbers
- Preserves the log message as the OTLP log body
- Extracts trace context for correlation (supports both naming conventions)
- Converts all other fields to OTLP attributes (nested structures supported)
- Preserves data types (strings, numbers, booleans, maps)

Example Caddy log entry:
```json
{
  "level": "info",
  "ts": 1234567890.123,
  "logger": "http.log.access",
  "msg": "handled request",
  "request": {
    "method": "GET",
    "uri": "/api/users",
    "remote_ip": "127.0.0.1"
  },
  "status": 200,
  "duration": 0.012,
  "traceID": "4bf92f3577b34da6a3ce929d0e0e4736",
  "spanID": "00f067aa0ba902b7"
}
```

## Batching

Logs are batched for performance and efficiency:
- **Default batch size**: 100 logs
- **Default batch timeout**: 5 seconds
- **Trigger conditions**: Batch is sent when size threshold is reached OR timeout expires
- **Shutdown behavior**: All pending batches are flushed before shutdown

## Retry Logic

The module includes configurable retry behavior with exponential backoff:
- **Default max retries**: 3 attempts
- **Default retry delay**: 1 second
- **Backoff strategy**: Delay multiplied by attempt number (1s, 2s, 3s, etc.)
- **Failure handling**: After all retries fail, logs remain in WAL for next retry cycle
- **Metrics**: Retry attempts are tracked via `otlp_retry_attempts_total` metric

## Write-Ahead Log (WAL)

### Purpose
The WAL ensures no logs are lost during:
- Network outages
- OTLP endpoint downtime
- Caddy process crashes
- Server restarts

### Location
- **Default**: `$TMPDIR/caddy-otlp-wal` (typically `/tmp/caddy-otlp-wal`)
- **Configurable**: Set via `wal_path` directive or configuration

### Behavior
- Logs are written to WAL before batching
- Each log record is JSON-encoded with newline delimiter
- WAL is synced to disk after each write (durability guarantee)
- On successful export, WAL is truncated (not deleted)
- On startup, WAL is read and all entries are replayed

### Recovery Example
```
1. Caddy receives 1000 logs
2. All 1000 logs written to WAL
3. 500 logs sent successfully (batch 1-5)
4. Caddy crashes
5. Caddy restarts
6. WAL contains 500 unsent logs
7. 500 logs are replayed and sent
8. WAL is truncated
```

## Telemetry

The OTLP writer includes built-in OpenTelemetry instrumentation to provide observability into its own operations.

### Traces

The module creates spans for key operations:
- **`otlp.Write`**: Created for each write operation
  - Attributes: log size, level, trace context presence
- **`otlp.sendBatchWithRetry`**: Created for batch export with retry logic
  - Attributes: batch size, retry attempts, success/failure
- **`otlp.sendBatch`**: Created for actual gRPC export
  - Attributes: batch size, protocol, endpoint, duration

### Metrics

The following metrics are automatically collected:

| Metric | Type | Description |
|--------|------|-------------|
| `otlp_logs_exported_total` | Counter | Number of logs successfully exported |
| `otlp_export_failures_total` | Counter | Number of failed export attempts |
| `otlp_retry_attempts_total` | Counter | Number of retry attempts made |
| `otlp_export_duration_seconds` | Histogram | Duration of export operations |
| `otlp_batch_size` | Histogram | Size of batches sent |
| `otlp_logs_dropped_total` | Counter | Logs dropped due to full channels (should be 0) |

All metrics include relevant labels like `protocol`, `success`, and `reason`.

### Trace Context Propagation

The module automatically propagates trace context from logs to OTLP export requests:

1. **Extraction**: Reads `trace_id`/`span_id` OR `traceID`/`spanID` from logs
2. **Span Linking**: Creates internal spans linked to extracted trace context
3. **Propagation**: Injects trace context as `traceparent` header in gRPC metadata
4. **Format**: Uses W3C Trace Context format for interoperability

This enables full distributed tracing across your system, connecting:
- User requests → Caddy access logs → OTLP export → Your observability backend

### Integration with OpenTelemetry

The module uses the **global OpenTelemetry providers**. To enable telemetry collection:

1. Configure OpenTelemetry SDK in your Caddy application
2. OR set environment variables:
   - `OTEL_TRACES_EXPORTER=otlp`
   - `OTEL_METRICS_EXPORTER=otlp`
   - `OTEL_EXPORTER_OTLP_ENDPOINT=https://your-otlp-backend:4317`

The writer's telemetry (traces and metrics about the writer itself) will be exported to the configured backend.

## Debug Logging

Enable debug logging to troubleshoot issues:

**Via Environment Variable:**
```bash
export CADDY_OTLP_DEBUG=true
caddy run
```

**Via Configuration:**
```caddyfile
{
    log {
        output otlp {
            endpoint localhost:4317
            debug true
        }
    }
}
```

Debug output includes:
- WAL initialization and path
- gRPC client connection status
- Batch send operations
- Retry attempts
- WAL replay operations
- Export success/failure details

Output format: `[DEBUG OTLP] message` written to stderr

## Use Cases

### High-Reliability Production Logging
```caddyfile
{
    log {
        output otlp {
            endpoint prod-otlp.example.com:4317
            service_name caddy-prod
            wal_path /var/lib/caddy/otlp-wal
            max_retries 5
            compression gzip
            ca_cert /etc/caddy/certs/ca.crt
            resource_attributes {
                environment production
                datacenter us-east-1
            }
        }
    }
}
```

### Development with Debug Logging
```caddyfile
{
    log {
        output otlp {
            endpoint localhost:4317
            insecure true
            debug true
            batch_size 10
            batch_timeout 2s
        }
    }
}
```

### Distributed Tracing Integration
```caddyfile
{
    log {
        format json {
            # Include trace context in logs
            time_format rfc3339
        }
        output otlp {
            endpoint traces-backend.example.com:4317
            service_name api-gateway
            # Trace context will be automatically extracted and propagated
        }
    }
}

example.com {
    # Your routes here
    reverse_proxy backend:8080
}
```

## Troubleshooting

### Logs not appearing in backend

1. **Check connectivity**: Verify the OTLP endpoint is reachable
   ```bash
   telnet otlp-endpoint 4317
   ```

2. **Enable debug logging**: Set `CADDY_OTLP_DEBUG=true`

3. **Check WAL**: Look for unsent logs in the WAL file
   ```bash
   ls -lh /tmp/caddy-otlp-wal
   ```

4. **Verify gRPC connection**: Check stderr for connection messages
   ```
   [INFO OTLP] gRPC client initialized: localhost:4317
   ```

### Performance issues

1. **Increase batch size**: Reduce network overhead
   ```caddyfile
   batch_size 500
   batch_timeout 10s
   ```

2. **Enable compression**:
   ```caddyfile
   compression gzip
   ```

3. **Adjust retry settings**: Reduce retries if backend is consistently available
   ```caddyfile
   max_retries 1
   retry_delay 500ms
   ```

### WAL growing too large

This indicates logs cannot be sent successfully. Check:
1. Network connectivity to OTLP endpoint
2. Backend health and capacity
3. Authentication/authorization (headers, certificates)
4. Firewall rules

The WAL will automatically truncate once logs are successfully sent.

### Caddy instances growing to the container memory limit

While the collector is unreachable, the writer keeps accepting logs and
buffers them for export. The buffer is bounded twice: by record count
(`max_batch_size`, default 10000) and by bytes (`max_batch_bytes`, default
8388608 = 8 MiB). The byte bound matters because access-log records carry
request headers and URIs in full, so records can be tens of KB each; a
count-only cap lets the retained buffer reach hundreds of MB during an
outage under header-heavy traffic, which can exhaust a container memory
limit (e.g. 256M in a Docker Swarm deployment). When `max_batch_bytes` is
reached, new logs are dropped (counted in `otlp_logs_dropped_total` with
reason `max_batch_bytes_exceeded`) until exports succeed again:

```caddyfile
max_batch_bytes 8388608
```

Raise it only if your collector accepts larger single requests and your
deployment memory limit has the headroom.

To reproduce the swarm scenario end to end, run
`test-deployment/e2e-swarm-memory.sh` on a Docker host: it brings up a
two-node docker-in-docker swarm, deploys five memory-capped caddy replicas
plus the mock OTLP collector, drives header-heavy keep-alive traffic through
the collector's failure schedule, and then freezes the collector with
`docker pause` so exports hang while logs keep arriving. It samples each
replica's cgroup anonymous memory every 5 seconds into
`proof-caddy-memory-on-swarm-<label>.csv` and exits 0 only when every
replica stayed at or under 192 MB anonymous memory with no task restarts and
each logged at least one new `Batch byte limit` line during the freeze; a
restart, a kill, or memory over the limit exits 1, and an environment that
could not exercise the scenario (setup failure, a pause that did not take,
load or samples below threshold) exits 2 with the reasons. Durations, worker
count, URI size and thresholds are tunable through `E2E_*` environment
variables, and the whole stack is torn down on exit or interrupt.

## Differences from Previous Version

If you're upgrading from the singleton/swarm version:

**Removed Features:**
- Singleton pattern (each writer instance is independent)
- Docker Swarm mode coordination
- HTTP/protobuf protocol (gRPC only)

**Added Features:**
- Write-Ahead Log for durability
- Automatic WAL replay on startup
- Configurable retry logic with backoff
- More comprehensive telemetry
- Trace context propagation via gRPC headers
- Better error handling and recovery

**Migration:**
Remove `swarm_mode` directives from your configuration. The new architecture ensures reliability through WAL instead of coordination between replicas.

## License

See LICENSE file for details.

## Contributing

Contributions welcome! Please open an issue or PR on GitHub.