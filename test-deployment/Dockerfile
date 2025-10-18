# Build Caddy with OTLP logs writer
FROM golang:1.23-alpine AS builder

# Install build dependencies
RUN apk add --no-cache git ca-certificates tzdata

# Install xcaddy
RUN go install github.com/caddyserver/xcaddy/cmd/xcaddy@latest

WORKDIR /build

# Copy module files
COPY go.mod go.sum ./
COPY *.go ./

# Build Caddy with local OTLP writer module (pin to v2.8.4 for compatibility)
RUN xcaddy build v2.8.4 \
    --with github.com/xorfox-llc/caddy-otlp-logs=/build

# Final image
FROM alpine:latest

RUN apk add --no-cache ca-certificates curl

# Copy Caddy binary
COPY --from=builder /build/caddy /usr/bin/caddy

# Create directory for Caddyfile
RUN mkdir -p /etc/caddy

# Expose ports
EXPOSE 80 443 2019

# Health check
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
    CMD curl -f http://localhost:2019/metrics || exit 1

CMD ["caddy", "run", "--config", "/etc/caddy/Caddyfile", "--adapter", "caddyfile"]
