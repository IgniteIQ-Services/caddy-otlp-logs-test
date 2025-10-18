FROM golang:1.23-alpine AS builder

WORKDIR /app
COPY go.mod ./
COPY main.go ./
RUN go mod download
RUN go mod tidy
RUN CGO_ENABLED=0 go build -o mock-otlp-server .

FROM alpine:latest
RUN apk add --no-cache ca-certificates
COPY --from=builder /app/mock-otlp-server /usr/local/bin/
EXPOSE 4317
CMD ["mock-otlp-server"]
