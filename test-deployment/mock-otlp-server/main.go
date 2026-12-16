package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	collectorlogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// MockOTLPServer simulates an OTLP collector with configurable behavior
type MockOTLPServer struct {
	collectorlogspb.UnimplementedLogsServiceServer

	// Statistics
	requestCount    atomic.Int64
	logRecordCount  atomic.Int64
	errorCount      atomic.Int64
	bytesReceived   atomic.Int64
	lastRequestTime atomic.Int64

	// Configuration
	failureRate    float64 // 0.0 to 1.0
	responseDelay  time.Duration
	simulateOutage bool
	mu             sync.RWMutex
}

func (s *MockOTLPServer) Export(ctx context.Context, req *collectorlogspb.ExportLogsServiceRequest) (*collectorlogspb.ExportLogsServiceResponse, error) {
	// Controlled outage for leak-test.sh: with MOCK_HANG=1 the server
	// accepts the connection and never answers, so every export attempt
	// runs into the writer's timeout instead of failing at once (leak-test.sh
	// switches this on and off with `docker service update --env-add/--env-rm`).
	// Deliberately before the counting: a hanging endpoint receives nothing.
	if os.Getenv("MOCK_HANG") == "1" {
		<-ctx.Done()
		return nil, status.Error(codes.Unavailable, "hang")
	}

	s.requestCount.Add(1)
	s.lastRequestTime.Store(time.Now().Unix())

	// Count log records
	logCount := int64(0)
	for _, rl := range req.ResourceLogs {
		for _, sl := range rl.ScopeLogs {
			logCount += int64(len(sl.LogRecords))
		}
	}
	s.logRecordCount.Add(logCount)

	// Simulate outage
	s.mu.RLock()
	if s.simulateOutage {
		s.mu.RUnlock()
		s.errorCount.Add(1)
		return nil, status.Error(codes.Unavailable, "simulated outage")
	}

	// Simulate response delay
	delay := s.responseDelay
	s.mu.RUnlock()

	if delay > 0 {
		time.Sleep(delay)
	}

	// Simulate random failures
	s.mu.RLock()
	failRate := s.failureRate
	s.mu.RUnlock()

	if failRate > 0 && time.Now().UnixNano()%100 < int64(failRate*100) {
		s.errorCount.Add(1)
		return nil, status.Error(codes.Internal, "simulated random failure")
	}

	return &collectorlogspb.ExportLogsServiceResponse{}, nil
}

func (s *MockOTLPServer) SetFailureRate(rate float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failureRate = rate
}

func (s *MockOTLPServer) SetResponseDelay(delay time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.responseDelay = delay
}

func (s *MockOTLPServer) SetOutage(enabled bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.simulateOutage = enabled
	if enabled {
		log.Println("[OTLP] Simulating outage - rejecting all requests")
	} else {
		log.Println("[OTLP] Outage simulation disabled")
	}
}

func (s *MockOTLPServer) PrintStats() {
	requests := s.requestCount.Load()
	logs := s.logRecordCount.Load()
	errors := s.errorCount.Load()
	lastReq := s.lastRequestTime.Load()

	var lastReqStr string
	if lastReq > 0 {
		lastReqStr = time.Unix(lastReq, 0).Format("15:04:05")
	} else {
		lastReqStr = "never"
	}

	fmt.Printf("[STATS] Requests: %d | Logs: %d | Errors: %d | Last: %s | Rate: %.2f req/s\n",
		requests, logs, errors, lastReqStr, float64(logs)/float64(time.Now().Unix()-startTime+1))
}

var startTime int64

func main() {
	startTime = time.Now().Unix()

	server := &MockOTLPServer{
		failureRate:   0.0,
		responseDelay: 0,
	}

	// Start gRPC server
	listener, err := net.Listen("tcp", ":4317")
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}

	grpcServer := grpc.NewServer(
		grpc.MaxRecvMsgSize(10 * 1024 * 1024), // 10MB
	)
	collectorlogspb.RegisterLogsServiceServer(grpcServer, server)

	// Start stats printer
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			server.PrintStats()
		}
	}()

	// Simulate various failure scenarios, unless a harness drives the
	// endpoint itself (leak-test.sh scales this service to inject its
	// outage; the built-in scenarios would blur its measurements).
	if os.Getenv("MOCK_DISABLE_SCENARIOS") != "1" {
		// Simulate various failure scenarios
		go func() {
			time.Sleep(30 * time.Second)
			log.Println("[TEST] Starting failure scenario testing...")

			// Scenario 1: Random failures (10% failure rate)
			log.Println("[TEST] Scenario 1: 10% random failures for 30s")
			server.SetFailureRate(0.1)
			time.Sleep(30 * time.Second)
			server.SetFailureRate(0.0)

			// Scenario 2: High latency
			log.Println("[TEST] Scenario 2: 500ms response delay for 30s")
			server.SetResponseDelay(500 * time.Millisecond)
			time.Sleep(30 * time.Second)
			server.SetResponseDelay(0)

			// Scenario 3: Complete outage
			log.Println("[TEST] Scenario 3: Complete outage for 30s")
			server.SetOutage(true)
			time.Sleep(30 * time.Second)
			server.SetOutage(false)

			// Scenario 4: Rapid cycling (simulates rolling updates)
			log.Println("[TEST] Scenario 4: Rapid outage cycling for 60s")
			for i := 0; i < 12; i++ {
				server.SetOutage(true)
				time.Sleep(2 * time.Second)
				server.SetOutage(false)
				time.Sleep(3 * time.Second)
			}

			log.Println("[TEST] All failure scenarios complete - running normally")
		}()
	}

	// Graceful shutdown
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	go func() {
		<-sigCh
		log.Println("[OTLP] Shutting down gracefully...")
		server.PrintStats()
		grpcServer.GracefulStop()
	}()

	log.Println("[OTLP] Mock OTLP server listening on :4317")
	log.Println("[OTLP] Ready to receive logs")
	if os.Getenv("MOCK_HANG") == "1" {
		log.Println("[OTLP] MOCK_HANG=1: accepting connections and never answering")
	}

	if err := grpcServer.Serve(listener); err != nil {
		log.Fatalf("Failed to serve: %v", err)
	}
}
