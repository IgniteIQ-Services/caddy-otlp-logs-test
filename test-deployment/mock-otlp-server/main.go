package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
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
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			s.errorCount.Add(1)
			return nil, status.Error(codes.Canceled, "client cancelled during delay")
		}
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

// StatsSnapshot is the JSON shape served on the control endpoint
type StatsSnapshot struct {
	Requests   int64 `json:"requests"`
	LogRecords int64 `json:"log_records"`
	Errors     int64 `json:"errors"`
	Outage     bool  `json:"outage"`
	DelayMS    int64 `json:"delay_ms"`
}

func (s *MockOTLPServer) Snapshot() StatsSnapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return StatsSnapshot{
		Requests:   s.requestCount.Load(),
		LogRecords: s.logRecordCount.Load(),
		Errors:     s.errorCount.Load(),
		Outage:     s.simulateOutage,
		DelayMS:    s.responseDelay.Milliseconds(),
	}
}

func (s *MockOTLPServer) PrintStats() {
	snap := s.Snapshot()
	var lastReqStr string
	if last := s.lastRequestTime.Load(); last > 0 {
		lastReqStr = time.Unix(last, 0).Format("15:04:05")
	} else {
		lastReqStr = "never"
	}
	elapsed := time.Now().Unix() - startTime + 1
	fmt.Printf("[STATS] Requests: %d | Logs: %d | Errors: %d | Last: %s | Rate: %.2f req/s\n",
		snap.Requests, snap.LogRecords, snap.Errors, lastReqStr, float64(snap.LogRecords)/float64(elapsed))
}

// startControlServer serves runtime control endpoints (stats, outage, delay,
// fail rate) for the end-to-end regression tests. It is only started when
// MOCK_CONTROL_ADDR is set; production/docker-compose use never sets it.
func startControlServer(addr string, server *MockOTLPServer) *http.Server {
	mux := http.NewServeMux()

	mux.HandleFunc("/stats", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(server.Snapshot())
	})

	mux.HandleFunc("/outage", func(w http.ResponseWriter, r *http.Request) {
		if set := r.URL.Query().Get("set"); set != "" {
			server.SetOutage(set == "1" || set == "true")
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(server.Snapshot())
	})

	mux.HandleFunc("/delay", func(w http.ResponseWriter, r *http.Request) {
		if ms := r.URL.Query().Get("ms"); ms != "" {
			if v, err := strconv.Atoi(ms); err == nil && v >= 0 {
				server.SetResponseDelay(time.Duration(v) * time.Millisecond)
			} else {
				http.Error(w, "invalid ms", http.StatusBadRequest)
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(server.Snapshot())
	})

	mux.HandleFunc("/fail", func(w http.ResponseWriter, r *http.Request) {
		if rate := r.URL.Query().Get("rate"); rate != "" {
			if v, err := strconv.ParseFloat(rate, 64); err == nil && v >= 0 && v <= 1 {
				server.SetFailureRate(v)
			} else {
				http.Error(w, "invalid rate", http.StatusBadRequest)
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(server.Snapshot())
	})

	srv := &http.Server{Addr: addr, Handler: mux}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("Failed to listen on control addr %s: %v", addr, err)
	}
	log.Printf("[OTLP] Control endpoint listening on %s", ln.Addr().String())
	go func() {
		if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
			log.Printf("[OTLP] Control server error: %v", err)
		}
	}()
	return srv
}

var startTime int64

func main() {
	startTime = time.Now().Unix()

	server := &MockOTLPServer{
		failureRate:   0.0,
		responseDelay: 0,
	}

	// Configurable listen address for out-of-Docker use (tests); the default
	// keeps docker-compose behavior identical.
	listenAddr := ":4317"
	if v := os.Getenv("MOCK_LISTEN_ADDR"); v != "" {
		listenAddr = v
	}

	// The scripted failure scenarios default to ON (the historical behavior
	// used by docker-compose); tests opt out with MOCK_SCENARIOS=false.
	runScenarios := os.Getenv("MOCK_SCENARIOS") != "false"

	// Start gRPC server
	listener, err := net.Listen("tcp", listenAddr)
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}

	grpcServer := grpc.NewServer(
		grpc.MaxRecvMsgSize(10*1024*1024), // 10MB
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

	if runScenarios {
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

	// Optional HTTP control endpoint for the regression e2e tests
	if controlAddr := os.Getenv("MOCK_CONTROL_ADDR"); controlAddr != "" {
		startControlServer(controlAddr, server)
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

	log.Printf("[OTLP] Mock OTLP server listening on %s", listenAddr)
	log.Println("[OTLP] Ready to receive logs")

	if err := grpcServer.Serve(listener); err != nil {
		log.Fatalf("Failed to serve: %v", err)
	}
}
