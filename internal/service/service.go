// Package service contains the HTTP API and persistent state for ramwatch.
package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"sync"
	"time"

	"ramwatch/internal/cgroup"
)

type Logger interface {
	Event(level, event string, memoryPct float64, requestID string)
}
type Config struct {
	Reader             cgroup.Reader
	DataDir            string
	Logger             Logger
	Exit               func(int)
	EnableWork         bool
	WorkCapPercent     uint64
	MinimumObservation time.Duration
}
type State struct {
	PeakWorkingSet uint64 `json:"peak_working_set_bytes"`
	StartCount     uint64 `json:"start_count"`
}
type Server struct {
	reader             cgroup.Reader
	dataDir            string
	logger             Logger
	exit               func(int)
	mu                 sync.Mutex
	state              State
	started            time.Time
	ready              bool
	enableWork         bool
	workCapPercent     uint64
	minimumObservation time.Duration
	workMu             sync.Mutex
	work               [][]byte
	inFlight           chan struct{}
	exitOnce           sync.Once
}
type Snapshot struct {
	MemoryCurrentBytes uint64  `json:"memory_current_bytes"`
	WorkingSetBytes    uint64  `json:"working_set_bytes"`
	MemoryLimitBytes   uint64  `json:"memory_limit_bytes"`
	MemoryPercent      float64 `json:"memory_percent"`
	PeakWorkingSet     uint64  `json:"peak_working_set_bytes"`
	CPUUsageUsec       uint64  `json:"cpu_usage_usec"`
	CPULimitCores      float64 `json:"cpu_limit_cores"`
	CPUPercent         float64 `json:"cpu_percent"`
	Recommendation     string  `json:"recommendation"`
}

const pageSize = 4096

func New(cfg Config) (*Server, error) {
	if cfg.Reader == nil {
		return nil, errors.New("cgroup reader is required")
	}
	if cfg.DataDir == "" {
		return nil, errors.New("data directory is required")
	}
	if err := os.MkdirAll(cfg.DataDir, 0750); err != nil {
		return nil, fmt.Errorf("create data directory: %w", err)
	}
	if cfg.WorkCapPercent == 0 {
		cfg.WorkCapPercent = 110
	}
	if cfg.MinimumObservation == 0 {
		cfg.MinimumObservation = 10 * time.Minute
	}
	s := &Server{reader: cfg.Reader, dataDir: cfg.DataDir, logger: cfg.Logger, exit: cfg.Exit, started: time.Now(), ready: true, enableWork: cfg.EnableWork, workCapPercent: cfg.WorkCapPercent, minimumObservation: cfg.MinimumObservation, inFlight: make(chan struct{}, 2)}
	b, err := os.ReadFile(filepath.Join(cfg.DataDir, "state.json"))
	if err == nil {
		if err = json.Unmarshal(b, &s.state); err != nil {
			return nil, fmt.Errorf("read state: %w", err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	s.state.StartCount++
	if err := s.saveLocked(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Server) Handler() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("GET /healthz", s.health)
	m.HandleFunc("GET /readyz", s.readiness)
	m.HandleFunc("GET /usage", s.usage)
	m.HandleFunc("GET /metrics", s.metrics)
	m.HandleFunc("GET /work", s.allocate)
	m.HandleFunc("POST /work/release", s.release)
	return m
}

func (s *Server) BeginShutdown() { s.mu.Lock(); s.ready = false; s.mu.Unlock() }

// Monitor periodically enforces the protective working-set threshold even when /usage is not being polled.
func (s *Server) Monitor(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			u, err := s.reader.Read()
			if err != nil {
				continue
			}
			if u.Limit > 0 {
				debug.SetMemoryLimit(int64(u.Limit * 85 / 100))
			}
			s.mu.Lock()
			if u.Working > s.state.PeakWorkingSet {
				s.state.PeakWorkingSet = u.Working
				_ = s.saveLocked()
			}
			s.mu.Unlock()
			if u.Limit == 0 || percent(u.Working, u.Limit) <= 95 {
				continue
			}
			if s.logger != nil {
				s.logger.Event("error", "protective_memory_exit", percent(u.Working, u.Limit), "")
			}
			s.exitOnce.Do(func() {
				if s.exit != nil {
					s.exit(2)
				}
			})
			return
		}
	}
}
func (s *Server) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, 200, map[string]string{"status": "ok"})
}
func (s *Server) readiness(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	ready := s.ready
	s.mu.Unlock()
	if !ready {
		writeJSON(w, 503, map[string]string{"status": "shutting_down"})
		return
	}
	s.health(w, r)
}
func (s *Server) usage(w http.ResponseWriter, r *http.Request) {
	u, err := s.reader.Read()
	if err != nil {
		http.Error(w, err.Error(), 503)
		return
	}
	s.mu.Lock()
	if u.Working > s.state.PeakWorkingSet {
		s.state.PeakWorkingSet = u.Working
		if err := s.saveLocked(); err != nil {
			s.mu.Unlock()
			http.Error(w, "persist usage peak", 500)
			return
		}
		if s.logger != nil {
			s.logger.Event("info", "memory_peak", percent(u.Working, u.Limit), requestID(r))
		}
	}
	peak, started := s.state.PeakWorkingSet, s.started
	s.mu.Unlock()
	pct := percent(u.Working, u.Limit)
	if u.Limit > 0 && pct > 95 && s.exit != nil {
		s.exitOnce.Do(func() { go s.exit(2) })
	}
	writeJSON(w, 200, Snapshot{MemoryCurrentBytes: u.Current, WorkingSetBytes: u.Working, MemoryLimitBytes: u.Limit, MemoryPercent: pct, PeakWorkingSet: peak, CPUUsageUsec: u.CPUUsec, CPULimitCores: u.CPULimitCores, CPUPercent: u.CPUPercent, Recommendation: recommendation(percent(peak, u.Limit), time.Since(started), s.minimumObservation)})
}
func (s *Server) metrics(w http.ResponseWriter, r *http.Request) {
	u, err := s.reader.Read()
	if err != nil {
		http.Error(w, err.Error(), 503)
		return
	}
	s.mu.Lock()
	peak, starts := s.state.PeakWorkingSet, s.state.StartCount
	s.mu.Unlock()
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	fmt.Fprintf(w, "# HELP ramwatch_memory_working_set_bytes Cgroup working set memory.\n# TYPE ramwatch_memory_working_set_bytes gauge\nramwatch_memory_working_set_bytes %d\n", u.Working)
	fmt.Fprintf(w, "# HELP ramwatch_memory_limit_bytes Cgroup memory limit.\n# TYPE ramwatch_memory_limit_bytes gauge\nramwatch_memory_limit_bytes %d\n", u.Limit)
	fmt.Fprintf(w, "# HELP ramwatch_memory_peak_working_set_bytes Persisted peak working set.\n# TYPE ramwatch_memory_peak_working_set_bytes gauge\nramwatch_memory_peak_working_set_bytes %d\n", peak)
	fmt.Fprintf(w, "# HELP ramwatch_start_count Persisted process start count.\n# TYPE ramwatch_start_count gauge\nramwatch_start_count %d\n", starts)
	fmt.Fprintf(w, "# HELP ramwatch_cpu_usage_usec Cumulative cgroup CPU usage in microseconds.\n# TYPE ramwatch_cpu_usage_usec counter\nramwatch_cpu_usage_usec %d\n", u.CPUUsec)
	fmt.Fprintf(w, "# HELP ramwatch_cpu_utilization_percent CPU utilization as a percentage of its quota.\n# TYPE ramwatch_cpu_utilization_percent gauge\nramwatch_cpu_utilization_percent %g\n", u.CPUPercent)
}
func (s *Server) allocate(w http.ResponseWriter, r *http.Request) {
	if !s.enableWork {
		http.Error(w, "work endpoint is disabled", http.StatusNotFound)
		return
	}
	mb, err := strconv.Atoi(r.URL.Query().Get("mb"))
	if err != nil || mb < 1 || mb > 64 {
		http.Error(w, "mb must be between 1 and 64", 400)
		return
	}
	select {
	case s.inFlight <- struct{}{}:
		defer func() { <-s.inFlight }()
	default:
		http.Error(w, "work allocation in-flight limit reached", http.StatusTooManyRequests)
		return
	}
	s.workMu.Lock()
	defer s.workMu.Unlock()
	var held int
	for _, b := range s.work {
		held += len(b)
	}
	u, err := s.reader.Read()
	if err != nil {
		http.Error(w, "read cgroup limit", http.StatusServiceUnavailable)
		return
	}
	capBytes := percentageOfLimit(u.Limit, s.workCapPercent)
	if capBytes == 0 || uint64(held+(mb<<20)) > capBytes {
		http.Error(w, "work allocation percentage cap reached", http.StatusTooManyRequests)
		return
	}
	b := make([]byte, mb<<20)
	for i := 0; i < len(b); i += pageSize {
		b[i] = byte(i / pageSize)
	}
	s.work = append(s.work, b)
	if s.logger != nil {
		s.logger.Event("info", "work_allocated", s.currentMemoryPercent(), requestID(r))
	}
	writeJSON(w, 200, map[string]int{"allocated_mb": mb, "held_allocations": len(s.work)})
}
func (s *Server) release(w http.ResponseWriter, r *http.Request) {
	s.workMu.Lock()
	s.work = nil
	s.workMu.Unlock()
	if s.logger != nil {
		s.logger.Event("info", "work_released", s.currentMemoryPercent(), requestID(r))
	}
	writeJSON(w, 200, map[string]string{"status": "released"})
}
func (s *Server) currentMemoryPercent() float64 {
	u, err := s.reader.Read()
	if err != nil {
		return 0
	}
	return percent(u.Working, u.Limit)
}
func (s *Server) saveLocked() error {
	b, err := json.Marshal(s.state)
	if err != nil {
		return err
	}
	tmp := filepath.Join(s.dataDir, "state.tmp")
	if err = os.WriteFile(tmp, append(b, '\n'), 0640); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(s.dataDir, "state.json"))
}
func recommendation(pct float64, observed, minimum time.Duration) string {
	// Bands use peak working set: above 80% means raise-limit; 30–80% is right-sized; below 30% is over-provisioned.
	// Wait the full observation window first so a brief idle or burst sample cannot drive a sizing verdict.
	if observed < minimum {
		return "insufficient-data"
	}
	switch {
	case pct > 80:
		return "raise-limit"
	case pct < 30:
		return "over-provisioned"
	default:
		return "right-sized"
	}
}
func percentageOfLimit(limit, percent uint64) uint64 {
	if limit == 0 || percent == 0 {
		return 0
	}
	// Divide before multiplying when possible to avoid overflow for unusually large cgroup limits.
	return (limit/100)*percent + (limit%100)*percent/100
}
func percent(value, limit uint64) float64 {
	if limit == 0 {
		return 0
	}
	return float64(value) * 100 / float64(limit)
}
func requestID(r *http.Request) string {
	if id := r.Header.Get("X-Request-ID"); id != "" {
		return id
	}
	return fmt.Sprintf("%d", time.Now().UnixNano())
}
func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
