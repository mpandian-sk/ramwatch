// Package service contains the HTTP API and persistent state for ramwatch.
package service

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"ramwatch/internal/cgroup"
)

type Logger interface {
	Event(level, event string, memoryPct float64, requestID string)
}
type RequestLogger interface {
	Request(requestID, clientIP, method, path string, status int, duration time.Duration, memoryPct float64)
}
type Config struct {
	Reader             cgroup.Reader
	DataDir            string
	Logger             Logger
	Exit               func(int)
	EnableWork         bool
	WorkCapPercent     uint64
	MinimumObservation time.Duration
	RateLimitRate      float64
	RateLimitBurst     int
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
	persistMu          sync.Mutex
	state              State
	stateDirty         bool
	stateVersion       uint64
	writeState         func(State) error
	started            time.Time
	ready              bool
	enableWork         bool
	workCapPercent     uint64
	minimumObservation time.Duration
	workMu             sync.Mutex
	work               [][]byte
	workHeldBytes      uint64
	allocatingBytes    uint64
	inFlight           chan struct{}
	exitOnce           sync.Once
	rateLimiter        *ipRateLimiter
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
	Exiting            bool    `json:"exiting,omitempty"`
}

const pageSize = 4096

var requestSequence atomic.Uint64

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
	s := &Server{reader: cfg.Reader, dataDir: cfg.DataDir, logger: cfg.Logger, exit: cfg.Exit, started: time.Now(), ready: true, enableWork: cfg.EnableWork, workCapPercent: cfg.WorkCapPercent, minimumObservation: cfg.MinimumObservation, inFlight: make(chan struct{}, 2), writeState: func(state State) error { return writeStateFile(cfg.DataDir, state) }, rateLimiter: newIPRateLimiter(cfg.RateLimitRate, cfg.RateLimitBurst)}
	b, err := os.ReadFile(filepath.Join(cfg.DataDir, "state.json"))
	if err == nil {
		if err = json.Unmarshal(b, &s.state); err != nil {
			return nil, fmt.Errorf("read state: %w", err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	s.state.StartCount++
	s.stateDirty = true
	s.stateVersion++
	if err := s.persistState(); err != nil {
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
	return s.logRequests(s.limitRequests(m))
}

func (s *Server) limitRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz", "/readyz", "/metrics":
			next.ServeHTTP(w, r)
			return
		}
		allowed, retry := s.rateLimiter.allow(clientIP(r.RemoteAddr), time.Now())
		if !allowed {
			seconds := int(retry.Seconds())
			if retry%time.Second != 0 {
				seconds++
			}
			if seconds < 1 {
				seconds = 1
			}
			w.Header().Set("Retry-After", strconv.Itoa(seconds))
			http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-Request-ID")
		if id == "" {
			id = newRequestID()
		}
		r.Header.Set("X-Request-ID", id)
		w.Header().Set("X-Request-ID", id)
		started := time.Now()
		recorder := &statusRecorder{ResponseWriter: w}
		next.ServeHTTP(recorder, r)
		status := recorder.status
		if status == 0 {
			status = http.StatusOK
		}
		if logger, ok := s.logger.(RequestLogger); ok {
			logger.Request(id, clientIP(r.RemoteAddr), r.Method, r.URL.Path, status, time.Since(started), s.currentMemoryPercent())
		}
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (w *statusRecorder) WriteHeader(status int) {
	if w.status != 0 {
		return
	}
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *statusRecorder) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(p)
}

func (w *statusRecorder) Flush() {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *statusRecorder) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (s *Server) BeginShutdown() { s.mu.Lock(); s.ready = false; s.mu.Unlock() }

// Monitor periodically enforces the protective working-set threshold even when /usage is not being polled.
func (s *Server) Monitor(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	lastPersist := time.Now()
	for {
		select {
		case <-ctx.Done():
			_ = s.persistState()
			return
		case <-ticker.C:
			var u cgroup.Usage
			var err error
			if sampler, ok := s.reader.(cgroup.CPUSampler); ok {
				u, err = sampler.SampleCPU()
			} else {
				u, err = s.reader.Read()
			}
			if err != nil {
				continue
			}
			if u.Limit > 0 {
				debug.SetMemoryLimit(int64(u.Limit * 85 / 100))
			}
			s.recordPeak(u.Working)
			if u.Limit == 0 || percent(u.Working, u.Limit) <= 95 {
				if time.Since(lastPersist) >= 5*time.Second {
					_ = s.persistState()
					lastPersist = time.Now()
				}
				continue
			}
			s.triggerProtectiveExit(u)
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
	newPeak := s.recordPeak(u.Working)
	if err := s.persistState(); err != nil {
		http.Error(w, "persist usage peak", 500)
		return
	}
	s.mu.Lock()
	peak, started := s.state.PeakWorkingSet, s.started
	s.mu.Unlock()
	if newPeak && s.logger != nil {
		s.logger.Event("info", "memory_peak", percent(u.Working, u.Limit), requestID(r))
	}
	pct := percent(u.Working, u.Limit)
	exiting := s.exit != nil && exceedsProtectiveThreshold(u)
	status := http.StatusOK
	if exiting {
		status = http.StatusServiceUnavailable
	}
	writeJSON(w, status, Snapshot{MemoryCurrentBytes: u.Current, WorkingSetBytes: u.Working, MemoryLimitBytes: u.Limit, MemoryPercent: pct, PeakWorkingSet: peak, CPUUsageUsec: u.CPUUsec, CPULimitCores: u.CPULimitCores, CPUPercent: u.CPUPercent, Recommendation: recommendation(u.Limit, percent(peak, u.Limit), time.Since(started), s.minimumObservation), Exiting: exiting})
	if exiting {
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		s.triggerProtectiveExit(u)
	}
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
	noLimit := 0
	if u.Limit == 0 {
		noLimit = 1
	}
	fmt.Fprintf(w, "# HELP ramwatch_memory_limit_no_limit Whether the cgroup has no memory limit (1=yes, 0=no).\n# TYPE ramwatch_memory_limit_no_limit gauge\nramwatch_memory_limit_no_limit %d\n", noLimit)
	fmt.Fprintf(w, "# HELP ramwatch_memory_peak_working_set_bytes Persisted peak working set.\n# TYPE ramwatch_memory_peak_working_set_bytes gauge\nramwatch_memory_peak_working_set_bytes %d\n", peak)
	fmt.Fprintf(w, "# HELP ramwatch_start_count Persisted process start count.\n# TYPE ramwatch_start_count gauge\nramwatch_start_count %d\n", starts)
	fmt.Fprintf(w, "# HELP ramwatch_cpu_usage_usec Cumulative cgroup CPU usage in microseconds.\n# TYPE ramwatch_cpu_usage_usec counter\nramwatch_cpu_usage_usec %d\n", u.CPUUsec)
	fmt.Fprintf(w, "# HELP ramwatch_cpu_utilization_percent CPU utilization as a percentage of its quota.\n# TYPE ramwatch_cpu_utilization_percent gauge\nramwatch_cpu_utilization_percent %g\n", u.CPUPercent)
	fmt.Fprintf(w, "# HELP ramwatch_rate_limited_total Requests rejected by the per-IP token bucket.\n# TYPE ramwatch_rate_limited_total counter\nramwatch_rate_limited_total %d\n", s.rateLimiter.limited.Load())
	if l, ok := s.logger.(interface{ WriteErrors() uint64 }); ok {
		fmt.Fprintf(w, "# HELP ramwatch_log_write_errors_total Number of JSON log write or rotation errors.\n# TYPE ramwatch_log_write_errors_total counter\nramwatch_log_write_errors_total %d\n", l.WriteErrors())
	} else {
		fmt.Fprint(w, "# HELP ramwatch_log_write_errors_total Number of JSON log write or rotation errors.\n# TYPE ramwatch_log_write_errors_total counter\nramwatch_log_write_errors_total 0\n")
	}
	if l, ok := s.logger.(interface{ CloseErrors() uint64 }); ok {
		fmt.Fprintf(w, "# HELP ramwatch_log_close_errors_total Number of JSON log file close warnings.\n# TYPE ramwatch_log_close_errors_total counter\nramwatch_log_close_errors_total %d\n", l.CloseErrors())
	} else {
		fmt.Fprint(w, "# HELP ramwatch_log_close_errors_total Number of JSON log file close warnings.\n# TYPE ramwatch_log_close_errors_total counter\nramwatch_log_close_errors_total 0\n")
	}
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
	u, err := s.reader.Read()
	if err != nil {
		http.Error(w, "read cgroup limit", http.StatusServiceUnavailable)
		return
	}
	capBytes := percentageOfLimit(u.Limit, s.workCapPercent)
	allocationBytes := uint64(mb << 20)
	s.workMu.Lock()
	if capBytes == 0 || wouldExceedCap(u.Working, s.allocatingBytes, allocationBytes, capBytes) || s.workHeldBytes > capBytes || allocationBytes > capBytes-s.workHeldBytes {
		s.workMu.Unlock()
		http.Error(w, "work allocation percentage cap reached", http.StatusTooManyRequests)
		return
	}
	s.workHeldBytes += allocationBytes
	s.allocatingBytes += allocationBytes
	s.workMu.Unlock()

	b := make([]byte, mb<<20)
	var crossedThreshold *cgroup.Usage
	const touchChunkBytes = 1 << 20
	for start := 0; start < len(b); start += touchChunkBytes {
		end := start + touchChunkBytes
		if end > len(b) {
			end = len(b)
		}
		for i := start; i < end; i += pageSize {
			b[i] = byte(i / pageSize)
		}
		current, readErr := s.reader.Read()
		if readErr == nil {
			s.recordPeak(current.Working)
			if s.exit != nil && exceedsProtectiveThreshold(current) {
				crossedThreshold = &current
				break
			}
		}
	}
	if crossedThreshold != nil {
		s.workMu.Lock()
		s.workHeldBytes -= allocationBytes
		s.allocatingBytes -= allocationBytes
		s.workMu.Unlock()
		_ = s.persistState()
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "exiting", "exiting": true, "working_set_bytes": crossedThreshold.Working, "memory_limit_bytes": crossedThreshold.Limit})
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		s.triggerProtectiveExit(*crossedThreshold)
		return
	}
	s.workMu.Lock()
	s.work = append(s.work, b)
	s.allocatingBytes -= allocationBytes
	heldAllocations := len(s.work)
	s.workMu.Unlock()

	current, readErr := s.reader.Read()
	if readErr == nil {
		s.recordPeak(current.Working)
	}
	if readErr == nil && s.exit != nil && exceedsProtectiveThreshold(current) {
		_ = s.persistState()
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "exiting", "exiting": true, "working_set_bytes": current.Working, "memory_limit_bytes": current.Limit})
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		s.triggerProtectiveExit(current)
		return
	}
	if err := s.persistState(); err != nil {
		http.Error(w, "persist usage peak", http.StatusInternalServerError)
		return
	}
	if s.logger != nil {
		memoryPct := s.currentMemoryPercent()
		if readErr == nil {
			memoryPct = percent(current.Working, current.Limit)
		}
		s.logger.Event("info", "work_allocated", memoryPct, requestID(r))
	}
	writeJSON(w, 200, map[string]int{"allocated_mb": mb, "held_allocations": heldAllocations})
}
func (s *Server) release(w http.ResponseWriter, r *http.Request) {
	s.workMu.Lock()
	s.work = nil
	s.workHeldBytes = s.allocatingBytes
	s.workMu.Unlock()
	if s.logger != nil {
		s.logger.Event("info", "work_released", s.currentMemoryPercent(), requestID(r))
	}
	writeJSON(w, 200, map[string]string{"status": "released"})
}
func (s *Server) recordPeak(working uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if working <= s.state.PeakWorkingSet {
		return false
	}
	s.state.PeakWorkingSet = working
	s.stateVersion++
	s.stateDirty = true
	return true
}
func (s *Server) triggerProtectiveExit(u cgroup.Usage) {
	if s.exit == nil || !exceedsProtectiveThreshold(u) {
		return
	}
	s.exitOnce.Do(func() {
		_ = s.persistState()
		if s.logger != nil {
			s.logger.Event("error", "protective_memory_exit", percent(u.Working, u.Limit), "")
		}
		s.exit(2)
	})
}
func exceedsProtectiveThreshold(u cgroup.Usage) bool {
	return u.Limit > 0 && percent(u.Working, u.Limit) > 95
}

func wouldExceedCap(working, pending, requested, cap uint64) bool {
	if cap == 0 || working > cap {
		return true
	}
	remaining := cap - working
	if pending > remaining {
		return true
	}
	remaining -= pending
	return requested > remaining
}
func (s *Server) currentMemoryPercent() float64 {
	u, err := s.reader.Read()
	if err != nil {
		return 0
	}
	return percent(u.Working, u.Limit)
}
func (s *Server) persistState() error {
	s.persistMu.Lock()
	defer s.persistMu.Unlock()
	s.mu.Lock()
	if !s.stateDirty {
		s.mu.Unlock()
		return nil
	}
	snapshot, version := s.state, s.stateVersion
	s.mu.Unlock()
	if err := s.writeState(snapshot); err != nil {
		return err
	}
	s.mu.Lock()
	if s.stateVersion == version {
		s.stateDirty = false
	}
	s.mu.Unlock()
	return nil
}

func writeStateFile(dataDir string, state State) error {
	b, err := json.Marshal(state)
	if err != nil {
		return err
	}
	tmp := filepath.Join(dataDir, "state.tmp")
	if err = os.WriteFile(tmp, append(b, '\n'), 0640); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(dataDir, "state.json"))
}
func recommendation(limit uint64, pct float64, observed, minimum time.Duration) string {
	if limit == 0 {
		return "no-limit"
	}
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
	return newRequestID()
}

func newRequestID() string {
	var id [16]byte
	if _, err := rand.Read(id[:]); err == nil {
		return hex.EncodeToString(id[:])
	}
	return fmt.Sprintf("%d-%d", time.Now().UnixNano(), requestSequence.Add(1))
}
func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
