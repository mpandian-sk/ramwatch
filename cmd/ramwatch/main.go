package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const pageSize = 4096

type cgroupUsage struct {
	Current    uint64
	Working    uint64
	Limit      uint64
	CPUUsec    uint64
	CPUMax     float64
	CPUPercent float64
}

type usageSnapshot struct {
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

type persistedState struct {
	PeakWorkingSet uint64 `json:"peak_working_set_bytes"`
	StartCount     uint64 `json:"start_count"`
}

type server struct {
	cgroupDir   string
	dataDir     string
	logger      *eventLogger
	mu          sync.Mutex
	state       persistedState
	workMu      sync.Mutex
	work        [][]byte
	cpuMu       sync.Mutex
	lastCPUUsec uint64
	lastCPUTime time.Time
	cpuPercent  float64
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		os.Exit(healthcheck())
	}
	if err := run(); err != nil {
		log.Printf("ramwatch: %v", err)
		os.Exit(1)
	}
}

func healthcheck() int {
	address := env("RAMWATCH_HEALTH_URL", "http://127.0.0.1:8080/healthz")
	client := http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(address)
	if err != nil {
		return 1
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 1
	}
	return 0
}

func run() error {
	cgroupDir := env("RAMWATCH_CGROUP_DIR", "/sys/fs/cgroup")
	dataDir := env("RAMWATCH_DATA_DIR", "/data")
	logDir := env("RAMWATCH_LOG_DIR", "/logs")
	if err := os.MkdirAll(dataDir, 0750); err != nil {
		return fmt.Errorf("create data directory: %w", err)
	}
	logger, err := newEventLogger(logDir, 100<<20, 20)
	if err != nil {
		return err
	}
	defer logger.Close()
	s := &server{cgroupDir: cgroupDir, dataDir: dataDir, logger: logger}
	if err := s.loadState(); err != nil {
		return err
	}
	s.mu.Lock()
	s.state.StartCount++
	if err := s.saveStateLocked(); err != nil {
		s.mu.Unlock()
		return err
	}
	s.mu.Unlock()
	if limit, err := readUintFile(cgroupDir + "/memory.max"); err == nil && limit > 0 {
		// Leave room for non-Go memory and runtime metadata under the container cap.
		debug.SetMemoryLimit(int64(limit * 85 / 100))
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.health)
	mux.HandleFunc("GET /readyz", s.health)
	mux.HandleFunc("GET /usage", s.usage)
	mux.HandleFunc("GET /metrics", s.metrics)
	mux.HandleFunc("GET /work", s.allocate)
	mux.HandleFunc("POST /work/release", s.release)
	addr := env("RAMWATCH_ADDR", ":8080")
	httpServer := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(shutdownCtx)
	}()
	s.logger.Event("info", "server_start", 0, "")
	err = httpServer.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		s.logger.Event("info", "server_stop", 0, "")
		return nil
	}
	return err
}

func (s *server) health(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *server) usage(w http.ResponseWriter, r *http.Request) {
	u, err := s.readCgroup()
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	s.mu.Lock()
	if u.Working > s.state.PeakWorkingSet {
		s.state.PeakWorkingSet = u.Working
		if err := s.saveStateLocked(); err != nil {
			s.mu.Unlock()
			http.Error(w, "persist usage peak", http.StatusInternalServerError)
			return
		}
		s.logger.Event("info", "memory_peak", percent(u.Working, u.Limit), requestID(r))
	}
	state := s.state
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, usageSnapshot{
		MemoryCurrentBytes: u.Current,
		WorkingSetBytes:    u.Working,
		MemoryLimitBytes:   u.Limit,
		MemoryPercent:      percent(u.Working, u.Limit),
		PeakWorkingSet:     state.PeakWorkingSet,
		CPUUsageUsec:       u.CPUUsec,
		CPULimitCores:      u.CPUMax,
		CPUPercent:         u.CPUPercent,
		Recommendation:     recommendation(percent(state.PeakWorkingSet, u.Limit)),
	})
}

func (s *server) metrics(w http.ResponseWriter, r *http.Request) {
	u, err := s.readCgroup()
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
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

func (s *server) allocate(w http.ResponseWriter, r *http.Request) {
	mb, err := strconv.Atoi(r.URL.Query().Get("mb"))
	if err != nil || mb < 1 || mb > 64 {
		http.Error(w, "mb must be between 1 and 64", http.StatusBadRequest)
		return
	}
	s.workMu.Lock()
	defer s.workMu.Unlock()
	if len(s.work) >= 4 {
		http.Error(w, "work allocation concurrency cap reached", http.StatusTooManyRequests)
		return
	}
	var held int
	for _, allocation := range s.work {
		held += len(allocation)
	}
	if held+(mb<<20) > 128<<20 {
		http.Error(w, "work allocation total cap is 128 MiB", http.StatusTooManyRequests)
		return
	}
	b := make([]byte, mb<<20)
	for i := 0; i < len(b); i += pageSize {
		b[i] = byte(i / pageSize)
	}
	s.work = append(s.work, b)
	s.logger.Event("info", "work_allocated", 0, requestID(r))
	writeJSON(w, http.StatusOK, map[string]int{"allocated_mb": mb, "held_allocations": len(s.work)})
}

func (s *server) release(w http.ResponseWriter, r *http.Request) {
	s.workMu.Lock()
	s.work = nil
	s.workMu.Unlock()
	s.logger.Event("info", "work_released", 0, requestID(r))
	writeJSON(w, http.StatusOK, map[string]string{"status": "released"})
}

func (s *server) readCgroup() (cgroupUsage, error) {
	base := s.cgroupDir
	current, err := readUintFile(base + "/memory.current")
	if err != nil {
		return cgroupUsage{}, fmt.Errorf("read memory.current: %w", err)
	}
	limit, err := readUintFile(base + "/memory.max")
	if err != nil {
		return cgroupUsage{}, fmt.Errorf("read memory.max: %w", err)
	}
	stat, err := os.ReadFile(base + "/memory.stat")
	if err != nil {
		return cgroupUsage{}, fmt.Errorf("read memory.stat: %w", err)
	}
	var inactive uint64
	for _, line := range strings.Split(string(stat), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 2 && fields[0] == "inactive_file" {
			inactive, _ = strconv.ParseUint(fields[1], 10, 64)
		}
	}
	working := uint64(0)
	if current > inactive {
		working = current - inactive
	}
	cpuStat, err := os.ReadFile(base + "/cpu.stat")
	if err != nil {
		return cgroupUsage{}, fmt.Errorf("read cpu.stat: %w", err)
	}
	var usageUsec uint64
	for _, line := range strings.Split(string(cpuStat), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 2 && fields[0] == "usage_usec" {
			usageUsec, _ = strconv.ParseUint(fields[1], 10, 64)
		}
	}
	cpuBytes, err := os.ReadFile(base + "/cpu.max")
	if err != nil {
		return cgroupUsage{}, fmt.Errorf("read cpu.max: %w", err)
	}
	cpuFields := strings.Fields(string(cpuBytes))
	var cpus float64
	if len(cpuFields) == 2 && cpuFields[0] != "max" {
		quota, e1 := strconv.ParseFloat(cpuFields[0], 64)
		period, e2 := strconv.ParseFloat(cpuFields[1], 64)
		if e1 == nil && e2 == nil && period > 0 {
			cpus = quota / period
		}
	}
	now := time.Now()
	s.cpuMu.Lock()
	if !s.lastCPUTime.IsZero() && now.After(s.lastCPUTime) && usageUsec >= s.lastCPUUsec {
		elapsedUsec := float64(now.Sub(s.lastCPUTime).Microseconds())
		if elapsedUsec > 0 {
			quotaCores := cpus
			if quotaCores == 0 {
				quotaCores = 1
			}
			s.cpuPercent = float64(usageUsec-s.lastCPUUsec) / elapsedUsec / quotaCores * 100
		}
	}
	s.lastCPUUsec, s.lastCPUTime = usageUsec, now
	cpuPercent := s.cpuPercent
	s.cpuMu.Unlock()
	return cgroupUsage{Current: current, Working: working, Limit: limit, CPUUsec: usageUsec, CPUMax: cpus, CPUPercent: cpuPercent}, nil
}

func (s *server) loadState() error {
	b, err := os.ReadFile(s.dataDir + "/state.json")
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return json.Unmarshal(b, &s.state)
}

func (s *server) saveStateLocked() error {
	b, err := json.Marshal(s.state)
	if err != nil {
		return err
	}
	tmp := s.dataDir + "/state.tmp"
	if err := os.WriteFile(tmp, append(b, '\n'), 0640); err != nil {
		return err
	}
	return os.Rename(tmp, s.dataDir+"/state.json")
}

func readUintFile(path string) (uint64, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	value := strings.TrimSpace(string(b))
	if value == "max" {
		return 0, nil
	}
	return strconv.ParseUint(value, 10, 64)
}

func recommendation(pct float64) string {
	switch {
	case pct >= 85:
		return "raise limit"
	case pct > 0 && pct < 50:
		return "over-provisioned"
	default:
		return "right-sized"
	}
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

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
