package service

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"ramwatch/internal/cgroup"
)

type fixtureReader struct{ usage cgroup.Usage }

func (f fixtureReader) Read() (cgroup.Usage, error) { return f.usage, nil }

type changingReader struct {
	mu        sync.Mutex
	readings  []cgroup.Usage
	readCount int
}

type growingReader struct {
	mu    sync.Mutex
	calls uint64
	limit uint64
}

func (r *growingReader) Read() (cgroup.Usage, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	working := (r.calls - 1) << 20
	return cgroup.Usage{Current: working, Working: working, Limit: r.limit}, nil
}

func (r *changingReader) Read() (cgroup.Usage, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.readCount++
	if len(r.readings) > 1 {
		u := r.readings[0]
		r.readings = r.readings[1:]
		return u, nil
	}
	return r.readings[0], nil
}

type blockingReader struct {
	mu      sync.Mutex
	calls   int
	started chan struct{}
	release chan struct{}
}

func (r *blockingReader) Read() (cgroup.Usage, error) {
	r.mu.Lock()
	r.calls++
	call := r.calls
	r.mu.Unlock()
	if call <= 2 {
		r.started <- struct{}{}
		<-r.release
	}
	return cgroup.Usage{Current: 5 << 20, Working: 5 << 20, Limit: 10 << 20}, nil
}

type captureLogger struct {
	mu          sync.Mutex
	pcts        []float64
	errors      uint64
	closeErrors uint64
	requests    []requestRecord
}

type requestRecord struct {
	id, ip, method, path string
	status               int
	duration             time.Duration
	pct                  float64
}

func (l *captureLogger) Event(_ string, _ string, pct float64, _ string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.pcts = append(l.pcts, pct)
}

func (l *captureLogger) WriteErrors() uint64 { l.mu.Lock(); defer l.mu.Unlock(); return l.errors }
func (l *captureLogger) CloseErrors() uint64 { l.mu.Lock(); defer l.mu.Unlock(); return l.closeErrors }
func (l *captureLogger) Request(id, ip, method, path string, status int, duration time.Duration, pct float64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.requests = append(l.requests, requestRecord{id: id, ip: ip, method: method, path: path, status: status, duration: duration, pct: pct})
}

func TestRecommendationRequiresTimeAndMeaningfulLoad(t *testing.T) {
	for _, tc := range []struct {
		pct  float64
		age  time.Duration
		want string
	}{
		{2.6, time.Hour, "over-provisioned"}, {40, 9*time.Minute + 59*time.Second, "insufficient-data"}, {29.9, 10 * time.Minute, "over-provisioned"}, {30, 10 * time.Minute, "right-sized"}, {50, 10 * time.Minute, "right-sized"}, {80, 10 * time.Minute, "right-sized"}, {80.1, 10 * time.Minute, "raise-limit"},
	} {
		if got := recommendation(100, tc.pct, tc.age, 10*time.Minute); got != tc.want {
			t.Errorf("recommendation(%v, %v) = %q, want %q", tc.pct, tc.age, got, tc.want)
		}
	}
}

func TestNoMemoryLimitHasExplicitRecommendationAndMetric(t *testing.T) {
	s, err := New(Config{Reader: fixtureReader{cgroup.Usage{Current: 12 << 20, Working: 12 << 20}}, DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	h := s.Handler()
	r := httptest.NewRecorder()
	h.ServeHTTP(r, httptest.NewRequest("GET", "/usage", nil))
	var got Snapshot
	if err := json.Unmarshal(r.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Recommendation != "no-limit" {
		t.Fatalf("recommendation=%q", got.Recommendation)
	}
	r = httptest.NewRecorder()
	h.ServeHTTP(r, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(r.Body.String(), "ramwatch_memory_limit_no_limit 1") {
		t.Fatalf("missing no-limit metric: %s", r.Body.String())
	}
}

func TestWorkEndpointDisabledByDefault(t *testing.T) {
	s, err := New(Config{Reader: fixtureReader{cgroup.Usage{Limit: 10 << 20}}, DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRecorder()
	s.Handler().ServeHTTP(r, httptest.NewRequest("GET", "/work?mb=1", nil))
	if r.Code != http.StatusNotFound {
		t.Fatalf("status=%d, want 404", r.Code)
	}
}

func TestWorkAllocationCapUsesPercentageOfCgroupLimit(t *testing.T) {
	s, err := New(Config{Reader: fixtureReader{cgroup.Usage{Limit: 10 << 20}}, DataDir: t.TempDir(), EnableWork: true, WorkCapPercent: 110})
	if err != nil {
		t.Fatal(err)
	}
	h := s.Handler()
	for _, mb := range []int{5, 6} {
		r := httptest.NewRecorder()
		h.ServeHTTP(r, httptest.NewRequest("GET", fmt.Sprintf("/work?mb=%d", mb), nil))
		if r.Code != http.StatusOK {
			t.Fatalf("%d MiB allocation status=%d body=%s", mb, r.Code, r.Body.String())
		}
	}
	r := httptest.NewRecorder()
	h.ServeHTTP(r, httptest.NewRequest("GET", "/work?mb=1", nil))
	if r.Code != http.StatusTooManyRequests {
		t.Fatalf("over-cap allocation status=%d, want 429", r.Code)
	}
}

func TestWorkRejectsProjectedWorkingSetOverCap(t *testing.T) {
	s, err := New(Config{Reader: fixtureReader{cgroup.Usage{Current: 10 << 20, Working: 10 << 20, Limit: 10 << 20}}, DataDir: t.TempDir(), EnableWork: true})
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRecorder()
	s.Handler().ServeHTTP(r, httptest.NewRequest("GET", "/work?mb=2", nil))
	if r.Code != http.StatusTooManyRequests {
		t.Fatalf("projected over-cap status=%d, want 429", r.Code)
	}
	if len(s.work) != 0 {
		t.Fatalf("unexpected allocations held: %d", len(s.work))
	}
}

func TestWorkLimitsOnlyTwoInflightRequests(t *testing.T) {
	reader := blockingReader{started: make(chan struct{}, 2), release: make(chan struct{})}
	s, err := New(Config{Reader: &reader, DataDir: t.TempDir(), EnableWork: true})
	if err != nil {
		t.Fatal(err)
	}
	h := s.Handler()
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := httptest.NewRecorder()
			h.ServeHTTP(r, httptest.NewRequest("GET", "/work?mb=1", nil))
			if r.Code != http.StatusOK {
				t.Errorf("in-flight request status=%d", r.Code)
			}
		}()
	}
	deadline := time.After(time.Second)
	for len(s.inFlight) < 2 {
		select {
		case <-deadline:
			t.Fatal("two allocation requests did not become in-flight")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	r := httptest.NewRecorder()
	h.ServeHTTP(r, httptest.NewRequest("GET", "/work?mb=1", nil))
	if r.Code != http.StatusTooManyRequests {
		t.Fatalf("third in-flight request status=%d, want 429", r.Code)
	}
	close(reader.release)
	wg.Wait()
}

func TestWorkAllocatedLogUsesCurrentMemoryPercent(t *testing.T) {
	logger := &captureLogger{}
	s, err := New(Config{Reader: fixtureReader{cgroup.Usage{Current: 5 << 20, Working: 5 << 20, Limit: 10 << 20}}, DataDir: t.TempDir(), Logger: logger, EnableWork: true})
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRecorder()
	s.Handler().ServeHTTP(r, httptest.NewRequest("GET", "/work?mb=1", nil))
	if r.Code != http.StatusOK {
		t.Fatalf("allocation status=%d", r.Code)
	}
	logger.mu.Lock()
	defer logger.mu.Unlock()
	if len(logger.pcts) != 1 || logger.pcts[0] != 50 {
		t.Fatalf("logged memory percentages=%v, want [50]", logger.pcts)
	}
}

func TestAllocationChecksProtectiveThresholdSynchronously(t *testing.T) {
	reader := &changingReader{readings: []cgroup.Usage{{Limit: 100 << 20, Working: 90 << 20}, {Limit: 100 << 20, Working: 94 << 20}, {Limit: 100 << 20, Working: 97 << 20}}}
	exitCode := 0
	s, err := New(Config{Reader: reader, DataDir: t.TempDir(), EnableWork: true, Exit: func(code int) { exitCode = code }})
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRecorder()
	s.Handler().ServeHTTP(r, httptest.NewRequest("GET", "/work?mb=3", nil))
	if exitCode != 2 {
		t.Fatalf("protective exit code=%d, want 2", exitCode)
	}
	var got map[string]any
	if err := json.Unmarshal(r.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if r.Code != http.StatusServiceUnavailable || got["exiting"] != true {
		t.Fatalf("protective response=%d %v", r.Code, got)
	}
	reader.mu.Lock()
	reads := reader.readCount
	reader.mu.Unlock()
	if reads != 3 {
		t.Fatalf("reader sampled %d times, want initial check plus two 1 MiB chunks", reads)
	}
}

func TestPeakIsPersistedBeforeProtectiveExit(t *testing.T) {
	dataDir := t.TempDir()
	exitPeak := uint64(0)
	reader := &changingReader{readings: []cgroup.Usage{{Limit: 100 << 20, Working: 90 << 20}, {Limit: 100 << 20, Working: 97 << 20}}}
	s, err := New(Config{Reader: reader, DataDir: dataDir, EnableWork: true, Exit: func(int) {
		b, readErr := os.ReadFile(filepath.Join(dataDir, "state.json"))
		if readErr != nil {
			t.Errorf("read persisted peak at exit: %v", readErr)
			return
		}
		var persisted State
		if jsonErr := json.Unmarshal(b, &persisted); jsonErr != nil {
			t.Errorf("decode persisted state: %v", jsonErr)
			return
		}
		exitPeak = persisted.PeakWorkingSet
	}})
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRecorder()
	s.Handler().ServeHTTP(r, httptest.NewRequest("GET", "/work?mb=1", nil))
	if exitPeak != 97<<20 {
		t.Fatalf("persisted peak at exit=%d, want %d", exitPeak, uint64(97<<20))
	}
}

func TestWorkRequestPersistsPeakOnlyOnce(t *testing.T) {
	reader := &growingReader{limit: 1 << 30}
	s, err := New(Config{Reader: reader, DataDir: t.TempDir(), EnableWork: true})
	if err != nil {
		t.Fatal(err)
	}
	var writes atomic.Int32
	s.writeState = func(state State) error { writes.Add(1); return writeStateFile(s.dataDir, state) }
	r := httptest.NewRecorder()
	s.Handler().ServeHTTP(r, httptest.NewRequest("GET", "/work?mb=64", nil))
	if r.Code != http.StatusOK {
		t.Fatalf("allocation status=%d: %s", r.Code, r.Body.String())
	}
	if got := writes.Load(); got != 1 {
		t.Fatalf("state writes for one /work request=%d, want 1", got)
	}
}

func TestUsageFlushesExitingSnapshotBeforeProtectiveExit(t *testing.T) {
	exitCode := 0
	r := httptest.NewRecorder()
	responseWasFlushed := false
	s, err := New(Config{Reader: fixtureReader{cgroup.Usage{Current: 97 << 20, Working: 97 << 20, Limit: 100 << 20}}, DataDir: t.TempDir(), Exit: func(code int) {
		exitCode = code
		responseWasFlushed = r.Flushed && r.Code == http.StatusServiceUnavailable && strings.Contains(r.Body.String(), `"exiting":true`)
	}})
	if err != nil {
		t.Fatal(err)
	}
	s.Handler().ServeHTTP(r, httptest.NewRequest("GET", "/usage", nil))
	var got Snapshot
	if err := json.Unmarshal(r.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if r.Code != http.StatusServiceUnavailable || !got.Exiting || got.WorkingSetBytes != 97<<20 {
		t.Fatalf("usage response=%d %+v", r.Code, got)
	}
	if exitCode != 2 {
		t.Fatalf("exit code=%d, want 2", exitCode)
	}
	if !responseWasFlushed {
		t.Fatal("usage response was not flushed before protective exit")
	}
}

func TestNilExitDoesNotConsumeProtectiveExitOnce(t *testing.T) {
	reader := fixtureReader{cgroup.Usage{Limit: 100 << 20, Working: 97 << 20}}
	s, err := New(Config{Reader: reader, DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRecorder()
	s.Handler().ServeHTTP(r, httptest.NewRequest("GET", "/usage", nil))
	exitCode := 0
	s.exit = func(code int) { exitCode = code }
	r = httptest.NewRecorder()
	s.Handler().ServeHTTP(r, httptest.NewRequest("GET", "/usage", nil))
	if exitCode != 2 {
		t.Fatalf("protective exit code=%d after callback was installed", exitCode)
	}
}

func TestHealthMetricsAndWorkReleaseEndpoints(t *testing.T) {
	s, err := New(Config{Reader: fixtureReader{cgroup.Usage{Limit: 16 << 20}}, DataDir: t.TempDir(), EnableWork: true})
	if err != nil {
		t.Fatal(err)
	}
	h := s.Handler()
	health := httptest.NewRecorder()
	h.ServeHTTP(health, httptest.NewRequest("GET", "/healthz", nil))
	if health.Code != http.StatusOK {
		t.Fatalf("health status=%d", health.Code)
	}
	metrics := httptest.NewRecorder()
	h.ServeHTTP(metrics, httptest.NewRequest("GET", "/metrics", nil))
	if metrics.Code != http.StatusOK || !strings.Contains(metrics.Body.String(), "ramwatch_memory_working_set_bytes") {
		t.Fatalf("metrics response=%d %s", metrics.Code, metrics.Body.String())
	}
	alloc := httptest.NewRecorder()
	h.ServeHTTP(alloc, httptest.NewRequest("GET", "/work?mb=1", nil))
	if alloc.Code != http.StatusOK {
		t.Fatalf("allocation status=%d", alloc.Code)
	}
	release := httptest.NewRecorder()
	h.ServeHTTP(release, httptest.NewRequest("POST", "/work/release", nil))
	if release.Code != http.StatusOK || len(s.work) != 0 {
		t.Fatalf("release status=%d retained=%d", release.Code, len(s.work))
	}
}

func TestMetricsExposeLogErrorCounters(t *testing.T) {
	logger := &captureLogger{errors: 3, closeErrors: 2}
	s, err := New(Config{Reader: fixtureReader{}, DataDir: t.TempDir(), Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRecorder()
	s.Handler().ServeHTTP(r, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(r.Body.String(), "ramwatch_log_write_errors_total 3") {
		t.Fatalf("missing write error counter: %s", r.Body.String())
	}
	if !strings.Contains(r.Body.String(), "ramwatch_log_close_errors_total 2") {
		t.Fatalf("missing close warning counter: %s", r.Body.String())
	}
}

func TestRateLimitReturnsRetryAfterAndExemptsHealthAndMetrics(t *testing.T) {
	s, err := New(Config{Reader: fixtureReader{cgroup.Usage{Current: 5 << 20, Working: 5 << 20, Limit: 10 << 20}}, DataDir: t.TempDir(), RateLimitRate: 1, RateLimitBurst: 1})
	if err != nil {
		t.Fatal(err)
	}
	h := s.Handler()
	request := func(path string) *httptest.ResponseRecorder {
		r := httptest.NewRecorder()
		req := httptest.NewRequest("GET", path, nil)
		req.RemoteAddr = "192.0.2.10:1234"
		h.ServeHTTP(r, req)
		return r
	}
	if r := request("/usage"); r.Code != http.StatusOK {
		t.Fatalf("first usage status=%d", r.Code)
	}
	limited := request("/usage")
	if limited.Code != http.StatusTooManyRequests || limited.Header().Get("Retry-After") == "" {
		t.Fatalf("limited response=%d headers=%v", limited.Code, limited.Header())
	}
	for _, path := range []string{"/healthz", "/readyz", "/metrics"} {
		if r := request(path); r.Code != http.StatusOK {
			t.Errorf("exempt %s status=%d", path, r.Code)
		}
	}
	if !strings.Contains(request("/metrics").Body.String(), "ramwatch_rate_limited_total 1") {
		t.Fatal("rate limit counter not exposed")
	}
}

func TestRateLimitsAreIsolatedPerClientIP(t *testing.T) {
	s, err := New(Config{Reader: fixtureReader{cgroup.Usage{Limit: 10 << 20}}, DataDir: t.TempDir(), RateLimitRate: 1, RateLimitBurst: 1})
	if err != nil {
		t.Fatal(err)
	}
	h := s.Handler()
	request := func(ip string) int {
		r := httptest.NewRecorder()
		req := httptest.NewRequest("GET", "/usage", nil)
		req.RemoteAddr = ip + ":1234"
		h.ServeHTTP(r, req)
		return r.Code
	}
	if code := request("192.0.2.1"); code != http.StatusOK {
		t.Fatalf("first client status=%d", code)
	}
	if code := request("192.0.2.2"); code != http.StatusOK {
		t.Fatalf("second client status=%d", code)
	}
	if code := request("192.0.2.1"); code != http.StatusTooManyRequests {
		t.Fatalf("repeated client status=%d, want 429", code)
	}
}

func TestRequestMiddlewareSetsIDAndLogsFields(t *testing.T) {
	logger := &captureLogger{}
	s, err := New(Config{Reader: fixtureReader{cgroup.Usage{Limit: 10 << 20}}, DataDir: t.TempDir(), Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRecorder()
	s.Handler().ServeHTTP(r, httptest.NewRequest("GET", "/healthz", nil))
	requestID := r.Header().Get("X-Request-ID")
	if requestID == "" {
		t.Fatal("missing response X-Request-ID")
	}
	logger.mu.Lock()
	defer logger.mu.Unlock()
	if len(logger.requests) != 1 {
		t.Fatalf("request logs=%d, want 1", len(logger.requests))
	}
	got := logger.requests[0]
	if got.id != requestID || got.ip == "" || got.method != "GET" || got.path != "/healthz" || got.status != http.StatusOK {
		t.Fatalf("request log=%+v", got)
	}
}

func TestTokenBucketRefillsAndCountsRejectedRequests(t *testing.T) {
	limiter := newIPRateLimiter(2, 1)
	now := time.Now()
	if ok, _ := limiter.allow("192.0.2.1", now); !ok {
		t.Fatal("first token rejected")
	}
	if ok, retry := limiter.allow("192.0.2.1", now); ok || retry <= 0 {
		t.Fatalf("second request result=(%v,%v), want limited with retry", ok, retry)
	}
	if ok, _ := limiter.allow("192.0.2.1", now.Add(time.Second)); !ok {
		t.Fatal("bucket did not refill")
	}
	if got := limiter.limited.Load(); got != 1 {
		t.Fatalf("limited count=%d", got)
	}
}

func TestUsageWorkingSetPersistsPeakAndInitiallyInsufficient(t *testing.T) {
	s, err := New(Config{Reader: fixtureReader{cgroup.Usage{Current: 6_600_000, Working: 6_600_000, Limit: 256 << 20}}, DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRecorder()
	s.Handler().ServeHTTP(r, httptest.NewRequest("GET", "/usage", nil))
	if r.Code != 200 {
		t.Fatalf("status=%d body=%s", r.Code, r.Body.String())
	}
	var got Snapshot
	if err = json.Unmarshal(r.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Recommendation != "insufficient-data" {
		t.Fatalf("recommendation=%q", got.Recommendation)
	}
	if got.PeakWorkingSet != 6_600_000 {
		t.Fatalf("peak=%d", got.PeakWorkingSet)
	}
}

func TestReadinessFailsDuringShutdown(t *testing.T) {
	s, err := New(Config{Reader: fixtureReader{}, DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	s.BeginShutdown()
	r := httptest.NewRecorder()
	s.Handler().ServeHTTP(r, httptest.NewRequest("GET", "/readyz", nil))
	if r.Code != 503 {
		t.Fatalf("readiness status=%d", r.Code)
	}
}
