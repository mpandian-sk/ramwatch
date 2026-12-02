package service

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"ramwatch/internal/cgroup"
)

type fixtureReader struct{ usage cgroup.Usage }

func (f fixtureReader) Read() (cgroup.Usage, error) { return f.usage, nil }

type blockingReader struct {
	started chan struct{}
	release chan struct{}
}

func (r blockingReader) Read() (cgroup.Usage, error) {
	r.started <- struct{}{}
	<-r.release
	return cgroup.Usage{Current: 5 << 20, Working: 5 << 20, Limit: 10 << 20}, nil
}

type captureLogger struct {
	mu   sync.Mutex
	pcts []float64
}

func (l *captureLogger) Event(_ string, _ string, pct float64, _ string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.pcts = append(l.pcts, pct)
}

func TestRecommendationRequiresTimeAndMeaningfulLoad(t *testing.T) {
	for _, tc := range []struct {
		pct  float64
		age  time.Duration
		want string
	}{
		{2.6, time.Hour, "over-provisioned"}, {40, 9*time.Minute + 59*time.Second, "insufficient-data"}, {29.9, 10 * time.Minute, "over-provisioned"}, {30, 10 * time.Minute, "right-sized"}, {50, 10 * time.Minute, "right-sized"}, {80, 10 * time.Minute, "right-sized"}, {80.1, 10 * time.Minute, "raise-limit"},
	} {
		if got := recommendation(tc.pct, tc.age, 10*time.Minute); got != tc.want {
			t.Errorf("recommendation(%v, %v) = %q, want %q", tc.pct, tc.age, got, tc.want)
		}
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

func TestWorkLimitsOnlyTwoInflightRequests(t *testing.T) {
	reader := blockingReader{started: make(chan struct{}, 3), release: make(chan struct{})}
	s, err := New(Config{Reader: reader, DataDir: t.TempDir(), EnableWork: true})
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
