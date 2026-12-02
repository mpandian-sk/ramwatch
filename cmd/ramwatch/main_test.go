package main

import (
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestHealth(t *testing.T) {
	s := &server{}
	r := httptest.NewRecorder()
	s.health(r, httptest.NewRequest("GET", "/healthz", nil))
	if r.Code != 200 || !strings.Contains(r.Body.String(), `"status":"ok"`) {
		t.Fatalf("unexpected health response: %d %s", r.Code, r.Body.String())
	}
}

func TestUsageUsesWorkingSetAndPersistsPeak(t *testing.T) {
	dir := t.TempDir()
	write := func(name, contents string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("memory.current", "1000\n")
	write("memory.max", "2000\n")
	write("memory.stat", "inactive_file 300\n")
	write("cpu.stat", "usage_usec 42\n")
	write("cpu.max", "50000 100000\n")
	data := filepath.Join(t.TempDir(), "data")
	logger, err := newEventLogger(filepath.Join(t.TempDir(), "logs"), 1024, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer logger.Close()
	s := &server{cgroupDir: dir, dataDir: data, logger: logger}
	if err := os.MkdirAll(data, 0750); err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRecorder()
	s.usage(r, httptest.NewRequest("GET", "/usage", nil))
	if r.Code != 200 {
		t.Fatalf("usage status = %d, body=%s", r.Code, r.Body.String())
	}
	var got usageSnapshot
	if err := json.Unmarshal(r.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.WorkingSetBytes != 700 || got.MemoryPercent != 35 || got.PeakWorkingSet != 700 {
		t.Fatalf("unexpected usage: %+v", got)
	}
	var persisted persistedState
	b, err := os.ReadFile(filepath.Join(data, "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, &persisted); err != nil {
		t.Fatal(err)
	}
	if persisted.PeakWorkingSet != 700 {
		t.Fatalf("persisted peak = %d", persisted.PeakWorkingSet)
	}
}

func TestRecommendation(t *testing.T) {
	for _, tc := range []struct {
		pct  float64
		want string
	}{{0, "right-sized"}, {30, "over-provisioned"}, {60, "right-sized"}, {90, "raise limit"}} {
		if got := recommendation(tc.pct); got != tc.want {
			t.Errorf("recommendation(%v) = %q; want %q", tc.pct, got, tc.want)
		}
	}
}

func TestWorkAllocateAndRelease(t *testing.T) {
	logger, err := newEventLogger(filepath.Join(t.TempDir(), "logs"), 1024, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer logger.Close()
	s := &server{logger: logger}
	allocated := httptest.NewRecorder()
	s.allocate(allocated, httptest.NewRequest("GET", "/work?mb=1", nil))
	if allocated.Code != 200 || len(s.work) != 1 || len(s.work[0]) != 1<<20 {
		t.Fatalf("allocation failed: status=%d allocations=%d", allocated.Code, len(s.work))
	}
	released := httptest.NewRecorder()
	s.release(released, httptest.NewRequest("POST", "/work/release", nil))
	if released.Code != 200 || len(s.work) != 0 {
		t.Fatalf("release failed: status=%d allocations=%d", released.Code, len(s.work))
	}
}
