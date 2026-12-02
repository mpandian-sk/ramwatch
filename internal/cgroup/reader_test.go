package cgroup

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestReaderFixtureWorkingSetAndCPUQuota(t *testing.T) {
	dir := t.TempDir()
	fixtures := map[string]string{"memory.current": "1000\n", "memory.max": "2000\n", "memory.stat": "anon 700\ninactive_file 300\n", "cpu.stat": "usage_usec 42\n", "cpu.max": "50000 100000\n"}
	for name, value := range fixtures {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
	}
	u, err := New(dir).Read()
	if err != nil {
		t.Fatal(err)
	}
	if u.Current != 1000 || u.Working != 700 || u.Limit != 2000 || u.CPUUsec != 42 || u.CPULimitCores != 0.5 {
		t.Fatalf("unexpected usage: %+v", u)
	}
}

func TestReadDoesNotAdvanceCPUPercentBaseline(t *testing.T) {
	dir := t.TempDir()
	fixtures := map[string]string{"memory.current": "1000\n", "memory.max": "2000\n", "memory.stat": "inactive_file 100\n", "cpu.stat": "usage_usec 0\n", "cpu.max": "50000 100000\n"}
	for name, value := range fixtures {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
	}
	r := New(dir)
	if _, err := r.SampleCPU(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "cpu.stat"), []byte("usage_usec 1000000\n"), 0600); err != nil {
		t.Fatal(err)
	}
	time.Sleep(60 * time.Millisecond)
	sampled, err := r.SampleCPU()
	if err != nil {
		t.Fatal(err)
	}
	if sampled.CPUPercent <= 0 {
		t.Fatalf("sampled CPU percent=%v, want positive", sampled.CPUPercent)
	}
	for i := 0; i < 5; i++ {
		got, err := r.Read()
		if err != nil {
			t.Fatal(err)
		}
		if got.CPUPercent != sampled.CPUPercent {
			t.Fatalf("read %d changed cached cpu percent: %v != %v", i, got.CPUPercent, sampled.CPUPercent)
		}
	}
}

func TestReaderReportsMissingFixture(t *testing.T) {
	if _, err := New(t.TempDir()).Read(); err == nil {
		t.Fatal("expected missing cgroup files to fail")
	}
}
