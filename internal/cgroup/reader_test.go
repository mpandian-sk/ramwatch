package cgroup

import (
	"os"
	"path/filepath"
	"testing"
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

func TestReaderReportsMissingFixture(t *testing.T) {
	if _, err := New(t.TempDir()).Read(); err == nil {
		t.Fatal("expected missing cgroup files to fail")
	}
}
