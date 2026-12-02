// Package cgroup reads the cgroup v2 files used by ramwatch.
package cgroup

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Usage is a point-in-time view of the cgroup's memory and CPU usage.
type Usage struct {
	Current, Working, Limit, CPUUsec uint64
	CPULimitCores, CPUPercent        float64
}

// Reader isolates cgroup access so service tests can use fixture directories.
type Reader interface{ Read() (Usage, error) }

// CPUSampler advances the cumulative CPU baseline and computes one interval sample.
// The service monitor is the sole caller; API reads only return the cached percentage.
type CPUSampler interface{ SampleCPU() (Usage, error) }

type FileReader struct {
	Dir         string
	mu          sync.Mutex
	lastCPUUsec uint64
	lastCPUTime time.Time
	cpuPercent  float64
}

func New(dir string) *FileReader { return &FileReader{Dir: dir} }

func (r *FileReader) Read() (Usage, error) {
	return r.read(false)
}

func (r *FileReader) SampleCPU() (Usage, error) {
	return r.read(true)
}

func (r *FileReader) read(sampleCPU bool) (Usage, error) {
	read := func(name string) ([]byte, error) { return os.ReadFile(filepath.Join(r.Dir, name)) }
	current, err := readUint(r.Dir, "memory.current")
	if err != nil {
		return Usage{}, fmt.Errorf("read memory.current: %w", err)
	}
	limit, err := readUint(r.Dir, "memory.max")
	if err != nil {
		return Usage{}, fmt.Errorf("read memory.max: %w", err)
	}
	stat, err := read("memory.stat")
	if err != nil {
		return Usage{}, fmt.Errorf("read memory.stat: %w", err)
	}
	inactive := valueFor(string(stat), "inactive_file")
	working := uint64(0)
	if current > inactive {
		working = current - inactive
	}
	cpuStat, err := read("cpu.stat")
	if err != nil {
		return Usage{}, fmt.Errorf("read cpu.stat: %w", err)
	}
	usage := valueFor(string(cpuStat), "usage_usec")
	cpuMax, err := read("cpu.max")
	if err != nil {
		return Usage{}, fmt.Errorf("read cpu.max: %w", err)
	}
	fields := strings.Fields(string(cpuMax))
	var cpus float64
	if len(fields) == 2 && fields[0] != "max" {
		quota, e1 := strconv.ParseFloat(fields[0], 64)
		period, e2 := strconv.ParseFloat(fields[1], 64)
		if e1 == nil && e2 == nil && period > 0 {
			cpus = quota / period
		}
	}
	r.mu.Lock()
	if sampleCPU {
		now := time.Now()
		if !r.lastCPUTime.IsZero() && now.After(r.lastCPUTime) && usage >= r.lastCPUUsec {
			elapsed := float64(now.Sub(r.lastCPUTime).Microseconds())
			if elapsed > 0 {
				cores := cpus
				if cores == 0 {
					cores = 1
				}
				r.cpuPercent = float64(usage-r.lastCPUUsec) / elapsed / cores * 100
			}
		}
		r.lastCPUUsec, r.lastCPUTime = usage, now
	}
	percent := r.cpuPercent
	r.mu.Unlock()
	return Usage{Current: current, Working: working, Limit: limit, CPUUsec: usage, CPULimitCores: cpus, CPUPercent: percent}, nil
}

func readUint(dir, name string) (uint64, error) {
	b, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		return 0, err
	}
	v := strings.TrimSpace(string(b))
	if v == "max" {
		return 0, nil
	}
	return strconv.ParseUint(v, 10, 64)
}

func valueFor(contents, key string) uint64 {
	for _, line := range strings.Split(contents, "\n") {
		f := strings.Fields(line)
		if len(f) == 2 && f[0] == key {
			n, _ := strconv.ParseUint(f[1], 10, 64)
			return n
		}
	}
	return 0
}
