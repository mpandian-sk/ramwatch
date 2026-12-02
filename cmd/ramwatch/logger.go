package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type eventLogger struct {
	mu       sync.Mutex
	file     *os.File
	path     string
	maxBytes int64
	maxFiles int
	bytes    int64
}

func newEventLogger(dir string, maxBytes int64, maxFiles int) (*eventLogger, error) {
	if err := os.MkdirAll(dir, 0750); err != nil {
		return nil, fmt.Errorf("create log directory: %w", err)
	}
	path := filepath.Join(dir, "ramwatch.jsonl")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0640)
	if err != nil {
		return nil, fmt.Errorf("open log file: %w", err)
	}
	info, _ := f.Stat()
	var size int64
	if info != nil {
		size = info.Size()
	}
	return &eventLogger{file: f, path: path, maxBytes: maxBytes, maxFiles: maxFiles, bytes: size}, nil
}

func (l *eventLogger) Event(level, event string, memoryPct float64, requestID string) {
	entry := map[string]any{"time": time.Now().UTC().Format(time.RFC3339Nano), "level": level, "event": event, "memory_pct": memoryPct, "request_id": requestID}
	b, _ := json.Marshal(entry)
	b = append(b, '\n')
	l.mu.Lock()
	defer l.mu.Unlock()
	_, _ = os.Stdout.Write(b)
	if l.bytes+int64(len(b)) > l.maxBytes {
		_ = l.rotate()
	}
	n, _ := l.file.Write(b)
	l.bytes += int64(n)
}

func (l *eventLogger) rotate() error {
	_ = l.file.Close()
	_ = os.Remove(l.path + fmt.Sprintf(".%d", l.maxFiles))
	for i := l.maxFiles - 1; i >= 1; i-- {
		old := l.path + fmt.Sprintf(".%d", i)
		if _, err := os.Stat(old); err == nil {
			_ = os.Rename(old, l.path+fmt.Sprintf(".%d", i+1))
		}
	}
	if _, err := os.Stat(l.path); err == nil {
		_ = os.Rename(l.path, l.path+".1")
	}
	f, err := os.OpenFile(l.path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0640)
	if err != nil {
		return err
	}
	l.file, l.bytes = f, 0
	return nil
}

func (l *eventLogger) Close() error { l.mu.Lock(); defer l.mu.Unlock(); return l.file.Close() }
