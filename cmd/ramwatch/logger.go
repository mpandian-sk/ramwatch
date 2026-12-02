package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type eventLogger struct {
	mu              sync.Mutex
	file            *os.File
	path            string
	maxBytes        int64
	maxFiles        int
	bytes           int64
	writeErrors     uint64
	closeErrors     uint64
	rotationPending bool
	openFile        func(string, int, os.FileMode) (*os.File, error)
	closeFile       func(*os.File) error
	stdout          io.Writer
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
	return &eventLogger{file: f, path: path, maxBytes: maxBytes, maxFiles: maxFiles, bytes: size, openFile: os.OpenFile, closeFile: func(f *os.File) error { return f.Close() }, stdout: os.Stdout}, nil
}

func (l *eventLogger) Event(level, event string, memoryPct float64, requestID string) {
	l.writeEntry(map[string]any{"time": time.Now().UTC().Format(time.RFC3339Nano), "level": level, "event": event, "memory_pct": memoryPct, "request_id": requestID})
}

func (l *eventLogger) Request(requestID, ip, method, path string, status int, duration time.Duration, memoryPct float64) {
	l.writeEntry(map[string]any{"time": time.Now().UTC().Format(time.RFC3339Nano), "level": "info", "event": "http_request", "memory_pct": memoryPct, "request_id": requestID, "client_ip": ip, "method": method, "path": path, "status": status, "duration_ms": float64(duration) / float64(time.Millisecond)})
}

func (l *eventLogger) writeEntry(entry map[string]any) {
	b, _ := json.Marshal(entry)
	b = append(b, '\n')
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, err := l.stdout.Write(b); err != nil {
		l.reportError("stdout write", err)
	}
	if l.rotationPending {
		if err := l.retryRotation(); err != nil {
			l.reportError("retry rotation", err)
		}
	} else if l.bytes+int64(len(b)) > l.maxBytes {
		if err := l.rotate(); err != nil {
			l.reportError("rotate", err)
		}
	}
	n, err := l.file.Write(b)
	l.bytes += int64(n)
	if err != nil {
		l.reportError("file write", err)
	}
}

func (l *eventLogger) rotate() error {
	oldest := l.path + fmt.Sprintf(".%d", l.maxFiles)
	if err := os.Remove(oldest); err != nil && !os.IsNotExist(err) {
		return err
	}
	for i := l.maxFiles - 1; i >= 1; i-- {
		old := l.path + fmt.Sprintf(".%d", i)
		if _, err := os.Stat(old); err == nil {
			if err := os.Rename(old, l.path+fmt.Sprintf(".%d", i+1)); err != nil {
				return err
			}
		} else if !os.IsNotExist(err) {
			return err
		}
	}
	if _, err := os.Stat(l.path); err == nil {
		if err := os.Rename(l.path, l.path+".1"); err != nil {
			return err
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	f, err := l.openFile(l.path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0640)
	if err != nil {
		l.rotationPending = true
		return err
	}
	oldFile := l.file
	l.file, l.bytes, l.rotationPending = f, 0, false
	if err := l.closeFile(oldFile); err != nil {
		l.reportCloseError("close rotated file", err)
	}
	return nil
}

func (l *eventLogger) retryRotation() error {
	f, err := l.openFile(l.path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0640)
	if err != nil {
		return err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return err
	}
	oldFile := l.file
	l.file, l.bytes, l.rotationPending = f, info.Size(), false
	if err := l.closeFile(oldFile); err != nil {
		l.reportCloseError("close file after retry", err)
	}
	return nil
}

func (l *eventLogger) reportError(operation string, err error) {
	l.writeErrors++
	_, _ = fmt.Fprintf(os.Stderr, "ramwatch log %s error: %v\n", operation, err)
}

func (l *eventLogger) reportCloseError(operation string, err error) {
	l.closeErrors++
	_, _ = fmt.Fprintf(os.Stderr, "ramwatch log warning: %s: %v\n", operation, err)
}

func (l *eventLogger) WriteErrors() uint64 { l.mu.Lock(); defer l.mu.Unlock(); return l.writeErrors }

func (l *eventLogger) CloseErrors() uint64 { l.mu.Lock(); defer l.mu.Unlock(); return l.closeErrors }

func (l *eventLogger) Close() error { l.mu.Lock(); defer l.mu.Unlock(); return l.file.Close() }
