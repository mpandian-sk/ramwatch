package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoggerReportsRotationFailureAndRetries(t *testing.T) {
	l, err := newEventLogger(t.TempDir(), 1<<20, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	l.Event("info", "first", 10, "1")
	l.maxBytes = 1
	open := l.openFile
	fail := true
	l.openFile = func(name string, flag int, perm os.FileMode) (*os.File, error) {
		if name == l.path && fail {
			fail = false
			return nil, errors.New("simulated rotation open failure")
		}
		return open(name, flag, perm)
	}
	l.Event("info", "rotation_failed", 20, "2")
	if got := l.WriteErrors(); got != 1 {
		t.Fatalf("write errors=%d, want 1", got)
	}
	if !l.rotationPending {
		t.Fatal("expected rotation to remain pending after open failure")
	}
	l.Event("info", "rotation_retried", 30, "3")
	if l.rotationPending {
		t.Fatal("rotation was not retried")
	}
	contents, err := os.ReadFile(filepath.Join(filepath.Dir(l.path), filepath.Base(l.path)))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(contents), "rotation_retried") {
		t.Fatalf("new log file missing retried event: %s", contents)
	}
}

func TestRequestLogsAreJSONToStdoutAndRotatedFile(t *testing.T) {
	dir := t.TempDir()
	l, err := newEventLogger(dir, 100<<20, 20)
	if err != nil {
		t.Fatal(err)
	}
	var stdout bytes.Buffer
	l.stdout = &stdout
	l.Request("req-123", "192.0.2.42", "GET", "/usage", 503, 12*time.Millisecond, 96.25)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	fileBytes, err := os.ReadFile(filepath.Join(dir, "ramwatch.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(stdout.Bytes(), fileBytes) {
		t.Fatalf("stdout and file differ: %q vs %q", stdout.String(), fileBytes)
	}
	var entry map[string]any
	if err := json.Unmarshal(fileBytes, &entry); err != nil {
		t.Fatal(err)
	}
	for field, want := range map[string]any{"request_id": "req-123", "client_ip": "192.0.2.42", "method": "GET", "path": "/usage", "status": float64(503), "duration_ms": float64(12), "memory_pct": float64(96.25)} {
		if entry[field] != want {
			t.Errorf("%s=%v, want %v", field, entry[field], want)
		}
	}
}

func TestRotationCloseWarningDoesNotCountAsWriteFailure(t *testing.T) {
	l, err := newEventLogger(t.TempDir(), 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	closeFile := l.closeFile
	l.closeFile = func(f *os.File) error {
		_ = closeFile(f)
		return errors.New("simulated close warning after successful rotation")
	}
	l.Event("info", "rotate", 1, "1")
	defer l.Close()
	if got := l.WriteErrors(); got != 0 {
		t.Fatalf("write errors=%d, want 0", got)
	}
	if got := l.CloseErrors(); got != 1 {
		t.Fatalf("close errors=%d, want 1", got)
	}
}
