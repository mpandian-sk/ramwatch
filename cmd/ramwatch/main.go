package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"strconv"
	"syscall"
	"time"

	"ramwatch/internal/cgroup"
	"ramwatch/internal/service"
)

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
	client := http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(env("RAMWATCH_HEALTH_URL", "http://127.0.0.1:8080/healthz"))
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
	reader := cgroup.New(cgroupDir)
	if u, err := reader.Read(); err == nil && u.Limit > 0 {
		debug.SetMemoryLimit(int64(u.Limit * 85 / 100))
	}
	logger, err := newEventLogger(env("RAMWATCH_LOG_DIR", "/logs"), 100<<20, 20)
	if err != nil {
		return err
	}
	defer logger.Close()
	enableWork, err := envBool("RAMWATCH_ENABLE_WORK", false)
	if err != nil {
		return err
	}
	workCapPercent, err := envUint("RAMWATCH_WORK_CAP_PERCENT", 110)
	if err != nil {
		return err
	}
	minimumObservation, err := time.ParseDuration(env("RAMWATCH_MIN_OBSERVATION", "10m"))
	if err != nil || minimumObservation <= 0 {
		return fmt.Errorf("RAMWATCH_MIN_OBSERVATION must be a positive duration")
	}
	s, err := service.New(service.Config{Reader: reader, DataDir: env("RAMWATCH_DATA_DIR", "/data"), Logger: logger, Exit: os.Exit, EnableWork: enableWork, WorkCapPercent: workCapPercent, MinimumObservation: minimumObservation})
	if err != nil {
		return err
	}
	addr := env("RAMWATCH_ADDR", ":8080")
	httpServer := &http.Server{Addr: addr, Handler: s.Handler(), ReadHeaderTimeout: 5 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go s.Monitor(ctx, 250*time.Millisecond)
	done := make(chan error, 1)
	go func() { done <- httpServer.ListenAndServe() }()
	logger.Event("info", "server_start", currentMemoryPercent(reader), "")
	select {
	case err := <-done:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		s.BeginShutdown()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := httpServer.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("graceful shutdown: %w", err)
		}
		err := <-done
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		logger.Event("info", "server_stop", currentMemoryPercent(reader), "")
		return nil
	}
}

func currentMemoryPercent(reader cgroup.Reader) float64 {
	u, err := reader.Read()
	if err != nil || u.Limit == 0 {
		return 0
	}
	return float64(u.Working) * 100 / float64(u.Limit)
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envBool(key string, fallback bool) (bool, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return false, fmt.Errorf("%s must be true or false: %w", key, err)
	}
	return b, nil
}

func envUint(key string, fallback uint64) (uint64, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	n, err := strconv.ParseUint(v, 10, 64)
	if err != nil || n == 0 {
		return 0, fmt.Errorf("%s must be a positive integer", key)
	}
	return n, nil
}
