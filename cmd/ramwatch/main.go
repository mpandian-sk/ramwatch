package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math"
	"net"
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
	return healthcheckWithEnv(&http.Client{Timeout: 2 * time.Second})
}

func healthcheckWithEnv(client *http.Client) int {
	address, err := healthcheckAddress(os.Getenv("RAMWATCH_HEALTH_URL"), env("RAMWATCH_ADDR", ":8080"))
	if err != nil {
		return 1
	}
	return healthcheckWithClient(client, address)
}

func healthcheckWithClient(client *http.Client, address string) int {
	resp, err := client.Get(address)
	if err != nil {
		return 1
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 1
	}
	return 0
}

func healthcheckAddress(override, listenAddr string) (string, error) {
	if override != "" {
		return override, nil
	}
	_, port, err := net.SplitHostPort(listenAddr)
	if err != nil || port == "" {
		return "", fmt.Errorf("RAMWATCH_ADDR must include a port for healthcheck: %q", listenAddr)
	}
	return "http://" + net.JoinHostPort("127.0.0.1", port) + "/healthz", nil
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
	rateLimit, err := envFloat("RAMWATCH_RATE_LIMIT", 5)
	if err != nil {
		return err
	}
	rateBurst, err := envPositiveInt("RAMWATCH_RATE_BURST", 20)
	if err != nil {
		return err
	}
	shutdownDelay, err := parseShutdownDelay(os.Getenv("RAMWATCH_SHUTDOWN_DELAY"))
	if err != nil {
		return err
	}
	s, err := service.New(service.Config{Reader: reader, DataDir: env("RAMWATCH_DATA_DIR", "/data"), Logger: logger, Exit: exitAfterRequestLog, EnableWork: enableWork, WorkCapPercent: workCapPercent, MinimumObservation: minimumObservation, RateLimitRate: rateLimit, RateLimitBurst: rateBurst})
	if err != nil {
		return err
	}
	addr := env("RAMWATCH_ADDR", ":8080")
	httpServer := &http.Server{Addr: addr, Handler: s.Handler(), ReadHeaderTimeout: 5 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go s.Monitor(ctx, time.Second)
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
		// Shutdown closes idle keep-alive connections the moment it runs, and a
		// client that writes a request onto one in that instant gets a reset
		// rather than a response. Measured during a kind rolling restart: 6
		// resets in 407,733 requests. The delay below fixes endpoint
		// propagation, not connection reuse, so retire the connections first --
		// this makes every reply carry `Connection: close`, so clients stop
		// reusing them during the drain and Shutdown finds nothing idle to cut.
		httpServer.SetKeepAlivesEnabled(false)
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
		defer cancel()
		timer := time.NewTimer(shutdownDelay)
		select {
		case <-timer.C:
		case <-shutdownCtx.Done():
			timer.Stop()
			return fmt.Errorf("shutdown delay exceeded grace period: %w", shutdownCtx.Err())
		}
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

func parseShutdownDelay(value string) (time.Duration, error) {
	if value == "" {
		return 0, nil
	}
	delay, err := time.ParseDuration(value)
	if err != nil || delay < 0 {
		return 0, fmt.Errorf("RAMWATCH_SHUTDOWN_DELAY must be a non-negative duration")
	}
	return delay, nil
}

func exitAfterRequestLog(code int) {
	// Let the flushed response return through request logging before terminating the process.
	time.AfterFunc(50*time.Millisecond, func() { os.Exit(code) })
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

func envFloat(key string, fallback float64) (float64, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	n, err := strconv.ParseFloat(v, 64)
	if err != nil || n <= 0 || math.IsNaN(n) || math.IsInf(n, 0) {
		return 0, fmt.Errorf("%s must be a positive finite number", key)
	}
	return n, nil
}

func envPositiveInt(key string, fallback int) (int, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer", key)
	}
	return n, nil
}
