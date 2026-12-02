package main

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestHealthcheckAddressDerivesListenPort(t *testing.T) {
	got, err := healthcheckAddress("", "0.0.0.0:9091")
	if err != nil {
		t.Fatal(err)
	}
	if got != "http://127.0.0.1:9091/healthz" {
		t.Fatalf("address=%q", got)
	}
	got, err = healthcheckAddress("http://custom:123/ready", ":9091")
	if err != nil || got != "http://custom:123/ready" {
		t.Fatalf("override address=%q, err=%v", got, err)
	}
	if _, err := healthcheckAddress("", "bad-address"); err == nil {
		t.Fatal("expected invalid listen address to fail")
	}
}

func TestShutdownDelayParsing(t *testing.T) {
	if got, err := parseShutdownDelay(""); err != nil || got != 0 {
		t.Fatalf("default delay=%s, err=%v", got, err)
	}
	if got, err := parseShutdownDelay("5s"); err != nil || got != 5*time.Second {
		t.Fatalf("delay=%s, err=%v", got, err)
	}
	for _, value := range []string{"bad", "-1s"} {
		if _, err := parseShutdownDelay(value); err == nil {
			t.Errorf("parseShutdownDelay(%q) succeeded", value)
		}
	}
}

func TestHealthcheckSubcommand(t *testing.T) {
	status := http.StatusOK
	requestedURL := ""
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		requestedURL = r.URL.String()
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader("")), Header: make(http.Header)}, nil
	})}
	t.Setenv("RAMWATCH_HEALTH_URL", "")
	t.Setenv("RAMWATCH_ADDR", ":9191")
	if got := healthcheckWithEnv(client); got != 0 {
		t.Fatalf("healthy subcommand exit=%d", got)
	}
	if requestedURL != "http://127.0.0.1:9191/healthz" {
		t.Fatalf("healthcheck requested %q", requestedURL)
	}
	status = http.StatusServiceUnavailable
	if got := healthcheckWithEnv(client); got != 1 {
		t.Fatalf("unhealthy subcommand exit=%d", got)
	}
}

func TestEnvironmentParsing(t *testing.T) {
	t.Setenv("RAMWATCH_TEST_BOOL", "true")
	if got, err := envBool("RAMWATCH_TEST_BOOL", false); err != nil || !got {
		t.Fatalf("envBool=%v, err=%v", got, err)
	}
	t.Setenv("RAMWATCH_TEST_BOOL", "maybe")
	if _, err := envBool("RAMWATCH_TEST_BOOL", false); err == nil {
		t.Fatal("expected invalid bool to fail")
	}
	t.Setenv("RAMWATCH_TEST_BOOL", "")
	if got, err := envBool("RAMWATCH_TEST_BOOL", true); err != nil || !got {
		t.Fatalf("envBool fallback=%v, err=%v", got, err)
	}

	t.Setenv("RAMWATCH_TEST_UINT", "42")
	if got, err := envUint("RAMWATCH_TEST_UINT", 1); err != nil || got != 42 {
		t.Fatalf("envUint=%d, err=%v", got, err)
	}
	t.Setenv("RAMWATCH_TEST_UINT", "0")
	if _, err := envUint("RAMWATCH_TEST_UINT", 1); err == nil {
		t.Fatal("expected zero uint to fail")
	}
	t.Setenv("RAMWATCH_TEST_UINT", "invalid")
	if _, err := envUint("RAMWATCH_TEST_UINT", 1); err == nil {
		t.Fatal("expected invalid uint to fail")
	}
	t.Setenv("RAMWATCH_TEST_UINT", "")
	if got, err := envUint("RAMWATCH_TEST_UINT", 7); err != nil || got != 7 {
		t.Fatalf("envUint fallback=%d, err=%v", got, err)
	}
	t.Setenv("RAMWATCH_TEST_FLOAT", "2.5")
	if got, err := envFloat("RAMWATCH_TEST_FLOAT", 1); err != nil || got != 2.5 {
		t.Fatalf("envFloat=%v, err=%v", got, err)
	}
	t.Setenv("RAMWATCH_TEST_FLOAT", "NaN")
	if _, err := envFloat("RAMWATCH_TEST_FLOAT", 1); err == nil {
		t.Fatal("expected non-finite float to fail")
	}
	t.Setenv("RAMWATCH_TEST_INT", "8")
	if got, err := envPositiveInt("RAMWATCH_TEST_INT", 1); err != nil || got != 8 {
		t.Fatalf("envPositiveInt=%d, err=%v", got, err)
	}
	t.Setenv("RAMWATCH_TEST_INT", "0")
	if _, err := envPositiveInt("RAMWATCH_TEST_INT", 1); err == nil {
		t.Fatal("expected zero positive int to fail")
	}
}
