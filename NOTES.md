# Notes from testing

## Four things I would bring up in an interview

- I use the cgroup working set (`memory.current - inactive_file`) for usage and recommendations. Counting page cache as active memory would have produced false pressure signals.
- An unlimited cgroup now reports `no-limit`; it no longer gets a confident but wrong sizing recommendation.
- Unit tests passed while real load exposed a protective-exit gap: a 25 MiB allocation jumped from the threshold to 99.97%. Sampling each 1 MiB chunk brought the observed exit down to 95.63%. I also persist the peak before exiting so the restart keeps the evidence.
- The healthcheck originally assumed port 8080. It now derives the loopback port from `RAMWATCH_ADDR`, avoiding a healthy service being marked unhealthy after a port change.

## Other fixes from the same review cycle

I added per-IP token-bucket limits with health and metrics exemptions, `Retry-After`, and a Prometheus rejection counter. HTTP request logs now include request ID, method, path, status, duration and memory percentage, and go to JSON stdout and the rotated file. `X-Request-ID` is returned to callers.

The work endpoint checks projected memory before allocating and samples after each 1 MiB touch. Peak state changes stay in memory during that loop; state snapshots are written outside the state lock at request end, before protective exit, and by the monitor at five-second intervals when dirty. Only the monitor advances the CPU sampling baseline; API reads report its last sample.

For Kubernetes, readiness turns false before a configurable listener delay (5s in the kind Deployment, 0s by default), with a 30s termination grace period. Per-pod `emptyDir` state survives container restarts but resets when Kubernetes replaces a pod; use Kubernetes restart metrics for pod-level restart alerts.

Rotation/write failures and close warnings use separate counters. Verification: `go vet ./...` and `go test -race -count=1 -cover ./...` pass. Docker was verified separately by the user; I did not run it here.
