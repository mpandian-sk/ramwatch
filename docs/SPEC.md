# ramwatch spec

Project: "ramwatch", a tiny Go service that reads its own cgroup v2
memory/CPU usage and limit, and reports whether its container is right-sized.
This folder is the repo. Build in layers; each layer must work on its own.

Endpoints: /healthz, /readyz, /usage (working set, limit, %, peak,
recommendation), /metrics (Prometheus), /work?mb=N and /work/release.

## Design decisions (agreed)
- Memory = working set = memory.current - inactive_file (from memory.stat),
  like kubelet/cAdvisor. Use it for %, peak, alerts and recommendation.
- CPU from cpu.stat deltas over a sampling interval; quota from cpu.max.
- cgroup reader behind an interface so tests use fixture files.
- Set GOMEMLIMIT to ~85% of the container limit.
- /work?mb=N holds references and touches every page so memory is really
  committed; cap request size and concurrency. /work/release frees it.
- Persist peak and start count atomically in a volume; expose start count as
  a gauge (later alert: changes()[10m] > 0).
- Graceful SIGTERM shutdown: fail readiness, drain, exit 0. Protective exit
  above 95% memory uses a nonzero exit code so the restart policy recovers it
  (compose does not restart unhealthy containers).
- Multi-stage Dockerfile, distroless nonroot (65532). Create /data and /logs
  in the image owned by 65532 so empty named volumes inherit that ownership.
  HEALTHCHECK via a `ramwatch healthcheck` subcommand (no shell or curl).
- compose: restart unless-stopped, mem_limit 256m, cpus 0.5, read_only,
  cap_drop ALL, no-new-privileges, published ports on 127.0.0.1 only.

## Layers
1. Service, cgroup reader, usage/recommendation logic, healthcheck subcommand,
   tests, Dockerfile, compose.yaml, Makefile (up, down, test), .gitignore.
2. Per-IP token-bucket rate limiting returning 429 (exempt /healthz, /readyz,
   /metrics).
3. JSON logs to stdout and a rotated file (100MB x 20) plus Docker json-file
   max-size/max-file.
4. Prometheus, Grafana (provisioned dashboard), Alertmanager -> Mailpit, all
   with pinned versions. Alerts: MemoryWarning >75%/5m, MemoryCritical >90%/2m,
   ContainerRestarted, HighRateLimiting, ServiceDown.
5. loadtest, chaos, verify scripts and make targets.
6. kind setup and zero-downtime rollout test.
Docs: README (30-second quickstart), RUNBOOK, SLO. CI: GitHub Actions.

## Layer 1 done when
`make test`, `make up`, `curl 127.0.0.1:8080/healthz` and
`curl 127.0.0.1:8080/usage` work, and `docker ps` shows (healthy).
