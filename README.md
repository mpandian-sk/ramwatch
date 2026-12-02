# ramwatch

A small Go service that reads **its own** cgroup v2 memory and CPU usage and
tells you whether the container it is running in is the right size.

Most "is it right-sized?" answers come from outside the container. This one
comes from inside it, from the same numbers the kernel shows the OOM killer.

## Run it

```sh
make up        # or: docker compose up --build -d
```

That is the only command. It builds the image and starts the container with a
256 MiB memory limit.

## Tell if it is healthy

```sh
docker ps      # shows: Up 6 seconds (healthy)
curl 127.0.0.1:8080/healthz
```

`docker ps` is the quickest answer: the image has a `HEALTHCHECK` that runs
`ramwatch healthcheck` inside the container, so Docker reports `(healthy)`
without you doing anything. `/healthz` returns `{"status":"ok"}`. On
SIGTERM, `/readyz` starts returning 503 while the listener stays open for
`RAMWATCH_SHUTDOWN_DELAY` (default `0s`), then the server drains requests.
This delay is in the app because the distroless image has no `sleep` binary for
a shell-based `preStop` hook.

Stop it with `make down`.

## Endpoints

| Path | What it is for |
|---|---|
| `GET /healthz` | liveness. Always 200 while the process is up |
| `GET /readyz` | readiness. 503 once shutdown starts, so traffic drains first |
| `GET /usage` | working set, limit, percent, peak, CPU, and a sizing verdict |
| `GET /metrics` | Prometheus text format |
| `GET /work?mb=N` | **test only.** Allocates and touches N MiB. Off unless enabled |
| `POST /work/release` | frees what `/work` is holding |

`/usage` looks like this:

```json
{
  "working_set_bytes": 6823936,
  "memory_limit_bytes": 268435456,
  "memory_percent": 2.54,
  "peak_working_set_bytes": 6823936,
  "cpu_limit_cores": 0.5,
  "recommendation": "insufficient-data"
}
```

## The decisions worth knowing about

**Memory means working set, not `memory.current`.** Working set is
`memory.current - inactive_file`, which is what kubelet and cAdvisor use.
`memory.current` includes reclaimable page cache, so alerting on it fires on
containers that are fine.

**A verdict waits for evidence.** `recommendation` stays `insufficient-data`
until the service has been observed for `RAMWATCH_MIN_OBSERVATION` (10m), then
reads off the *peak* working set: under 30% `over-provisioned`, 30–80%
`right-sized`, over 80% `raise-limit`. With no memory limit set at all it
returns `no-limit` rather than guessing.

**It exits rather than get OOM-killed.** Above 95% working set it logs
`protective_memory_exit` and exits with code 2, so `restart: unless-stopped`
brings it back with a clean state. The first real load test exited at 99.97%;
sampling after each 1 MiB allocation chunk moved the observed exit to 95.63%.
A deliberate `docker compose stop` is not a crash and is not restarted — that
is the restart policy doing the right thing.

**Health checks are never rate limited.** There is a per-IP token bucket
(5 req/s, burst 20) returning 429 with `Retry-After`, but `/healthz`,
`/readyz` and `/metrics` are exempt, so a health probe or a Prometheus scrape
cannot be throttled by a flood of other traffic. Note that `/usage` *is*
limited: poll `/metrics` instead if you want it continuously.

**Logs go to stdout and a rotated file** (100 MB × 20). Every request line
carries `request_id`, `client_ip`, `method`, `path`, `status` and `duration_ms`,
and the response carries `X-Request-ID` — supply your own and it is used as-is.

## Configuration

Everything is an environment variable; the defaults work.

| Variable | Default | |
|---|---|---|
| `RAMWATCH_ADDR` | `:8080` | listen address. The healthcheck derives its port from this |
| `RAMWATCH_DATA_DIR` | `/data` | holds `state.json` — peak and start count survive restarts |
| `RAMWATCH_LOG_DIR` | `/logs` | rotated JSON log |
| `RAMWATCH_MIN_OBSERVATION` | `10m` | how long before a sizing verdict is offered |
| `RAMWATCH_RATE_LIMIT` / `_BURST` | `5` / `20` | per-IP token bucket |
| `RAMWATCH_SHUTDOWN_DELAY` | `0s` | readiness withdrawal pause before listener shutdown |
| `RAMWATCH_ENABLE_WORK` | `false` | enables `/work`. `compose.yaml` turns it on for the demo |
| `RAMWATCH_WORK_CAP_PERCENT` | `110` | ceiling for `/work`, as a percentage of the cgroup limit |

## Tests

```sh
make test      # or: go test ./... -race -count=1 -cover
```

The cgroup reader is behind an interface, so tests drive it with fixture files
instead of needing a container.

## Seeing the protective exit for yourself

```sh
make up
for i in $(seq 1 30); do curl -s "127.0.0.1:8080/work?mb=8" >/dev/null; sleep 0.25; done
docker logs ramwatch-ramwatch-1 | grep protective_memory_exit
curl 127.0.0.1:8080/metrics | grep ramwatch_start_count    # it went up: it restarted itself
```

## Kubernetes rolling restart

The kind manifests use two replicas, a 5-second readiness withdrawal delay,
and a 30-second termination grace period. With `kind`, `kubectl`, Docker, and
`hey` installed, run:

```sh
brew install kind hey
make kind-up
make kind-deploy
make rollout-test
```

`make rollout-test` sends 60 seconds of traffic to `/healthz` while restarting
the Deployment, and fails if any response is non-200 or any transport error
occurs. Two consecutive runs against the same image:

| | requests | non-200 | transport errors |
|---|---|---|---|
| run 1 | 392,292 | 0 | **7** (`connection reset by peer`) |
| run 2 | 407,041 | 0 | 0 |

**So it is not reliably lossless, and that is the honest result.** No request
ever got a bad *response* — every reply received was a 200. What is lost is a
handful of connections, around 0.002% of a run, and only sometimes.

Two things came out of chasing it. The server now calls
`SetKeepAlivesEnabled(false)` before the drain, so replies carry
`Connection: close` and clients retire connections instead of writing onto one
that `Shutdown` is about to close. That is a real fix and it belongs there, but
it did not make the resets go away, so it was not the whole cause. The
remaining suspect is the path rather than the app: a client connection reaching
a pod through a NodePort is pinned to that pod by conntrack, and when the pod
goes away the kernel resets it no matter how gracefully the process exited. An
application cannot drain a connection the kernel has already bound elsewhere;
an ingress or load balancer that drains its own backends can, and clients that
retry an idempotent GET would not notice either way. **That is a hypothesis
with evidence for it, not something this repository has isolated** — running
the same load against the ClusterIP from inside the cluster would settle it.

The second thing is worse than the resets. The first version of this script
read the error count from the last field of hey's error lines, which is the
word `peer`, so it reported `transport_errors=0` for a run that really dropped
six. The check could not fail. It now reads the count from the bracketed first
field, verified against the captured output of that failing run — and run 1
above is the gate correctly failing, with `make` exiting 1.

The kind node publishes host port 8080, which is the port compose uses, so the
two cannot run at once — `make kind-up` stops the compose stack first. The load
is aimed at `/healthz` deliberately: it is exempt from rate limiting, so a
429 can never be mistaken for a dropped request.

## What I would change next

The sizing verdict is the weakest part. It uses an all-time peak held in a
file, so one burst marks a container `raise-limit` forever. A rolling
high-water mark over a window — say the 99th percentile of the last 24 hours —
would survive a single spike and still catch a real trend. That is the change
I would make first.

After that: Prometheus, Grafana and alerting on
`changes(ramwatch_start_count[10m]) > 0`, which catches the restart loop this
service is designed to make visible.

## Layout

```
cmd/ramwatch      wiring: flags, signals, the JSON logger, healthcheck subcommand
internal/cgroup   reads cgroup v2 files, behind a Reader interface
internal/service  HTTP handlers, rate limiting, persisted state, sizing logic
deploy/kind       one-node kind cluster and host port mapping
deploy/k8s        two-replica rollout, probes, resources and Services
deploy/prometheus alert rules; see docs/RUNBOOK.md for response steps
docs/SPEC.md      the design decisions this was built against
NOTES.md          what real-container testing found, and what changed because of it
```

`NOTES.md` is the honest part: every item there is something that passed unit
tests and still failed when run in a real container.
