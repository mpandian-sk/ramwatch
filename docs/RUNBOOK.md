# Ramwatch runbook

This runbook covers the Prometheus rules in `deploy/prometheus/alerts.yml`.
The Kubernetes examples use the `ramwatch` namespace by default; replace it if
you deploy elsewhere.

## MemoryCritical

**Meaning:** Working set has stayed above 90% of a finite cgroup memory limit
for two minutes. Ramwatch exits above 95%, so this alert is the last time to
inspect the process before its protective restart.

**Verify:** Check the alert's `instance`/pod, then inspect the current usage,
peak, and recent request/allocation logs:

```sh
kubectl get pods -l app=ramwatch -o wide
kubectl logs -l app=ramwatch --all-containers --since=10m
curl -s http://127.0.0.1:8080/usage
curl -s http://127.0.0.1:8080/metrics | grep ramwatch_memory_
```

Confirm `ramwatch_memory_limit_no_limit` is 0; unlimited cgroups are excluded
from the ratio alert. Look for repeated `/work` allocations, a changing
working-set peak, and protective-exit events.

**Act:** Stop or release the workload that is consuming memory. If normal
service demand has outgrown the limit, raise the workload limit with headroom
and review the Go memory limit. Do not respond by merely disabling the alert.

**Resolved when:** The working-set ratio remains below 75% for five minutes
and no protective exit occurs during that period.

## Restarting

**Meaning:** `ramwatch_start_count` changed during the last ten minutes. This
can indicate a protective exit or another process crash.

**Verify:** Check the current pod and its previous container logs before they
are rotated away:

```sh
kubectl get pods -l app=ramwatch
kubectl describe pod -l app=ramwatch
kubectl logs -l app=ramwatch --all-containers --previous
kubectl logs -l app=ramwatch --all-containers --since=10m
```

Look for `protective_memory_exit`, `OOMKilled`, exit code 2, and changes in
`ramwatch_start_count`. Each pod uses an `emptyDir`, which survives a container
restart in that pod but starts fresh when Kubernetes replaces the pod. Use
`kube_pod_container_status_restarts_total` to alert on container restarts and
pod replacement events across Kubernetes.

**Act:** Fix the workload or limit that caused the restart. If the container
was restarted for an expected rollout, confirm the Deployment completed and
both replicas are ready.

**Resolved when:** Restart counts stay unchanged for ten minutes and all
desired replicas are Ready.

## RateLimiting

**Meaning:** The service rejected more than one request per second on average
over five minutes. Each rejection increments `ramwatch_rate_limited_total` and
includes a `Retry-After` header.

**Verify:** Inspect the rate-limited counter and request logs for client IP,
path, status, and request ID. Health checks and `/metrics` are exempt.

```sh
curl -s http://127.0.0.1:8080/metrics | grep ramwatch_rate_limited_total
kubectl logs -l app=ramwatch --all-containers --since=10m | grep '"status":429'
```

**Act:** Identify whether one client is misconfigured or traffic is
unexpected. Ask the client to back off according to `Retry-After`. Raise
`RAMWATCH_RATE_LIMIT` or `RAMWATCH_RATE_BURST` only when the traffic is
expected and the service can handle it.

**Resolved when:** The five-minute rejection rate is at or below one per
second and the expected clients succeed without sustained 429 responses.

## ServiceDown

**Meaning:** Prometheus reports `up == 0` or the `up{job="ramwatch"}` series is
absent. The alert expression handles both a failed scrape and a missing target.
If the memory ratio has no samples, that is NoData, not proof of low memory;
check this alert and Prometheus target discovery separately.

**Verify:**

```sh
kubectl get pods -l app=ramwatch -o wide
kubectl get services
kubectl get endpointslices -l kubernetes.io/service-name=ramwatch
kubectl describe deployment ramwatch
kubectl logs -l app=ramwatch --all-containers --since=10m
kubectl get events --sort-by=.lastTimestamp
```

Check readiness, liveness, image pull errors, recent rollouts, and the
Prometheus target's last scrape error. If Kubernetes reports no ready
endpoints, inspect `/readyz` and the shutdown delay configuration.

**Act:** Restore at least one Ready replica. Fix the failing probe, image,
resource limit, or configuration. If all targets disappeared, repair the
Service selector or Prometheus discovery labels.

**Resolved when:** Prometheus has a successful `up == 1` sample and the
Deployment has all desired replicas Ready for at least two scrape intervals.

## MemoryTelemetryMissing

**Meaning:** Prometheus can scrape the target (`up == 1`), but the
working-set metric is absent. The memory ratio cannot be evaluated; treat it as
NoData, never as zero usage.

**Verify:** Check `/metrics`, the target's last scrape result, and whether the
running image exposes `ramwatch_memory_working_set_bytes`.

**Act:** Restore the expected metrics endpoint or fix the scrape job's labels
and relabeling. If the target itself is absent or down, use `ServiceDown`.

**Resolved when:** The working-set series is present for that target for two
consecutive scrapes.

## Rolling restart check

Run `make rollout-test` after installing kind and hey. It sends 60 seconds of
health traffic while restarting the Deployment and prints the measured request
count, non-200 responses, and transport errors. The check fails if any request
does not return 200 or has a transport error. No result is recorded here until
the test has been run against a local cluster.
