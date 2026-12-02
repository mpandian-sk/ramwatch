#!/usr/bin/env bash
set -euo pipefail

if ! command -v hey >/dev/null; then
	printf '%s\n' "hey is required; install it before running make rollout-test" >&2
	exit 1
fi
if ! command -v kubectl >/dev/null; then
	printf '%s\n' "kubectl is required; install it before running make rollout-test" >&2
	exit 1
fi

url="${ROLLOUT_TEST_URL:-http://127.0.0.1:8080/healthz}"
output="$(mktemp)"
load_pid=""
cleanup() {
	if [[ -n "$load_pid" ]]; then
		kill "$load_pid" 2>/dev/null || true
		wait "$load_pid" 2>/dev/null || true
	fi
	rm -f "$output"
}
trap cleanup EXIT

hey -z 60s -c 10 "$url" >"$output" 2>&1 &
load_pid=$!
sleep 5
kubectl rollout restart deployment/ramwatch
if ! wait "$load_pid"; then
	cat "$output"
	exit 1
fi
load_pid=""
kubectl rollout status deployment/ramwatch --timeout=120s
cat "$output"

read -r requests non_200 transport_errors < <(awk '
/Status code distribution:/ { in_status=1; next }
/Error distribution:/ { in_errors=1; in_status=0; next }
in_status && /^[[:space:]]*\[[0-9][0-9][0-9]\]/ {
  code=$1; gsub(/[\[\]]/, "", code); count=$2; total+=count;
  if (code != "200") bad+=count;
}
# hey prints an error line as `  [6]<tab>Get "...": ... connection reset by peer`.
# The count is the FIRST field, in brackets. Reading $NF took the last word of
# the message instead -- "peer", which is 0 as a number -- so this reported
# transport_errors=0 against a run that really dropped six requests, and the
# check below could never fail. Verified against the captured output of that run.
in_errors && /^[[:space:]]*\[[0-9]+\]/ {
  count=$1; gsub(/[\[\]]/, "", count);
  errors += count+0;
}
END { print total+0, bad+0, errors+0 }
' "$output")
printf 'requests=%s non_200=%s transport_errors=%s\n' "$requests" "$non_200" "$transport_errors"
if [[ "$requests" -eq 0 || "$non_200" -ne 0 || "$transport_errors" -ne 0 ]]; then
	exit 1
fi
