.PHONY: up down test kind-up kind-load kind-deploy rollout-test

up:
	docker compose up --build -d

down:
	docker compose down

test:
	go test ./...

# The kind node publishes hostPort 8080, the same port compose binds. Docker
# refuses the second bind, so `make up` followed by `make rollout-test` fails
# at cluster creation unless the compose stack is stopped first.
kind-up:
	@command -v kind >/dev/null || { echo "kind is required for this target"; exit 1; }
	@docker compose down >/dev/null 2>&1 || true
	@kind get clusters | grep -qx ramwatch || kind create cluster --config deploy/kind/cluster.yaml

kind-load: kind-up
	docker build -t ramwatch:local .
	kind load docker-image ramwatch:local --name ramwatch

kind-deploy: kind-load
	kubectl apply -f deploy/k8s
	kubectl rollout status deployment/ramwatch --timeout=180s

rollout-test: kind-deploy
	./scripts/rollout-test.sh
