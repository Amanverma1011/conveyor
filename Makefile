# Common tasks. On Windows without make, the commands are listed in docs/SETUP.md.

DATABASE_URL      ?= postgres://conveyor:conveyor@localhost:5432/conveyor
TEST_DATABASE_URL ?= postgres://conveyor:conveyor@localhost:5432/conveyor
export DATABASE_URL TEST_DATABASE_URL

.PHONY: db lint test bench run-api run-worker image kind-up deploy-local deploy-keda

db:            ## start a local Postgres in Docker
	docker compose up -d postgres

lint:          ## formatting, clippy (pedantic, warnings are errors) and dependency audit
	cargo fmt --all --check
	cargo clippy --workspace --all-targets -- -D warnings
	cargo deny check

test:          ## unit + integration tests (needs Postgres)
	cargo test --workspace

bench:         ## throughput and pickup-latency benchmark (needs Postgres)
	cargo run --release -p conveyor -- --db-max-connections 40 bench

run-api:
	cargo run -p conveyor -- serve --migrate --api-token dev-token

run-worker:
	cargo run -p conveyor -- work --queue default

image:
	docker build -t conveyor:dev .

kind-up:       ## local Kubernetes cluster
	kind create cluster --name conveyor

deploy-local: image  ## build, load into kind, deploy
	kind load docker-image conveyor:dev --name conveyor
	kubectl apply -k deploy/k8s/overlays/local
	kubectl -n conveyor rollout status deploy/conveyor-api

KEDA_VERSION := 2.21.2
deploy-keda:   ## after deploy-local: scale workers on queue depth
	kubectl apply --server-side -f https://github.com/kedacore/keda/releases/download/v$(KEDA_VERSION)/keda-$(KEDA_VERSION).yaml
	kubectl -n conveyor delete hpa conveyor-worker --ignore-not-found
	kubectl apply -k deploy/k8s/overlays/local-keda
