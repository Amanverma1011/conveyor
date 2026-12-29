# Common tasks. On Windows without make, the commands are listed in docs/SETUP.md.

DATABASE_URL      ?= postgres://conveyor:conveyor@localhost:5432/conveyor
TEST_DATABASE_URL ?= postgres://conveyor:conveyor@localhost:5432/conveyor
export DATABASE_URL TEST_DATABASE_URL

.PHONY: db lint test bench run-api run-worker image kind-up deploy-local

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

kind-up:       ## local Kubernetes cluster with KEDA
	kind create cluster --name conveyor
	kubectl apply --server-side -f https://github.com/kedacore/keda/releases/latest/download/keda.yaml

deploy-local: image  ## build, load into kind, deploy
	kind load docker-image conveyor:dev --name conveyor
	kubectl apply -k deploy/k8s/overlays/local
	kubectl -n conveyor rollout status deploy/conveyor-api
