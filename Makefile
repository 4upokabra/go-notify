.PHONY: build test test-integration cover bench lint proto up demo deploy kind-demo helm-lint

build:
	go build ./...

test:
	go test -race ./...

# testcontainers: needs Docker
test-integration:
	go test -race -tags integration ./...

cover:
	go test -race -tags integration -coverpkg=./internal/... -coverprofile=cover.out ./...
	go tool cover -func=cover.out | tail -1

bench:
	go test -run='^$$' -bench=. -benchmem ./...

lint:
	golangci-lint run

proto:
	buf lint && buf generate

up:
	docker compose up -d --build

# Subscriptions + 500 events through the compose stack
demo: up
	./scripts/compose-demo.sh

helm-lint:
	helm lint deploy/helm/go-notify -f deploy/helm/go-notify/values-dev.yaml
	helm lint deploy/helm/go-notify -f deploy/helm/go-notify/values-prod.yaml

# kind cluster + image + Postgres/Kafka + Helm release, one command
deploy:
	./scripts/kind-deploy.sh

kind-demo:
	./scripts/kind-demo.sh
