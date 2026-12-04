IMAGE_REPO   ?= 88lexd/tesla-telemetry-bridge
IMAGE_TAG    ?= v0.2.2
PLATFORMS    ?= linux/amd64,linux/arm64
ZMQ_ENDPOINT ?= tcp://digi-ocean:5555
LISTEN_ADDR  ?= :4460
LOG_LEVEL    ?= debug
BINARY       ?= bin/tesla-telemetry-bridge
GO           ?= go

.DEFAULT_GOAL := help

.PHONY: help run build test vet tidy clean status docker-build docker-run docker-push docker-buildx-push

help: ## Show available targets
	@grep -E '^[a-zA-Z0-9_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2}'

run: ## Run the bridge locally against ZMQ_ENDPOINT
	ZMQ_ENDPOINT=$(ZMQ_ENDPOINT) LISTEN_ADDR=$(LISTEN_ADDR) LOG_LEVEL=$(LOG_LEVEL) $(GO) run ./cmd/bridge

build: ## Compile a static Linux binary to bin/tesla-telemetry-bridge
	@mkdir -p $(dir $(BINARY))
	CGO_ENABLED=0 $(GO) build -trimpath -ldflags="-s -w" -o $(BINARY) ./cmd/bridge

test: ## Run unit and end-to-end tests with the race detector
	$(GO) test -v -race ./...

vet: ## Run go vet
	$(GO) vet ./...

tidy: ## Tidy go.mod and go.sum
	$(GO) mod tidy

clean: ## Remove built binaries
	rm -rf bin/

status: ## Query local bridge /healthz, /readyz, and /status endpoints
	@echo "--- /healthz ---"
	@curl -sS http://localhost:4460/healthz; echo ""
	@echo "--- /readyz ---"
	@curl -sS http://localhost:4460/readyz; echo ""
	@echo "--- /status ---"
	@curl -sS http://localhost:4460/status | (command -v jq >/dev/null && jq . || cat)

docker-build: ## Build Docker image locally (override with IMAGE_TAG=v0.1.1)
	docker build \
		-t $(IMAGE_REPO):$(IMAGE_TAG) \
		-t $(IMAGE_REPO):latest \
		.

docker-run: ## Smoke-test the built Docker image locally on port 4460
	docker run --rm --name tesla-telemetry-bridge \
		-p 4460:4460 \
		-e ZMQ_ENDPOINT=$(ZMQ_ENDPOINT) \
		-e LOG_LEVEL=$(LOG_LEVEL) \
		$(IMAGE_REPO):$(IMAGE_TAG)

docker-push: ## Push IMAGE_TAG and latest to Docker Hub (run 'docker login' first)
	docker push $(IMAGE_REPO):$(IMAGE_TAG)
	docker push $(IMAGE_REPO):latest

docker-buildx-push: ## Build and push multi-arch image (linux/amd64,linux/arm64) to Docker Hub
	docker buildx create --name multiarch --use 2>/dev/null || docker buildx use multiarch
	docker buildx build \
		--platform $(PLATFORMS) \
		-t $(IMAGE_REPO):$(IMAGE_TAG) \
		-t $(IMAGE_REPO):latest \
		--push \
		.
