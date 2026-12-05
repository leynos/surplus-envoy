.PHONY: all build test lint fmt check-fmt validate clean

CARGO ?= cargo
PODMAN ?= podman
ENVOY_IMAGE ?= docker.io/envoyproxy/envoy:v1.39.6
CRATE := sse-guard
WASM := $(CRATE)/target/wasm32-wasip1/release/sse_guard.wasm

all: check-fmt lint test build validate

build: ## Build the sse-guard Wasm filter
	cd $(CRATE) && $(CARGO) build --target wasm32-wasip1 --release

test: ## Run the classifier unit tests
	cd $(CRATE) && $(CARGO) test

lint: ## Lint the host and Wasm builds
	cd $(CRATE) && $(CARGO) clippy --all-targets -- -D warnings
	cd $(CRATE) && $(CARGO) clippy --target wasm32-wasip1 --release -- -D warnings

fmt: ## Format the Rust sources
	cd $(CRATE) && $(CARGO) fmt

check-fmt: ## Check Rust formatting
	cd $(CRATE) && $(CARGO) fmt --check

validate: build ## Validate surplus-envoy.yaml with the built filter
	$(PODMAN) run --rm \
		-v ./surplus-envoy.yaml:/etc/envoy/envoy.yaml:ro,Z \
		-v ./$(WASM):/etc/envoy/sse_guard.wasm:ro,Z \
		$(ENVOY_IMAGE) --mode validate -c /etc/envoy/envoy.yaml

clean:
	cd $(CRATE) && $(CARGO) clean
