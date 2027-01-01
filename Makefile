.PHONY: all build test lint yamllint actionlint fmt check-fmt validate clean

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

lint: yamllint actionlint ## Lint the YAML files, the workflows and the host and Wasm builds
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

YAMLLINT ?= yamllint
ACTIONLINT ?= actionlint

# yamllint reads `.yamllint.yml`, which extends `.yamllint-estate.yml`, and
# resolves that path against the working directory, so it runs from the root.
yamllint: ## Lint every tracked YAML file strictly
	git ls-files --cached -- '*.yml' '*.yaml' >/dev/null
	git ls-files -z '*.yml' '*.yaml' | xargs -0 -r $(YAMLLINT) --strict --

actionlint: ## Lint the GitHub Actions workflows, including their shell scripts
	$(ACTIONLINT)
