# Build/test entry points for service-controller
#
# Canonical local validation targets:
# - `make check`     -> `make dev-check` for incremental source-mounted static checks.
# - `make gate-fast` -> `make dev-gate-fast` for fast source-mounted checks plus tests.
# - `make gate`      -> `make image-gate` for full image-backed validation.
#
# Target families:
# - host-*  run directly on the host or inside the CI toolchain image.
# - image-* run against project builder/runtime images without source mounts.
# - dev-*   run inside the builder image with source and cache volumes mounted.

CI_SERVER_FQDN ?= gitlab.com
HELLO_WORLD_SK_NAMESPACE ?= open-arsenal/ams-gra/hello-world-sk
SLEET_REPO ?= https://$(CI_SERVER_FQDN)/$(HELLO_WORLD_SK_NAMESPACE)/infra/sleet.git
SLEET_REF ?= v2026.11.01

CMD_BUILD := cargo build --locked
CMD_TEST := cargo test --locked
CMD_TEST_FAST := cargo test --locked --lib --bins
CMD_CHECK_FAST := cargo fmt --all -- --check && cargo clippy --locked --all-targets -- -D warnings
PREBUILT_DOC := $(shell if [ "$(CONTAINER)" != "1" ] && [ -d /build/target/doc ]; then echo 1; fi)
PREBUILT_LICENSES := $(shell if [ "$(CONTAINER)" != "1" ] && [ -f /build/THIRD_PARTY_LICENSES.html ]; then echo 1; fi)
CMD_DOC := $(if $(PREBUILT_DOC),true,cargo doc --locked --no-deps)
CMD_CHECK := $(CMD_CHECK_FAST) && $(CMD_DOC)
CMD_FMT := cargo fmt --all
CMD_AUDIT := cargo audit
CMD_DENY := cargo deny --config .cargo/deny.toml check
CMD_LICENSES := $(if $(PREBUILT_LICENSES),[ -f THIRD_PARTY_LICENSES.html ] || cp /build/THIRD_PARTY_LICENSES.html ./,cargo about generate --config .cargo/about.toml .cargo/about.hbs > THIRD_PARTY_LICENSES.html)
BIN_PATH := ./target/debug/service-controller

# ---- Canonical validation targets (Unified Makefile Contract) ----
.PHONY: ensure-sleet build test test-fast check check-fast fmt audit licenses doc gate gate-fast clean \
	host-gate host-gate-fast host-build host-test host-test-fast \
	host-check host-check-fast host-fmt host-audit host-licenses host-doc host-clean \
	build-builder build-no-cache \
	image-gate image-build image-build-no-cache image-clean image-build-builder image-test image-check image-audit \
	dev dev-gate dev-gate-fast dev-build dev-test dev-test-fast dev-check dev-check-fast dev-fmt dev-audit dev-licenses dev-doc \
	compose-up compose-build-up

ensure-sleet:
	@if [ ! -f sleet/sleet-client/Cargo.toml ]; then \
		rm -rf sleet; \
		if [ -f /build/sleet/sleet-client/Cargo.toml ]; then \
			cp -r /build/sleet sleet; \
		else \
			git init sleet \
			&& git -C sleet fetch --depth 1 \
				"$(SLEET_REPO)" \
				"$(SLEET_REF)" \
			&& git -C sleet checkout --detach FETCH_HEAD; \
		fi; \
	fi

build: ensure-sleet
	$(CMD_BUILD)

test: ensure-sleet
	$(CMD_TEST)

test-fast: ensure-sleet
	$(CMD_TEST_FAST)

check: ensure-sleet
	$(CMD_CHECK)

check-fast: ensure-sleet
	$(CMD_CHECK_FAST)

fmt: ensure-sleet
	$(CMD_FMT)

audit: ensure-sleet
	@test -f LICENSE || test -f LICENSE.md || { echo "ERROR: LICENSE or LICENSE.md must exist at repository root"; exit 1; }
	@test -f INTENT.md || { echo "ERROR: INTENT.md must exist at repository root"; exit 1; }
	@test -f CONTRIBUTING.md || { echo "ERROR: CONTRIBUTING.md must exist at repository root"; exit 1; }
	@if command -v cargo-audit >/dev/null 2>&1 && command -v cargo-deny >/dev/null 2>&1; then \
		$(CMD_AUDIT) && \
		$(CMD_DENY); \
	else \
		echo "cargo-audit or cargo-deny not installed on host; skipping native audit"; \
	fi

licenses: ensure-sleet
	@if command -v cargo-about >/dev/null 2>&1; then \
		$(CMD_LICENSES); \
	else \
		echo "cargo-about not installed on host; skipping licenses"; \
	fi

doc: ensure-sleet
	$(CMD_DOC)
	mkdir -p docs && rm -rf docs/html && cp -r "$${CARGO_TARGET_DIR:-target}/doc" docs/html

gate-fast: check-fast test-fast
	@echo "gate-fast passed."

gate: check test audit
	@echo "gate passed."

clean:
	rm -rf target dist build .cache tmp docs/html sleet
	rm -f THIRD_PARTY_LICENSES.html sbom-*.cdx.json

# ---- Host aliases (backwards compatibility) ----
host-build: build
host-test: test
host-test-fast: test-fast
host-check: check
host-check-fast: check-fast
host-fmt: fmt
host-audit: audit
host-licenses: licenses
host-doc: doc
host-gate: gate
host-gate-fast: gate-fast
host-clean: clean

# ---- Container Runtime ----
CONTAINER_RT := $(shell command -v podman 2>/dev/null || command -v docker 2>/dev/null)
CONTAINER_FORMAT_ARG := $(if $(findstring podman,$(CONTAINER_RT)),--format docker,)
IMAGE_NAME ?= service-controller

ifdef CI
COMMIT_SHA := $(shell git rev-parse --short HEAD)
TAG := $(COMMIT_SHA)
else
TAG := latest
endif

RUNTIME_IMG := $(IMAGE_NAME):$(TAG)
BUILDER_IMG := $(IMAGE_NAME)/builder:$(TAG)

CACHE_KEY ?= service-controller
CARGO_REGISTRY_VOL := $(CACHE_KEY)-cargo-registry
CARGO_GIT_VOL := $(CACHE_KEY)-cargo-git
IMAGE_RUN_ARGS := --rm -w /build
DEV_RUN_ARGS := --rm \
	-v $(CURDIR):/workspace:Z \
	-v $(CARGO_REGISTRY_VOL):/usr/local/cargo/registry \
	-v $(CARGO_GIT_VOL):/usr/local/cargo/git \
	-e CARGO_INCREMENTAL=0 \
	-e CARGO_TARGET_DIR=/workspace/target/container \
	-w /workspace

# ---- Image-backed targets (no source mounts) ----
.PHONY: image-gate image-build image-build-no-cache image-clean \
	image-build-builder image-test image-check image-audit

GITCONFIG_MOUNT ?= $(if $(HWSK_GITCONFIG),-v $(HWSK_GITCONFIG):/etc/gitconfig:ro,)
IMAGE_BUILD_ARGS := \
	$(GITCONFIG_MOUNT) \
	--build-arg CI_SERVER_FQDN=$(CI_SERVER_FQDN) \
	--build-arg HELLO_WORLD_SK_NAMESPACE=$(HELLO_WORLD_SK_NAMESPACE) \
	--build-arg SLEET_REPO=$(SLEET_REPO) \
	--build-arg SLEET_REF=$(SLEET_REF)

image-gate: image-test image-check image-build

image-build:
	$(CONTAINER_RT) build $(CONTAINER_FORMAT_ARG) $(IMAGE_BUILD_ARGS) --target runtime -t $(RUNTIME_IMG) -f Containerfile .

image-build-no-cache:
	$(CONTAINER_RT) build $(CONTAINER_FORMAT_ARG) $(IMAGE_BUILD_ARGS) --no-cache --target runtime -t $(RUNTIME_IMG) -f Containerfile .

image-clean:
	$(CONTAINER_RT) images --filter "reference=$(IMAGE_NAME)" -q | sort -u | xargs -r $(CONTAINER_RT) rmi -f
	$(CONTAINER_RT) images --filter "reference=$(IMAGE_NAME)/builder" -q | sort -u | xargs -r $(CONTAINER_RT) rmi -f

image-build-builder:
	$(CONTAINER_RT) build $(CONTAINER_FORMAT_ARG) $(IMAGE_BUILD_ARGS) --target builder -t $(BUILDER_IMG) -f Containerfile .

image-test: image-build-builder
	$(CONTAINER_RT) run $(IMAGE_RUN_ARGS) $(BUILDER_IMG) sh -c "$(CMD_TEST)"

image-check: image-build-builder
	$(CONTAINER_RT) run $(IMAGE_RUN_ARGS) $(BUILDER_IMG) sh -c "$(CMD_CHECK)"

image-audit: image-build-builder
	$(CONTAINER_RT) run $(IMAGE_RUN_ARGS) $(BUILDER_IMG) sh -c "$(CMD_AUDIT) && $(CMD_DENY)"

# ---- Development targets (source-mounted local iteration) ----
.PHONY: dev dev-gate dev-gate-fast dev-build dev-test dev-test-fast \
	dev-check dev-check-fast dev-fmt dev-audit dev-licenses dev-doc

DEV_ENSURE_SLEET := [ -f sleet/sleet-client/Cargo.toml ] || { rm -rf sleet && cp -r /build/sleet sleet; }

dev-gate: dev-test dev-check
dev-gate-fast: dev-test-fast dev-check-fast

dev: image-build-builder
	$(CONTAINER_RT) run --rm -it $(DEV_RUN_ARGS) $(BUILDER_IMG) $(ARGS)

dev-build: image-build-builder
	$(CONTAINER_RT) run $(DEV_RUN_ARGS) $(BUILDER_IMG) sh -c "$(DEV_ENSURE_SLEET) && $(CMD_BUILD)"

dev-test: image-build-builder
	$(CONTAINER_RT) run $(DEV_RUN_ARGS) $(BUILDER_IMG) sh -c "$(DEV_ENSURE_SLEET) && $(CMD_TEST)"

dev-test-fast: image-build-builder
	$(CONTAINER_RT) run $(DEV_RUN_ARGS) $(BUILDER_IMG) sh -c "$(DEV_ENSURE_SLEET) && $(CMD_TEST_FAST)"

dev-check: image-build-builder
	$(CONTAINER_RT) run $(DEV_RUN_ARGS) $(BUILDER_IMG) sh -c "$(DEV_ENSURE_SLEET) && $(CMD_CHECK)"

dev-check-fast: image-build-builder
	$(CONTAINER_RT) run $(DEV_RUN_ARGS) $(BUILDER_IMG) sh -c "$(DEV_ENSURE_SLEET) && $(CMD_CHECK_FAST)"

dev-fmt: image-build-builder
	$(CONTAINER_RT) run $(DEV_RUN_ARGS) $(BUILDER_IMG) sh -c "$(DEV_ENSURE_SLEET) && $(CMD_FMT)"

dev-audit: image-build-builder
	$(CONTAINER_RT) run $(DEV_RUN_ARGS) $(BUILDER_IMG) sh -c "$(DEV_ENSURE_SLEET) && $(CMD_AUDIT) && $(CMD_DENY)"

dev-licenses: image-build-builder
	$(CONTAINER_RT) run $(DEV_RUN_ARGS) $(BUILDER_IMG) sh -c "$(DEV_ENSURE_SLEET) && $(CMD_LICENSES)"

dev-doc: image-build-builder
	$(CONTAINER_RT) run $(DEV_RUN_ARGS) $(BUILDER_IMG) sh -c "$(DEV_ENSURE_SLEET) && $(CMD_DOC) && mkdir -p /workspace/docs && rm -rf /workspace/docs/html && cp -r /workspace/target/container/doc /workspace/docs/html"

# ---- Compose targets ----
COMPOSE ?= podman-compose

compose-up:
	$(COMPOSE) up

compose-build-up:
	$(COMPOSE) -f compose.yaml -f compose.build.yaml up --build
