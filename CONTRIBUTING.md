# Contributing to Service Controller

Service Controller implements the Mission Agnostic Service Infrastructure (MASI) lifecycle reconciler, runtime adapters (`binary`, `podman`, and `systemd`), and health status aggregation for the Agile Mission Suite Government Reference Architecture (AMS GRA) Hello World Starter Kit (HWSK).

## Prerequisites

Install the following tools for container builds and version control:

- [Podman](https://podman.io/getting-started/installation) (or Docker)
- [podman-compose](https://github.com/containers/podman-compose) (`>= 1.4.0`, or `docker compose`)
- Git
- GNU Make

For default native host execution (`CONTAINER=0`), install the following tools:

- Rust toolchain matching [`rust-toolchain.toml`](rust-toolchain.toml) (`rustfmt` and `clippy`)
- `cargo-audit` and `cargo-deny` (used by `make audit`)
- `cargo-about` (used by `make licenses` to generate `THIRD_PARTY_LICENSES.html`)

For containerized execution (`CONTAINER=1`) and continuous integration, [`Containerfile`](Containerfile) defines the pinned AlmaLinux builder and micro runtime base images, Rust toolchain, `sccache`, and Cargo verification tools used by [`Makefile`](Makefile) and [`.gitlab-ci.yml`](.gitlab-ci.yml).

## Building and testing locally

Service Controller uses [`Makefile`](Makefile) as its verification entry point (`host-*`, `dev-*`, and `image-*` targets):

```bash
# Run the fast verification gate during iteration
make gate-fast

# Run the full verification gate (check, test, and audit) before opening a Merge Request (MR)
make gate

# Run formatting, Clippy, and documentation checks
make check

# Run unit and integration test suites
make test

# Format Rust source code
make fmt

# Verify required root governance files and dependency audits
make audit

# Generate third-party license report
make licenses

# Remove build and test artifacts
make clean
```

### Containerized execution and running the service locally

```bash
# Run source-mounted targets inside the builder container
make dev-build
make dev-test
make dev-check
make dev-audit

# Run full image-backed validation
make image-gate

# Start the configured runtime image via Compose
make compose-up

# Build the runtime image locally and start via Compose
make compose-build-up

# Use the development overlay for live source mounts
podman-compose -f compose.yaml -f compose.dev.yaml up --build
```

## Code style and testing guidelines

### Code style and linting

- Format Rust code with `make fmt` (`cargo fmt --all`) and verify zero Clippy or rustdoc warnings with `make check` (`-D warnings`).
- Parameterize build and pipeline references with `CI_SERVER_FQDN`, `CI_API_V4_URL`, `CI_REGISTRY`, `HELLO_WORLD_SK_NAMESPACE`, and `OPEN_ARSENAL_NAMESPACE`.
- Expand standard acronyms canonically on first use in documentation (for example, Universal Command and Control Interface (UCI), Open Mission Systems (OMS), and Mission Agnostic Service Infrastructure (MASI)).

### Testing guidelines

- Test observable behavior, state transitions, and error paths rather than internal implementation details.
- Use inline fixtures (such as inline YAML Ain't Markup Language (YAML) manifests) rather than external fixture files where practical.
- Do not grep source code, configuration files, or logs as test assertions.
- Cover one logical concept per test with a descriptive name.
- Use mocks or test doubles for isolated unit tests; exercise real sockets and adapters in integration tests.

## Merge request guidelines

Before opening a Merge Request (MR), verify the following requirements:

1. `make gate` passes cleanly (`check`, `test`, and `audit`).
2. `make fmt` produces no formatting diffs and Clippy reports zero warnings (`-D warnings`).
3. New or modified behavior in `src/config/`, `src/adapters/`, `src/registry/`, `src/lifecycle/`, or `src/health/` includes deterministic test coverage.
4. Commits include Developer Certificate of Origin (DCO) sign-off (`git commit -s`) and cryptographic commit signatures (`git commit -S`) with concise, descriptive messages.

On merge requests and `main`, the pipeline ([`.gitlab-ci.yml`](.gitlab-ci.yml) via `ci-components/hwsk-service`) builds the multi-architecture builder and runtime images, runs `make gate`, executes `la-cal-harness` integration verification, runs Static Application Security Testing (SAST) and container scanning, and generates CycloneDX Software Bill of Materials (SBOM) artifacts. Release tag pipelines (`v*`) promote pre-built immutable commit images and publish release bundles.

## Licensing

Service Controller is licensed under the Apache License 2.0. See [`LICENSE`](LICENSE) and [`INTENT.md`](INTENT.md).

Third-party Rust crate dependencies are audited via [`.cargo/deny.toml`](.cargo/deny.toml), and the third-party license report is generated from [`.cargo/about.toml`](.cargo/about.toml) and [`.cargo/about.hbs`](.cargo/about.hbs).
