# All build args — defined once at the top.
# CI overrides DEV_BASE_IMAGE/BASE_BUILDER_IMAGE/BUILDER_PREFIX/BUILDER_TAG
# to reuse cached dev and builder stages from the registry.
ARG BUILD_IMAGE=quay.io/almalinuxorg/almalinux:10.2-20261114
ARG RUNTIME_IMAGE=quay.io/almalinuxorg/10-micro:10.2-20261114
ARG DEV_BASE_IMAGE=dev
ARG BASE_BUILDER_IMAGE=
ARG BUILDER_PREFIX=
ARG BUILDER_TAG=
ARG RUSTUP_VERSION=1.29.1
ARG RUSTUP_SHA256_X86_64=dda7234360b7f578ca8b0ddcb80145646fa61a67c1720a5abc7051b35c9fcb71
ARG RUSTUP_SHA256_AARCH64=15f6e4ce9f583b929c996c91562bad6d4454f3281de858b02cdfdef615fac433
ARG CARGO_AUDIT_VERSION=0.23.0
ARG CARGO_AUDIT_SHA256_X86_64=b77993532b253fcbf550996d7716465ec3d734d4e74e7f87bfb65a19add0fb59
ARG CARGO_AUDIT_SHA256_AARCH64=00eff3158429b9629abe8748e971f29f99ee53d4cff54a25072cbb15167bdda8
ARG CARGO_DENY_VERSION=0.20.2
ARG CARGO_DENY_SHA256_X86_64=9f12ed4c49936e09b48bf862b595cde2fe64fcbd9d74dfacac6131ca824c8d5f
ARG CARGO_DENY_SHA256_AARCH64=995c82be0defc7a025cae49a2aa2644ce8245c9a3318fc4103907c6a285e8c7d
ARG CARGO_ABOUT_VERSION=0.9.3
ARG CARGO_ABOUT_SHA256_X86_64=3ad1e94ea1e63d69d1961f4fb15ccbbe9575d906111f96d2cb4dce6df48f71b4
ARG CARGO_ABOUT_SHA256_AARCH64=eb4d9ff6ebd2518152a8308729431a04b3836e71d2bd5ead7aea69f91a71162e
ARG CARGO_CHEF_VERSION=0.1.78
ARG CARGO_CHEF_SHA256_X86_64=aca691abfbfbbe00d482e0ed2249eec3091b65e96a0ce92947fb5b254d48b16d
ARG CARGO_CHEF_SHA256_AARCH64=cd59b90fce5fa84c4189648fec33404ec5491791eebdb812df5e7fca8336408d

# ---- Dev ----
FROM ${BUILD_IMAGE} AS dev
ARG RUSTUP_VERSION
ARG RUSTUP_SHA256_X86_64
ARG RUSTUP_SHA256_AARCH64
ARG CARGO_AUDIT_VERSION
ARG CARGO_AUDIT_SHA256_X86_64
ARG CARGO_AUDIT_SHA256_AARCH64
ARG CARGO_DENY_VERSION
ARG CARGO_DENY_SHA256_X86_64
ARG CARGO_DENY_SHA256_AARCH64
ARG CARGO_ABOUT_VERSION
ARG CARGO_ABOUT_SHA256_X86_64
ARG CARGO_ABOUT_SHA256_AARCH64
ARG CARGO_CHEF_VERSION
ARG CARGO_CHEF_SHA256_X86_64
ARG CARGO_CHEF_SHA256_AARCH64

RUN dnf install -y gcc git make ca-certificates curl tar gzip xz pkgconf-pkg-config && dnf clean all

ENV RUSTUP_HOME=/usr/local/rustup \
    CARGO_HOME=/usr/local/cargo \
    PATH="/usr/local/cargo/bin:${PATH}" \
    CARGO_TARGET_DIR=/build/target \
    CARGO_PROFILE_DEV_DEBUG=0 \
    CARGO_PROFILE_TEST_DEBUG=0

COPY rust-toolchain.toml /tmp/rust-toolchain.toml
RUN set -eu \
    && ARCH_UNAME="$(uname -m)" \
    && if [ "${ARCH_UNAME}" = "x86_64" ]; then \
         RUSTUP_SHA256="${RUSTUP_SHA256_X86_64}"; \
         CARGO_AUDIT_TRIPLE="x86_64-unknown-linux-gnu"; \
         CARGO_AUDIT_SHA256="${CARGO_AUDIT_SHA256_X86_64}"; \
         CARGO_DENY_SHA256="${CARGO_DENY_SHA256_X86_64}"; \
         CARGO_ABOUT_SHA256="${CARGO_ABOUT_SHA256_X86_64}"; \
         CARGO_CHEF_SHA256="${CARGO_CHEF_SHA256_X86_64}"; \
       elif [ "${ARCH_UNAME}" = "aarch64" ]; then \
         RUSTUP_SHA256="${RUSTUP_SHA256_AARCH64}"; \
         CARGO_AUDIT_TRIPLE="aarch64-unknown-linux-gnu"; \
         CARGO_AUDIT_SHA256="${CARGO_AUDIT_SHA256_AARCH64}"; \
         CARGO_DENY_SHA256="${CARGO_DENY_SHA256_AARCH64}"; \
         CARGO_ABOUT_SHA256="${CARGO_ABOUT_SHA256_AARCH64}"; \
         CARGO_CHEF_SHA256="${CARGO_CHEF_SHA256_AARCH64}"; \
       else \
         echo "Unsupported architecture: ${ARCH_UNAME}" >&2; \
         exit 1; \
       fi \
    && RUST_VERSION="$(grep 'channel' /tmp/rust-toolchain.toml | awk -F'"' '{print $2}')" \
    && curl -fsSL -o /tmp/rustup-init "https://static.rust-lang.org/rustup/archive/${RUSTUP_VERSION}/${ARCH_UNAME}-unknown-linux-gnu/rustup-init" \
    && echo "${RUSTUP_SHA256}  /tmp/rustup-init" | sha256sum -c - \
    && chmod 0755 /tmp/rustup-init \
    && /tmp/rustup-init -y --no-modify-path --default-toolchain "${RUST_VERSION}" \
    && rm -f /tmp/rustup-init /tmp/rust-toolchain.toml \
    && rustup component add rustfmt clippy \
    && curl -fsSL -o /tmp/cargo-audit.tgz "https://github.com/rustsec/rustsec/releases/download/cargo-audit%2Fv${CARGO_AUDIT_VERSION}/cargo-audit-${CARGO_AUDIT_TRIPLE}-v${CARGO_AUDIT_VERSION}.tgz" \
    && echo "${CARGO_AUDIT_SHA256}  /tmp/cargo-audit.tgz" | sha256sum -c - \
    && tar -xzf /tmp/cargo-audit.tgz -C /usr/local/cargo/bin --strip-components=1 "cargo-audit-${CARGO_AUDIT_TRIPLE}-v${CARGO_AUDIT_VERSION}/cargo-audit" \
    && rm -f /tmp/cargo-audit.tgz \
    && curl -fsSL -o /tmp/cargo-deny.tar.gz "https://github.com/EmbarkStudios/cargo-deny/releases/download/${CARGO_DENY_VERSION}/cargo-deny-${CARGO_DENY_VERSION}-${ARCH_UNAME}-unknown-linux-musl.tar.gz" \
    && echo "${CARGO_DENY_SHA256}  /tmp/cargo-deny.tar.gz" | sha256sum -c - \
    && tar -xzf /tmp/cargo-deny.tar.gz -C /usr/local/cargo/bin --strip-components=1 "cargo-deny-${CARGO_DENY_VERSION}-${ARCH_UNAME}-unknown-linux-musl/cargo-deny" \
    && rm -f /tmp/cargo-deny.tar.gz \
    && curl -fsSL -o /tmp/cargo-about.tar.gz "https://github.com/EmbarkStudios/cargo-about/releases/download/${CARGO_ABOUT_VERSION}/cargo-about-${CARGO_ABOUT_VERSION}-${ARCH_UNAME}-unknown-linux-musl.tar.gz" \
    && echo "${CARGO_ABOUT_SHA256}  /tmp/cargo-about.tar.gz" | sha256sum -c - \
    && tar -xzf /tmp/cargo-about.tar.gz -C /usr/local/cargo/bin --strip-components=1 "cargo-about-${CARGO_ABOUT_VERSION}-${ARCH_UNAME}-unknown-linux-musl/cargo-about" \
    && rm -f /tmp/cargo-about.tar.gz \
    && curl -fsSL -o /tmp/cargo-chef.tar.xz "https://github.com/LukeMathWalker/cargo-chef/releases/download/v${CARGO_CHEF_VERSION}/cargo-chef-${ARCH_UNAME}-unknown-linux-musl.tar.xz" \
    && echo "${CARGO_CHEF_SHA256}  /tmp/cargo-chef.tar.xz" | sha256sum -c - \
    && tar -xJf /tmp/cargo-chef.tar.xz -C /usr/local/cargo/bin --strip-components=1 "cargo-chef-${ARCH_UNAME}-unknown-linux-musl/cargo-chef" \
    && rm -f /tmp/cargo-chef.tar.xz \
    && chmod 0755 /usr/local/cargo/bin/cargo-audit /usr/local/cargo/bin/cargo-deny /usr/local/cargo/bin/cargo-about /usr/local/cargo/bin/cargo-chef \
    && cargo-audit --version \
    && cargo-deny --version \
    && cargo-about --version \
    && cargo-chef --version \
    && rm -rf /build/target \
    && chmod -R a+rwX /usr/local/rustup /usr/local/cargo

# ---- Dependencies ----
FROM ${DEV_BASE_IMAGE} AS deps
ARG CI_SERVER_FQDN=gitlab.com
ARG HELLO_WORLD_SK_NAMESPACE=open-arsenal/ams-gra/hello-world-sk
ARG SLEET_REPO=https://${CI_SERVER_FQDN}/${HELLO_WORLD_SK_NAMESPACE}/infra/sleet.git
ARG SLEET_REF=v2026.11.01
WORKDIR /build

RUN rm -rf /build/sleet \
    && mkdir -p /build/sleet \
    && git -C /build/sleet init --initial-branch=main \
    && git -C /build/sleet remote add origin "${SLEET_REPO}" \
    && git -C /build/sleet fetch --depth 1 origin "${SLEET_REF}" \
    && git -C /build/sleet checkout --detach FETCH_HEAD \
    && rm -rf /build/sleet/.git

COPY Cargo.toml Cargo.lock ./
RUN mkdir -p src \
    && printf '//! Stub.\nfn main() {}\n' > src/main.rs \
    && printf '//! Stub.\n' > src/lib.rs \
    && cargo chef prepare --recipe-path /tmp/recipe.json \
    && find /build -mindepth 1 -maxdepth 1 ! -name sleet -exec rm -rf {} + \
    && cargo chef cook --locked --release --recipe-path /tmp/recipe.json \
    && cargo chef cook --locked --tests --recipe-path /tmp/recipe.json \
    && rm -f /tmp/recipe.json \
    && find /build -mindepth 1 -maxdepth 1 ! -name target ! -name sleet -exec rm -rf {} + \
    && chmod -R a+rwX /build/target \
    && chmod -R a+rX /build/sleet

# ---- Builder Base (Resolves to pre-compiled base or compiled deps) ----
FROM ${BASE_BUILDER_IMAGE:-deps} AS builder-base

# ---- Builder ----
FROM builder-base AS builder
WORKDIR /build

COPY . .
RUN cargo build --release --locked \
    && cargo doc --no-deps --locked \
    && cargo about generate --config .cargo/about.toml .cargo/about.hbs > THIRD_PARTY_LICENSES.html

# ---- Builder Cache ----
FROM ${BUILDER_PREFIX}builder${BUILDER_TAG} AS builder-cache

# ---- Runtime ----
FROM ${RUNTIME_IMAGE} AS runtime

RUN echo 'appuser:x:1000:1000::/home/appuser:/bin/sh' >> /etc/passwd \
    && echo 'appuser:x:1000:' >> /etc/group \
    && mkdir -p /home/appuser \
    && chown 1000:1000 /home/appuser

ENV SERVICE_CONTROLLER_HEALTH_ADDRESS=0.0.0.0 \
    SERVICE_CONTROLLER_HEALTH_PORT=21324

COPY --from=builder-cache /build/target/release/service-controller /usr/local/bin/service-controller
COPY --chown=1000:1000 examples/ /home/appuser/examples/

USER 1000
WORKDIR /home/appuser

RUN ["/usr/local/bin/service-controller", "--help"]

EXPOSE 21324

HEALTHCHECK --interval=5s --timeout=3s --start-period=10s --retries=3 \
  CMD ["/usr/local/bin/service-controller", "--health-check"]

ENTRYPOINT ["/usr/local/bin/service-controller"]
