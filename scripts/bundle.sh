#!/usr/bin/env bash
# scripts/bundle.sh — Produce a release artifact tarball for service-controller.
#
# Usage: scripts/bundle.sh <variant> <tag> <arch>
#   variant: "runtime" or "devkit"
#   tag:     release tag, e.g. "v0.1.0" or "v2026.11.01"
#   arch:    architecture string, e.g. "amd64" or "arm64"
#
# Outputs: ./<project>-<tag>-<arch>.tar.gz or ./<project>-<tag>-devkit-<arch>.tar.gz

set -euo pipefail

PROJECT="service-controller"
VARIANT="${1:?Usage: bundle.sh <runtime|devkit> <tag> <arch>}"
TAG="${2:?Usage: bundle.sh <runtime|devkit> <tag> <arch>}"
ARCH="${3:?Usage: bundle.sh <runtime|devkit> <tag> <arch>}"
COMMIT="${CI_COMMIT_SHA:-$(git rev-parse HEAD)}"
PIPELINE_URL="${CI_PIPELINE_URL:-local}"
CI_REGISTRY="${CI_REGISTRY:-registry.gitlab.com}"
HELLO_WORLD_SK_NAMESPACE="${HELLO_WORLD_SK_NAMESPACE:-open-arsenal/ams-gra/hello-world-sk}"
REGISTRY="${CI_REGISTRY_IMAGE:-${CI_REGISTRY}/${HELLO_WORLD_SK_NAMESPACE}/infra/service-controller}"
RUNTIME_IMAGE_REF="${REGISTRY}:${TAG}"
BUILDER_IMAGE_REF="${REGISTRY}/builder:${TAG}"
CREATED_AT="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

if [[ "$VARIANT" != "runtime" && "$VARIANT" != "devkit" ]]; then
  echo "ERROR: variant must be 'runtime' or 'devkit', got '$VARIANT'" >&2
  exit 1
fi

if [[ "$VARIANT" == "devkit" ]]; then
  BUNDLE_DIR="${PROJECT}-${TAG}-devkit-${ARCH}"
  OUTPUT="${BUNDLE_DIR}.tar.gz"
else
  BUNDLE_DIR="${PROJECT}-${TAG}-${ARCH}"
  OUTPUT="${BUNDLE_DIR}.tar.gz"
fi

echo "=== Bundling ${PROJECT} ${TAG} (${VARIANT} / ${ARCH}) ==="

require_file() {
  local path="$1"
  if [[ ! -f "$path" ]]; then
    echo "ERROR: required file missing: $path" >&2
    exit 1
  fi
}

set_compose_image() {
  local path="$1"
  local image_ref="$2"
  sed -i -E 's#^([[:space:]]*image:[[:space:]]*).*$#\1'"${image_ref}"'#' "$path"
}

extract_rustdoc() {
  local container_id=""

  if ! container_id=$(buildah from --arch="${ARCH}" "${BUILDER_IMAGE_REF}"); then
    echo "ERROR: failed to create extraction container from ${BUILDER_IMAGE_REF}" >&2
    exit 1
  fi

  mkdir -p "${BUNDLE_DIR}/docs/rustdoc"
  if ! buildah run "$container_id" -- tar cf - -C /build/target doc | tar xf - -C "${BUNDLE_DIR}/docs/rustdoc" --strip-components=1; then
    buildah rm "$container_id" >/dev/null 2>&1 || true
    echo "ERROR: failed to extract /build/target/doc from ${BUILDER_IMAGE_REF}" >&2
    exit 1
  fi

  buildah rm "$container_id" >/dev/null 2>&1 || true
}

extract_licenses() {
  if [[ -f "THIRD_PARTY_LICENSES.html" ]]; then
    return 0
  fi

  echo "Extracting THIRD_PARTY_LICENSES.html from ${BUILDER_IMAGE_REF}..."
  local container_id=""

  if ! container_id=$(buildah from --arch="${ARCH}" "${BUILDER_IMAGE_REF}"); then
    echo "ERROR: failed to create extraction container from ${BUILDER_IMAGE_REF}" >&2
    exit 1
  fi

  if buildah run "$container_id" test -f /build/THIRD_PARTY_LICENSES.html 2>/dev/null; then
    if ! buildah run "$container_id" cat /build/THIRD_PARTY_LICENSES.html > THIRD_PARTY_LICENSES.html; then
      buildah rm "$container_id" >/dev/null 2>&1 || true
      echo "ERROR: failed to extract /build/THIRD_PARTY_LICENSES.html from ${BUILDER_IMAGE_REF}" >&2
      exit 1
    fi
  else
    if ! buildah run "$container_id" sh -c 'cd /build && cargo about generate --config .cargo/about.toml .cargo/about.hbs' > THIRD_PARTY_LICENSES.html; then
      buildah rm "$container_id" >/dev/null 2>&1 || true
      echo "ERROR: failed to generate THIRD_PARTY_LICENSES.html from ${BUILDER_IMAGE_REF}" >&2
      exit 1
    fi
  fi

  buildah rm "$container_id" >/dev/null 2>&1 || true
}

# Clean
rm -rf "$BUNDLE_DIR" "$OUTPUT"
mkdir -p "${BUNDLE_DIR}/images"

# ── Save container images ─────────────────────────────────────────────────────
echo "Saving runtime image..."
buildah push "${RUNTIME_IMAGE_REF}" "docker-archive:${BUNDLE_DIR}/images/${PROJECT}-${TAG}-${ARCH}.tar:${RUNTIME_IMAGE_REF}"

if [[ "$VARIANT" == "devkit" ]]; then
  echo "Saving builder image..."
  buildah push "${BUILDER_IMAGE_REF}" "docker-archive:${BUNDLE_DIR}/images/${PROJECT}-builder-${TAG}-${ARCH}.tar:${BUILDER_IMAGE_REF}"
fi

# ── Copy compose, config, and examples ─────────────────────────────────────────
cp compose.yaml "${BUNDLE_DIR}/compose.yaml"
set_compose_image "${BUNDLE_DIR}/compose.yaml" "${RUNTIME_IMAGE_REF}"
cp env.example "${BUNDLE_DIR}/env.example"
mkdir -p "${BUNDLE_DIR}/examples" "${BUNDLE_DIR}/docs"
cp -r examples/* "${BUNDLE_DIR}/examples/"
cp -r docs/* "${BUNDLE_DIR}/docs/"
extract_rustdoc

# ── Extract native binaries into bundle ───────────────────────────────────────
echo "Extracting native binaries into ${BUNDLE_DIR}/bin..."
mkdir -p "${BUNDLE_DIR}/bin"
CTR=$(buildah from --arch="${ARCH}" "${BUILDER_IMAGE_REF}")
buildah run "$CTR" cat "/build/target/release/${PROJECT}" > "${BUNDLE_DIR}/bin/${PROJECT}"
buildah rm "$CTR" >/dev/null 2>&1 || true
chmod +x "${BUNDLE_DIR}/bin/${PROJECT}"

# ── Assemble LICENSE/LICENSES/ and sboms/ directories ─────────────────────────
mkdir -p "${BUNDLE_DIR}/LICENSES" "${BUNDLE_DIR}/sboms"

extract_licenses

# Required contract files
require_file ports.json
require_file LICENSE
require_file INTENT.md
require_file CONTRIBUTING.md
require_file THIRD_PARTY_LICENSES.html

# Project license and intent at top-level
cp LICENSE "${BUNDLE_DIR}/LICENSE"
cp INTENT.md "${BUNDLE_DIR}/INTENT.md"
cp CONTRIBUTING.md "${BUNDLE_DIR}/CONTRIBUTING.md"

# Auto-generated third-party license report under LICENSES/
cp THIRD_PARTY_LICENSES.html "${BUNDLE_DIR}/LICENSES/THIRD_PARTY_LICENSES.html"

# CycloneDX SBOMs (generated per architecture by CI sbom stage)
require_file "sbom-runtime-${ARCH}.cdx.json"
cp "sbom-runtime-${ARCH}.cdx.json" "${BUNDLE_DIR}/sboms/${PROJECT}-${TAG}-runtime.cdx.json"

if [[ "$VARIANT" == "devkit" ]]; then
  require_file "sbom-builder-${ARCH}.cdx.json"
  cp "sbom-builder-${ARCH}.cdx.json" "${BUNDLE_DIR}/sboms/${PROJECT}-${TAG}-builder.cdx.json"
fi

# ── Devkit extras ─────────────────────────────────────────────────────────────
if [[ "$VARIANT" == "devkit" ]]; then
  echo "Archiving source..."
  mkdir -p "${BUNDLE_DIR}/source"
  git archive --format=tar --prefix="${PROJECT}-${TAG}-src/" HEAD \
    | gzip -n > "${BUNDLE_DIR}/source/${PROJECT}-${TAG}-src.tar.gz"

  cp compose.dev.yaml "${BUNDLE_DIR}/compose.dev.yaml"
  set_compose_image "${BUNDLE_DIR}/compose.dev.yaml" "${BUILDER_IMAGE_REF}"
  cp compose.build.yaml "${BUNDLE_DIR}/compose.build.yaml"
  set_compose_image "${BUNDLE_DIR}/compose.build.yaml" "${RUNTIME_IMAGE_REF}"
fi

# ── Generate manifest.json ────────────────────────────────────────────────────
jq -n \
  --arg project "$PROJECT" \
  --arg tag "$TAG" \
  --arg arch "$ARCH" \
  --arg commit "$COMMIT" \
  --arg pipeline_url "$PIPELINE_URL" \
  --arg created_at "$CREATED_AT" \
  --arg variant "$VARIANT" \
  --arg registry "$REGISTRY" \
  --slurpfile ports ports.json \
  '{
    project: $project,
    tag: $tag,
    arch: $arch,
    commit: $commit,
    pipeline_url: $pipeline_url,
    created_at: $created_at,
    variant: $variant,
    license: "Apache-2.0",
    images: (
      if $variant == "devkit" then
        [
          {
            name: $project,
            tag: $tag,
            registry: $registry,
            file: "images/\($project)-\($tag)-\($arch).tar"
          },
          {
            name: "\($project)-builder",
            tag: $tag,
            registry: "\($registry)/builder",
            file: "images/\($project)-builder-\($tag)-\($arch).tar"
          }
        ]
      else
        [
          {
            name: $project,
            tag: $tag,
            registry: $registry,
            file: "images/\($project)-\($tag)-\($arch).tar"
          }
        ]
      end
    ),
    ports: (if $ports == [] then [] else $ports[0] end)
  }' > "${BUNDLE_DIR}/manifest.json"

# ── Generate SHA256SUMS ──────────────────────────────────────────────────────
echo "Generating SHA256SUMS..."
(cd "$BUNDLE_DIR" && find . -type f ! -name SHA256SUMS -print0 \
  | sort -z \
  | xargs -0 sha256sum > SHA256SUMS)

# ── Create final tarball ──────────────────────────────────────────────────────
echo "Creating ${OUTPUT}..."
tar czf "$OUTPUT" "$BUNDLE_DIR"
rm -rf "$BUNDLE_DIR"

echo "=== Done: ${OUTPUT} ==="
