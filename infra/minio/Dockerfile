# MinIO server + mc client built from pinned upstream source (ADR 0005 section 1, Head of Data Q8 = c).
# Why from source: the official images can no longer be pulled (Docker Hub minio/minio and minio/mc -> 404,
# quay.io/minio/* refuses anonymous pulls), and the only maintained third-party build serves `:latest` only.
#
# Sources (both repositories are archived upstream, so these are the LAST community releases; no further fixes):
#   server  https://github.com/minio/minio  tag RELEASE.2025-10-15T17-29-55Z = commit 9e49d5e7a648f00e26f2246f4dc28e6b07f8c84a
#   client  https://github.com/minio/mc     tag RELEASE.2025-08-13T08-35-41Z = commit 7394ce0dd2a80935aded936b09fa12cbb3cb8096
# License: MinIO and mc are AGPLv3. We build and run them unmodified, locally, for a course project.
#
# The same image serves `minio` (the server, default CMD) and `minio-init` / the MC helper (mc + the baked scripts),
# so there is exactly one build. Scripts are baked in (no bind mount), so no SELinux label is involved.

# --- Stage 1: build both binaries ----------------------------------------------------------------------------------
# Current supported Go toolchain (stdlib security fixes), pinned by tag AND index digest.
FROM golang:1.26.11-alpine3.24@sha256:ecb67f987aa1a57794c91d19ade7ae0209f2f0f5496aaef9e6ae85ddf92d02ab AS build

ARG MINIO_TAG=RELEASE.2025-10-15T17-29-55Z
ARG MINIO_COMMIT=9e49d5e7a648f00e26f2246f4dc28e6b07f8c84a
ARG MC_TAG=RELEASE.2025-08-13T08-35-41Z
ARG MC_COMMIT=7394ce0dd2a80935aded936b09fa12cbb3cb8096

RUN apk add --no-cache git

# CGO off = static binaries for the plain Alpine runtime. GOTOOLCHAIN=local: never download another Go toolchain
# mid-build (go.mod asks for go1.24.x; 1.26 satisfies it). MINIO_RELEASE / MC_RELEASE=RELEASE make upstream's
# gen-ldflags.go stamp `RELEASE.<commit time>` instead of `DEVELOPMENT.<commit time>` into the version string.
ENV CGO_ENABLED=0 \
    GOTOOLCHAIN=local \
    GOFLAGS=-trimpath \
    MINIO_RELEASE=RELEASE \
    MC_RELEASE=RELEASE

WORKDIR /src

# Server. A tag that was moved to another commit fails the build (commit assert). Modules are verified by go.sum
# and the Go checksum database. Same build flags as upstream's `make build` (-tags kqueue + gen-ldflags).
# The version check proves the binary reports the pinned release AND commit (AC1).
RUN set -eu; \
    git clone --quiet --depth 1 --branch "$MINIO_TAG" https://github.com/minio/minio.git minio; \
    cd minio; \
    head="$(git rev-parse HEAD)"; \
    [ "$head" = "$MINIO_COMMIT" ] || { echo "minio tag $MINIO_TAG points to $head, expected $MINIO_COMMIT" >&2; exit 1; }; \
    go build -tags kqueue -ldflags "$(go run buildscripts/gen-ldflags.go)" -o /out/minio .; \
    /out/minio --version | tee /dev/stderr | grep -q "$MINIO_TAG (commit-id=$MINIO_COMMIT)" \
        || { echo "minio --version does not report $MINIO_TAG / $MINIO_COMMIT" >&2; exit 1; }; \
    cd /src && rm -rf minio

# Client, in its own layer so a change of one pin does not rebuild the other.
RUN set -eu; \
    git clone --quiet --depth 1 --branch "$MC_TAG" https://github.com/minio/mc.git mc; \
    cd mc; \
    head="$(git rev-parse HEAD)"; \
    [ "$head" = "$MC_COMMIT" ] || { echo "mc tag $MC_TAG points to $head, expected $MC_COMMIT" >&2; exit 1; }; \
    go build -ldflags "$(go run buildscripts/gen-ldflags.go)" -o /out/mc .; \
    /out/mc --version | tee /dev/stderr | grep -q "$MC_TAG (commit-id=$MC_COMMIT)" \
        || { echo "mc --version does not report $MC_TAG / $MC_COMMIT" >&2; exit 1; }; \
    cd /src && rm -rf mc

# --- Stage 2: runtime ----------------------------------------------------------------------------------------------
# Pinned Alpine by tag AND index digest. busybox gives `wget` (healthcheck), `sh` and `timeout` (init script).
FROM alpine:3.24.4@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf

# Non-root user uid/gid 1000. /data is created and chowned here because Docker copies an image directory's owner
# into a NEW empty named volume (minio_data); without it the volume would be root-owned and the server could not
# write. The home dir exists so the server can create its default ~/.minio/certs dir (unused, no TLS).
# /usr/local/share/minio is created here because `COPY --chmod` would create a missing parent dir without the x bit.
RUN addgroup -S -g 1000 minio \
    && adduser -S -D -u 1000 -G minio -h /home/minio minio \
    && mkdir -p /data /usr/local/share/minio \
    && chown 1000:1000 /data

COPY --from=build /out/minio /out/mc /usr/bin/
COPY --chmod=0755 minio-init.sh mc-local /usr/local/bin/
COPY --chmod=0644 lake-rw-policy.json /usr/local/share/minio/lake-rw-policy.json
# Task 7 (ADR 0007 section 6): gold-only read policy of the dashboard user, rendered by minio-init.sh like lake-rw.
COPY --chmod=0644 lake-gold-ro-policy.json /usr/local/share/minio/lake-gold-ro-policy.json

# mc keeps its alias config (holds the root secret) here; compose mounts /tmp as tmpfs for minio-init so it never
# reaches a container layer. Writable for uid 1000.
ENV MC_CONFIG_DIR=/tmp/.mc

USER 1000:1000
EXPOSE 9000 9001

# Same check as compose (compose wins when both exist). /minio/health/live = the process serves the S3 API.
HEALTHCHECK --interval=10s --timeout=5s --retries=6 --start-period=20s \
    CMD ["wget", "-q", "-O", "/dev/null", "http://127.0.0.1:9000/minio/health/live"]

# No entrypoint script: minio-init and the MC helper select their program with `entrypoint:` / `--entrypoint`.
CMD ["minio", "server", "/data", "--console-address", ":9001"]
