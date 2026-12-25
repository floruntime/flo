# Multi-stage Dockerfile for Flo
# Stage 1: Build web dashboard (runs on builder's native arch — only produces static assets)
FROM --platform=$BUILDPLATFORM node:20-alpine AS web-builder

WORKDIR /build/web
COPY web/package*.json ./
RUN npm ci

COPY web/ ./
RUN npm run build

# Stage 2: Build Zig application
# Always runs on the builder's native arch — Zig cross-compiles for the target.
# This avoids slow QEMU emulation for arm64 builds on amd64 runners.
FROM --platform=$BUILDPLATFORM alpine:3.19 AS zig-builder

# Install build dependencies
RUN apk add --no-cache \
    curl \
    xz \
    tar \
    gzip \
    build-base \
    linux-headers

# Install Zig for the BUILD platform (native, never emulated)
ARG ZIG_VERSION=0.17.0
ARG BUILDPLATFORM
RUN case "${BUILDPLATFORM}" in \
      */arm64) ZIG_ARCH="aarch64" ;; \
      *)       ZIG_ARCH="x86_64"  ;; \
    esac && \
    curl -L "https://ziglang.org/download/${ZIG_VERSION}/zig-${ZIG_ARCH}-linux-${ZIG_VERSION}.tar.xz" | tar -xJ -C /usr/local && \
    ln -s "/usr/local/zig-${ZIG_ARCH}-linux-${ZIG_VERSION}/zig" /usr/local/bin/zig

WORKDIR /build

# Copy source code
COPY build.zig build.zig.zon ./
COPY src/ ./src/

# Copy built web dashboard from previous stage
RUN mkdir -p src/node/dashboard/dist
COPY --from=web-builder /build/web/dist/ ./src/node/dashboard/dist/

# Cross-compile for the TARGET platform using Zig's native cross-compilation.
# When BUILDPLATFORM == TARGETPLATFORM, this is a native build (no -Dtarget needed).
# When they differ (e.g. building arm64 on amd64), Zig cross-compiles without QEMU.
ARG TARGETPLATFORM
ARG FLO_VERSION=dev
# The CPU floor is hardware CRC32C: x86-64-v2, ARMv8 with CRC.
# A build with the fault hooks (only flo-faults) halts or crashes a shard on a
# kv set of a key with the prefix grepped for; the shipped flo must not carry
# them, and no image does. Kept as insurance against a build.zig miswiring. The
# binary may be for another platform, so it is read, not run.
RUN case "${TARGETPLATFORM}" in \
      linux/arm64)  ZIG_TARGET="aarch64-linux-musl"; ZIG_CPU="generic+crc" ;; \
      linux/amd64)  ZIG_TARGET="x86_64-linux-musl";  ZIG_CPU="x86_64_v2" ;; \
      *)            echo "unsupported platform ${TARGETPLATFORM}" >&2; exit 1 ;; \
    esac && \
    zig build -Drelease -Dtarget=${ZIG_TARGET} -Dcpu=${ZIG_CPU} -Drequire-hw-crc -Dversion=${FLO_VERSION} && \
    if grep -qa ', plant=' zig-out/bin/flo; then echo "the image's flo carries a VOPR plant" >&2; exit 1; fi && \
    if grep -qa 'flo-test-fault-' zig-out/bin/flo; then echo "the image's flo carries the test faults" >&2; exit 1; fi

# Stage 3: Runtime image
FROM alpine:3.19

# Install runtime dependencies (curl for healthcheck; nc is built into busybox;
# su-exec for dropping privileges in the entrypoint after fixing volume ownership)
RUN apk add --no-cache \
    ca-certificates \
    curl \
    su-exec

# Create data directory
RUN mkdir -p -m 0700 /data/flo

# Copy the binary, default config, and entrypoint from builder
COPY --from=zig-builder /build/zig-out/bin/flo /usr/local/bin/flo
# This config binds 0.0.0.0, as published ports need, but doesn't say who can
# reach them: `docker run` without -e FLO_PLAINTEXT_CLIENTS=trusted-network
# stops and says so. Never set it in the image; only an operator knows.
COPY examples/docker-compose/flo.toml /etc/flo/flo.toml
COPY scripts/docker-entrypoint.sh /usr/local/bin/docker-entrypoint.sh
RUN chmod +x /usr/local/bin/docker-entrypoint.sh

# Expose ports: 9000=API, 9001=Metrics (port+1). The dashboard (port+2) stays
# on the container's loopback.
# The peer port (port+500) is bound only by a cluster member
EXPOSE 9000 9001

# Liveness, not readiness: runtimes that replace unhealthy containers would
# otherwise kill a node mid-replay, or one that needs an operator, and
# restart it forever. /ready is for routing (see the compose example).
# HTTP is up before replay, so a short start period is enough. The dashboard's
# port answers /health too, for --no-metrics. The TCP fallback covers only
# metrics and dashboard both off, and the client port opens after replay,
# so that case cannot see a replay in progress.
HEALTHCHECK --interval=5s --timeout=3s --start-period=10s --retries=10 \
    CMD curl -sf http://localhost:9001/health \
     || curl -sf http://localhost:9002/health \
     || nc -z localhost 9000 \
     || exit 1

# Create the flo user; the image runs as root so the entrypoint can chown a
# freshly-mounted /data/flo before dropping to uid 1000 via su-exec. When no
# volume is mounted the Dockerfile-baked ownership below is what flo uses.
RUN addgroup -g 1000 flo && \
    adduser -D -u 1000 -G flo flo && \
    chown -R flo:flo /data/flo /etc/flo

VOLUME ["/data/flo"]

ENTRYPOINT ["/usr/local/bin/docker-entrypoint.sh"]
CMD ["server", "start", "-c", "/etc/flo/flo.toml"]
