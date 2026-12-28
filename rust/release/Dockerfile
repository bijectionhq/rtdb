ARG RUST_IMAGE
ARG RUNTIME_IMAGE
FROM ${RUST_IMAGE} AS build-environment

ARG DEBIAN_SNAPSHOT
RUN . /etc/os-release && test "$VERSION_CODENAME" = bookworm \
    && rm -f /etc/apt/sources.list.d/debian.sources \
    && printf 'deb [check-valid-until=no] http://snapshot.debian.org/archive/debian/%s bookworm main\n' "$DEBIAN_SNAPSHOT" > /etc/apt/sources.list \
    && apt-get update \
    && apt-get install --no-install-recommends -y cmake git make pkg-config perl libsasl2-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /source
COPY LICENSE release-tzdb.dat ./
COPY .cargo/ ./.cargo/
COPY Cargo.toml Cargo.lock ./
COPY rust/ ./rust/
RUN PATH="/source/rust/release/build-git:$PATH" CARGO_NET_GIT_FETCH_WITH_CLI=true GIT_TERMINAL_PROMPT=0 \
    cargo fetch --locked --target "$(rustc --print host-tuple)"

ARG RTDB_FEATURES
ARG CARGO_BUILD_JOBS
ARG RTDB_REVISION
ARG RTDB_LOGKEEPER_REVISION
ARG SOURCE_DATE_EPOCH
ENV RTDB_REVISION=${RTDB_REVISION}
ENV RTDB_LOGKEEPER_REVISION=${RTDB_LOGKEEPER_REVISION}
ENV RTDB_TZDB_PATH=/source/release-tzdb.dat
ENV SOURCE_DATE_EPOCH=${SOURCE_DATE_EPOCH}

FROM build-environment AS multi-build
RUN test -n "$RTDB_FEATURES" \
    && test "$(rustc --version | cut -d ' ' -f 2)" = 1.100.0 \
    && cargo build --release --locked --offline -p rtdb-cli --features "$RTDB_FEATURES"

# The metrics agent that runs beside each pool process (aws/terraform/rtdb-pool). It ships in this image, so a task
# pulls no second one. The digest names the index of all platforms.
FROM docker.io/prom/prometheus:v3.6.0@sha256:76947e7ef22f8a698fc638f706685909be425dbe09bd7a2cd7aca849f79b5f64 AS metrics-agent

FROM ${RUNTIME_IMAGE} AS runtime-environment
ARG DEBIAN_SNAPSHOT
RUN . /etc/os-release && test "$VERSION_CODENAME" = bookworm \
    && rm -f /etc/apt/sources.list.d/debian.sources \
    && printf 'deb [check-valid-until=no] http://snapshot.debian.org/archive/debian/%s bookworm main\n' "$DEBIAN_SNAPSHOT" > /etc/apt/sources.list \
    && apt-get update \
    && apt-get install --no-install-recommends -y ca-certificates tzdata libstdc++6 libjemalloc2 libsasl2-2 libsasl2-modules-gssapi-mit \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 20000 rtdb \
    && useradd --uid 20000 --gid rtdb --create-home --shell /usr/sbin/nologin rtdb \
    && install -d -o rtdb -g rtdb /var/lib/rtdb

ARG RTDB_REVISION
ARG RTDB_VERSION
ARG RTDB_LOGKEEPER_REVISION
LABEL org.opencontainers.image.source=https://github.com/bijectionhq/rtdb \
      org.opencontainers.image.licenses=MPL-2.0 \
      org.opencontainers.image.revision=${RTDB_REVISION} \
      org.opencontainers.image.version=${RTDB_VERSION} \
      io.rtdb.variant=multi \
      io.rtdb.logkeeper-revision=${RTDB_LOGKEEPER_REVISION} \
      io.rtdb.source-dirty=false \
      io.rtdb.test-hooks=false

COPY LICENSE /usr/share/licenses/rtdb/LICENSE
COPY rust/crates/storage-encoding/data/tzdb/LICENSE rust/crates/storage-encoding/data/tzdb/ASSEMBLY_EXCEPTION rust/crates/storage-encoding/data/tzdb/ADDITIONAL_LICENSE_INFO /usr/share/licenses/rtdb/tzdb/
COPY release-input.json /usr/share/rtdb/build.json
COPY release-tzdb.dat /usr/share/rtdb/tzdb.dat

WORKDIR /var/lib/rtdb
ENV TZ=UTC
STOPSIGNAL SIGTERM

FROM runtime-environment AS multi
RUN apt-get update \
    && apt-get install --no-install-recommends -y curl iproute2 jq netcat-openbsd \
    && rm -rf /var/lib/apt/lists/*
COPY --from=multi-build /source/target/release/rtdb /usr/local/bin/rtdb
COPY --from=metrics-agent /bin/prometheus /usr/local/bin/rtdb-metrics-agent
COPY --from=metrics-agent /LICENSE /NOTICE /npm_licenses.tar.bz2 /usr/share/licenses/prometheus/
COPY --chmod=0555 rust/release/multi-entrypoint.sh /usr/local/bin/rtdb-entrypoint
ENV LD_PRELOAD=libjemalloc.so.2
ENV MALLOC_CONF=background_thread:true,dirty_decay_ms:1000,muzzy_decay_ms:0
USER rtdb
ENTRYPOINT ["/usr/local/bin/rtdb-entrypoint"]
LABEL io.rtdb.held-root-catalog=true
