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
COPY api/ ./api/
COPY core/ ./core/
COPY modules/ ./modules/
COPY rust/ ./rust/
RUN --mount=type=secret,id=rtdb_github_token,required=true \
    authorization=$( { printf 'x-access-token:'; cat /run/secrets/rtdb_github_token; } | base64 -w0) \
    && PATH="/source/rust/release/build-git:$PATH" CARGO_NET_GIT_FETCH_WITH_CLI=true GIT_TERMINAL_PROMPT=0 \
       GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=http.https://github.com/bijectionhq/bijection.extraHeader \
       GIT_CONFIG_VALUE_0="Authorization: Basic $authorization" \
       cargo fetch --manifest-path rust/Cargo.toml --locked --target "$(rustc --print host-tuple)"

ARG RTDB_FEATURES
ARG CARGO_BUILD_JOBS
ARG RTDB_REVISION
ARG SOURCE_DATE_EPOCH
ENV RTDB_REVISION=${RTDB_REVISION}
ENV RTDB_TZDB_PATH=/source/release-tzdb.dat
ENV SOURCE_DATE_EPOCH=${SOURCE_DATE_EPOCH}

FROM build-environment AS multi-build
RUN test "$(rustc --version | cut -d ' ' -f 2)" = 1.94.1 \
    && cargo build --manifest-path rust/Cargo.toml --release --locked --offline -p rtdb-multi --features dynamodb

FROM build-environment AS build
RUN test "$(rustc --version | cut -d ' ' -f 2)" = 1.94.1 \
    && if [ -n "$RTDB_FEATURES" ]; then \
         cargo build --manifest-path rust/Cargo.toml --release --locked --offline --no-default-features -p rtdb-server -p rtdb-config -p rtdb-ffi --features "$RTDB_FEATURES"; \
       else \
         cargo build --manifest-path rust/Cargo.toml --release --locked --offline --no-default-features -p rtdb-server -p rtdb-config -p rtdb-ffi; \
       fi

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
    && install -d -o rtdb -g rtdb /var/lib/rtdb /var/lib/xtdb

ARG RTDB_REVISION
ARG RTDB_VERSION
ARG RTDB_VARIANT
ARG RTDB_LOGKEEPER_REVISION
LABEL org.opencontainers.image.source=https://github.com/bijectionhq/rtdb \
      org.opencontainers.image.licenses=MPL-2.0 \
      org.opencontainers.image.revision=${RTDB_REVISION} \
      org.opencontainers.image.version=${RTDB_VERSION} \
      io.rtdb.variant=${RTDB_VARIANT} \
      io.rtdb.logkeeper-revision=${RTDB_LOGKEEPER_REVISION} \
      io.rtdb.source-dirty=false \
      io.rtdb.test-hooks=false

COPY LICENSE /usr/share/licenses/rtdb/LICENSE
COPY rust/crates/types/data/tzdb/LICENSE rust/crates/types/data/tzdb/ASSEMBLY_EXCEPTION rust/crates/types/data/tzdb/ADDITIONAL_LICENSE_INFO /usr/share/licenses/rtdb/tzdb/
COPY release-input.json /usr/share/rtdb/build.json
COPY release-tzdb.dat /usr/share/rtdb/tzdb.dat

WORKDIR /var/lib/rtdb
ENV TZ=UTC
STOPSIGNAL SIGTERM

FROM runtime-environment AS multi
LABEL io.rtdb.hosted-protocol=229 io.rtdb.pgwire-arrow-copy-out=true
LABEL io.rtdb.capabilities='{"api":"rtdb.store.v1","features":["store.scoped-grants","store.funded-journal-v1","store.signed-application-v1","store.hosted-recovery-v1","store.writer-handoff-v1"]}'
RUN apt-get update \
    && apt-get install --no-install-recommends -y curl jq netcat-openbsd \
    && rm -rf /var/lib/apt/lists/*
COPY --from=multi-build /source/rust/target/release/rtdb-multi /usr/local/bin/rtdb-multi
COPY --chmod=0555 rust/release/multi-entrypoint.sh /usr/local/bin/rtdb-multi-entrypoint
ENV LD_PRELOAD=libjemalloc.so.2
ENV MALLOC_CONF=background_thread:true,dirty_decay_ms:1000,muzzy_decay_ms:0
USER rtdb
ENTRYPOINT ["/usr/local/bin/rtdb-multi-entrypoint"]
LABEL io.rtdb.held-root-catalog=true

FROM runtime-environment AS runtime
RUN apt-get update \
    && apt-get install --no-install-recommends -y wget \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /source/rust/target/release/rtdb /usr/local/bin/rtdb
COPY --from=build /source/rust/target/release/rtdb-config /usr/local/bin/rtdb-config
COPY --from=build /source/rust/target/release/librtdb_ffi.so /usr/local/lib/librtdb_ffi.so
COPY --from=build /source/rust/target/release/librtdb_ffi.a /usr/local/lib/librtdb_ffi.a
COPY rust/crates/ffi/include/rtdb.h /usr/local/include/rtdb.h
COPY rust/release/default.yaml /usr/local/lib/xtdb/config.yaml
COPY --chmod=0555 rust/release/install-recovery-reader.sh /usr/local/bin/rtdb-install-recovery-reader
COPY rust/release/cluster-default.yaml rust/release/cluster-multi.yaml /etc/rtdb/
ENV LD_PRELOAD=libjemalloc.so.2
ENV MALLOC_CONF=background_thread:true,dirty_decay_ms:1000,muzzy_decay_ms:0
USER rtdb
WORKDIR /usr/local/lib/xtdb
EXPOSE 5432 3000 8080
VOLUME /var/lib/xtdb
HEALTHCHECK --start-period=15s --timeout=3s \
    CMD wget -q --spider http://localhost:8080/healthz/alive || exit 1
ENTRYPOINT ["/usr/local/bin/rtdb"]
CMD ["-f", "config.yaml"]
