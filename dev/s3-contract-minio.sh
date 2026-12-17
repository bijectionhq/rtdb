#!/bin/sh
set -eu
umask 077

cd "$(dirname "$0")/.."
work=$(mktemp -d "${TMPDIR:-/tmp}/rtdb-s3-contract.XXXXXXXX")
minio_pid=
cleanup() {
    if [ -n "$minio_pid" ]; then
        kill "$minio_pid" 2>/dev/null || :
        wait "$minio_pid" 2>/dev/null || :
    fi
    rm -rf "$work"
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

mkdir "$work/certs" "$work/data"
cat >"$work/tls.cnf" <<'EOF'
[req]
distinguished_name = dn

[dn]

[ca]
basicConstraints = critical,CA:true
keyUsage = critical,keyCertSign,cRLSign

[server]
basicConstraints = critical,CA:false
keyUsage = critical,digitalSignature,keyEncipherment
extendedKeyUsage = serverAuth
subjectAltName = DNS:localhost,IP:127.0.0.1
EOF

if ! {
    openssl req -x509 -newkey rsa:2048 -nodes -sha256 -days 1 \
        -config "$work/tls.cnf" -extensions ca -subj '/CN=RTDB MinIO test CA' \
        -keyout "$work/ca.key" -out "$work/ca.pem" &&
    openssl req -new -newkey rsa:2048 -nodes -sha256 \
        -config "$work/tls.cnf" -subj '/CN=localhost' \
        -keyout "$work/certs/private.key" -out "$work/server.csr" &&
    openssl x509 -req -sha256 -days 1 -extfile "$work/tls.cnf" -extensions server \
        -in "$work/server.csr" -CA "$work/ca.pem" -CAkey "$work/ca.key" -CAcreateserial \
        -out "$work/certs/public.crt"
} 2>"$work/openssl.log"; then
    cat "$work/openssl.log" >&2
    exit 1
fi

address="127.0.0.1:${RTDB_MINIO_PORT:-19000}"
RTDB_MINIO_ENDPOINT="https://$address"
RTDB_MINIO_CA_CERT="$work/ca.pem"
RTDB_MINIO_ACCESS_KEY="rtdb-$(openssl rand -hex 8)"
RTDB_MINIO_SECRET_KEY=$(openssl rand -hex 24)
RTDB_MINIO_REGION=us-east-1

set -- minio server --quiet --anonymous --address "$address" --console-address 127.0.0.1:0 \
    --certs-dir "$work/certs" "$work/data"
if [ "$(uname -s)" = Darwin ]; then
    # MinIO also tries to bind the host's IPv6 loopback on macOS.
    set -- /usr/bin/sandbox-exec -p '(version 1) (allow default) (deny network-bind (local ip6))' "$@"
fi

env -i PATH="$PATH" HOME="$HOME" TMPDIR="$work" \
    MINIO_ROOT_USER="$RTDB_MINIO_ACCESS_KEY" MINIO_ROOT_PASSWORD="$RTDB_MINIO_SECRET_KEY" \
    MINIO_SITE_REGION="$RTDB_MINIO_REGION" MINIO_UPDATE=off MINIO_BROWSER=off \
    "$@" >"$work/minio.log" 2>&1 &
minio_pid=$!

attempts=0
until curl --noproxy '*' --cacert "$RTDB_MINIO_CA_CERT" --connect-timeout 1 --max-time 2 \
    --silent --fail --output /dev/null "$RTDB_MINIO_ENDPOINT/minio/health/ready"; do
    attempts=$((attempts + 1))
    if [ "$attempts" -ge 30 ] || ! kill -0 "$minio_pid" 2>/dev/null; then
        printf 'MinIO did not become ready at %s\n' "$RTDB_MINIO_ENDPOINT" >&2
        cat "$work/minio.log" >&2
        exit 1
    fi
    sleep 1
done

export RTDB_MINIO_ENDPOINT RTDB_MINIO_CA_CERT RTDB_MINIO_ACCESS_KEY RTDB_MINIO_SECRET_KEY
export RTDB_MINIO_REGION

run_test() {
    bucket=$1
    name=$2
    case_id="blob_store::minio_contract::$name"
    result="$work/$name.log"
    # Cargo exits successfully even when an exact filter selects no tests.
    if RTDB_MINIO_BUCKET="$bucket" RUST_TEST_NOCAPTURE=1 cargo test --locked -p rtdb-s3 --lib \
        "$case_id" -- --ignored --exact --format pretty --color never >"$result" &&
        grep -Fxq "test $case_id ... ok" "$result"; then
        cat "$result"
        printf 'PASS %s\n' "$name"
    else
        cat "$result"
        printf 'FAIL %s\n' "$name" >&2
        return 1
    fi
}

status=0
run_test rtdb-blob-contract blob_store_contract_over_minio || status=1
run_test rtdb-blob-contract-operations blob_store_operations_over_minio_without_the_lifecycle_probe || status=1
run_test rtdb-version-contract version_pagination_over_minio || status=1
run_test rtdb-erasure-contract exact_version_erasure_over_minio || status=1
run_test rtdb-register-contract register_contract_over_minio || status=1
exit "$status"
