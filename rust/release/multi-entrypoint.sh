#!/bin/sh
set -eu
umask 077

# ECS injects secrets as environment variables, and rtdb reads its identity and configuration only from files.
# Flags the caller passes come after the ones added here, so the caller's win.
case "${1:-}" in
    node | worker | ingress)
        command=$1
        shift
        directory=$(mktemp -d /tmp/rtdb.XXXXXXXX)
        if [ -n "${RTDB_TRUST:-}" ]; then
            printf '%s' "$RTDB_TRUST" > "$directory/trust.pem"
            set -- --trust "$directory/trust.pem" "$@"
        fi
        if [ "$command" != ingress ] && [ -n "${RTDB_CERTIFICATE:-}" ]; then
            # A failed expansion inside a pipeline only ends that pipeline's subshell, so the key is checked before it is piped.
            private_key=${RTDB_PRIVATE_KEY:?Missing private key for RTDB_CERTIFICATE}
            printf '%s' "$RTDB_CERTIFICATE" > "$directory/certificate.pem"
            printf '%s' "$private_key" | base64 --decode > "$directory/private-key.der"
            set -- --certificate "$directory/certificate.pem" --private-key "$directory/private-key.der" "$@"
        fi
        if [ "$command" != ingress ] && [ -n "${RTDB_CONFIGURATION:-}" ]; then
            printf '%s' "$RTDB_CONFIGURATION" > "$directory/config.yaml"
            set -- --config "$directory/config.yaml" "$@"
        fi
        if [ "$command" != ingress ] && [ -n "${ECS_CONTAINER_METADATA_URI_V4:-}" ]; then
            address=$(curl --fail --silent --max-time 5 "$ECS_CONTAINER_METADATA_URI_V4" | jq -er '[.Networks[] | select(.NetworkMode == "awsvpc") | .IPv4Addresses[]] | if length == 1 then .[0] else error("Expected one task IPv4 address") end')
            set -- --advertise-host "$address" "$@"
        fi
        unset RTDB_CONFIGURATION RTDB_TRUST RTDB_CERTIFICATE RTDB_PRIVATE_KEY
        exec /usr/local/bin/rtdb "$command" "$@"
        ;;
    *)
        exec /usr/local/bin/rtdb "$@"
        ;;
esac
