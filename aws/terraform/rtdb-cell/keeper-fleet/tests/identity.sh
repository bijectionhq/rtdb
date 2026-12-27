#!/usr/bin/env bash
# Run on Linux with a fresh scratch directory.
set -euo pipefail

fleet=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
source "$fleet/keeper.sh"
source "$fleet/issuer.sh"

scratch=$(cd -- "${1:?supply an empty scratch directory}" && pwd)
[[ -z $(find "$scratch" -mindepth 1 -maxdepth 1 -print -quit) ]]
node=13f27657-81a7-8dd1-88c4-043353d85520
fixture_zone=euw1-az1
issued_zone=$fixture_zone
serial=1
mkdir "$scratch/store" "$scratch/runtime"
printf '%s\n' '{"cluster":"cell-a","registers_bucket":"log-registers","key_buckets":{"primary":"s3://keys","secondary":"s3://keys-replica","secondary_region":"eu-central-1"}}' > "$scratch/deployment.json"
openssl req -new -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 1 -subj '/CN=keeper-test-ca' \
    -addext 'basicConstraints=critical,CA:TRUE' -keyout "$scratch/ca-key.pem" -out "$scratch/ca.pem"

availability_zone_id() { printf '%s\n' "$fixture_zone"; }

issuer_request() {
    local request=$3
    jq -er .csr "$request" | openssl base64 -A -d > "$scratch/csr.der"
    openssl req -verify -inform DER -in "$scratch/csr.der" -noout -text |
        grep -F "URI:urn:logkeeper:zone:$fixture_zone" >/dev/null
    printf '%s\n' 'extendedKeyUsage=serverAuth,clientAuth' \
        "subjectAltName=URI:urn:logkeeper:node:$node,URI:urn:logkeeper:cluster:cell-a,URI:urn:logkeeper:group:keepers,URI:urn:logkeeper:zone:$issued_zone" \
        > "$scratch/leaf.ext"
    openssl x509 -req -inform DER -in "$scratch/csr.der" -CA "$scratch/ca.pem" -CAkey "$scratch/ca-key.pem" \
        -set_serial "$serial" -extfile "$scratch/leaf.ext" -days 1 -outform DER |
        openssl base64 -A | jq -Rs '{chain: [.] }'
}

state="$scratch/store/keeper"
id=$(prepare_keeper "$scratch/store" "$scratch/runtime" "$scratch/deployment.json" "$scratch/ca.pem" "$scratch/ca.pem" "$fixture_zone")
[[ $id == "$node" && $(cat "$state/id") == "$node" ]]
openssl pkey -in "$state/private-key.pem" -text_pub -noout | grep -Fx "ASN1 OID: prime256v1" >/dev/null
old_key=$(sha256sum "$state/private-key.pem")

serial=2
renew_certificate "$scratch/store" "$scratch/stopped-runtime" "$scratch/deployment.json" "$scratch/ca.pem" "$scratch/ca.pem" "$scratch/renew"
[[ $(openssl x509 -in "$state/certificate.pem" -noout -serial) == serial=02 ]]
[[ $(sha256sum "$state/private-key.pem") == "$old_key" && $(cat "$state/id") == "$node" ]]

serial=3
issued_zone=euw1-az2
if (renew_certificate "$scratch/store" "$scratch/stopped-runtime" "$scratch/deployment.json" "$scratch/ca.pem" "$scratch/ca.pem" "$scratch/renew"); then
    fail "Renewal installed a certificate for another zone"
fi
[[ $(openssl x509 -in "$state/certificate.pem" -noout -serial) == serial=02 ]]

printf '%s\n' '{
  "registers_bucket": "log-registers",
  "pool_bindings_bucket": "registers",
  "scopes": ["main"],
  "pool_register_prefix": "registers/rtdb/pool/",
  "pool_binding_suffix": "/pool-create/rtdb-identity/pool-domain/domain"
}' > "$scratch/registry.json"

aws() {
    local command=$2 item key="" prefix=""
    shift 2
    while (( $# )); do
        case "$1" in
            --prefix) prefix=$2; shift ;;
            --bucket) [[ $2 == registers ]] || fail "A pool binding was read in bucket $2"; shift ;;
            --key) key=$2; shift ;;
        esac
        item=$1
        shift
    done
    case "$command" in
        list-objects-v2)
            case "$prefix" in
                registers/rtdb/pool/)
                    jq -cn '$ARGS.positional | {CommonPrefixes: map({Prefix: ("registers/rtdb/pool/" + . + "/")})}' \
                        --args app unbound other-domain keepers
                    ;;
                */unbound/*) printf '%s\n' '{}' ;;
                *) jq -cn --arg prefix "$prefix" '{Contents: [{Key: $prefix}]}' ;;
            esac
            ;;
        get-object)
            case "$key" in
                */app/*) echo '{"format":1,"value":{"domain":"main"}}' > "$item" ;;
                */other-domain/*) echo '{"format":1,"value":{"domain":"other"}}' > "$item" ;;
                *) fail "Unexpected PoolDomain key: $key" ;;
            esac
            ;;
        *) fail "Unexpected AWS operation: $command" ;;
    esac
}

groups=$(discover_groups "$scratch/registry.json" "$scratch/runtime")
jq -e '. == [{scope: "main", group: "app"}]' <<< "$groups" >/dev/null
# A read that fails is no empty list, also where the caller tests for it.
for failing in list-objects-v2 get-object; do
    if groups_of_an_outage=$(
        eval "answering_$(declare -f aws)"
        aws() { [[ $2 != "$failing" ]] && answering_aws "$@"; }
        discover_groups "$scratch/registry.json" "$scratch/runtime"
    ); then
        fail "A failed $failing gave the groups $groups_of_an_outage"
    fi
done
render_config "$scratch/deployment.json" "$node" "$groups" '[fd00::1]:5448' |
    jq -e --argjson groups "$groups" '.advance_directory.groups == $groups and .hints.cluster == "cell-a" and .hints.bucket == "s3://log-registers" and .key_buckets.secondary == "s3://keys-replica"' >/dev/null

printf '%s\n' '{
  "cluster": "cell-a",
  "metrics_listen": "[::1]:9448",
  "metrics": {"region": "eu-west-1", "remote_write_url": "https://metrics.test/api/v1/remote_write"}
}' > "$scratch/metrics.json"
render_metrics_config "$scratch/metrics.json" "$node" "$fixture_zone" |
    jq -e --arg id "$node" --arg zone "$fixture_zone" '
        .scrape_configs == [{
            job_name: "logkeeper",
            static_configs: [{targets: ["[::1]:9448"], labels: {cell: "cell-a", zone: $zone, instance: $id}}]
        }] and .remote_write == [{url: "https://metrics.test/api/v1/remote_write", sigv4: {region: "eu-west-1"}}]' >/dev/null
