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
printf '%s\n' '{"cluster":"cell-a","registers_bucket":"log-registers","key_buckets":{"scopes":{"main":{"primary":"s3://keys","secondary":"s3://keys-replica","secondary_region":"eu-central-1"}}},"quotas":{"keeper_percent":10,"scope_percent":100,"group_percent":null}}' > "$scratch/deployment.json"
openssl req -new -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 1 -subj '/CN=keeper-test-ca' \
    -addext 'basicConstraints=critical,CA:TRUE' -keyout "$scratch/ca-key.pem" -out "$scratch/ca.pem"

availability_zone_id() { printf '%s\n' "$fixture_zone"; }

issuer_request() {
    local request=$3
    jq -er .csr "$request" | openssl base64 -A -d > "$scratch/csr.der"
    openssl req -verify -inform DER -in "$scratch/csr.der" -noout -text |
        grep -F "URI:urn:logkeeper:zone:$fixture_zone" >/dev/null
    printf '%s\n' 'extendedKeyUsage=serverAuth,clientAuth' \
        "subjectAltName=URI:urn:logkeeper:node:$node,URI:urn:logkeeper:cluster:cell-a,URI:urn:logkeeper:role:keeper,URI:urn:logkeeper:zone:$issued_zone" \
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

render_config "$scratch/deployment.json" "$node" '[fd00::1]:5448' |
    jq -e '.quotas == {keeper_percent: 10, scope_percent: 100} and .hints.cluster == "cell-a" and .hints.bucket == "s3://log-registers" and .hints.advertise == ["[fd00::1]:5448"] and .key_buckets.scopes.main.secondary == "s3://keys-replica" and (has("advance_directory") | not)' >/dev/null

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
