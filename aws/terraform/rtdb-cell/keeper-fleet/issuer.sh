# The keeper asks the RTDB issuer to certify its local key and its IMDSv2 AZ ID.
# The issuer authenticates the instance and decides the node, cell, pool and zone.

imds() {
    local token
    token=$(curl --disable -fsS --noproxy '*' --max-time 5 -X PUT \
        -H 'X-aws-ec2-metadata-token-ttl-seconds: 60' http://169.254.169.254/latest/api/token) || return
    curl --disable -fsS --noproxy '*' --max-time 5 -H "X-aws-ec2-metadata-token: $token" \
        "http://169.254.169.254/latest/meta-data/$1"
}

availability_zone_id() {
    local zone
    zone=$(imds placement/availability-zone-id) || fail "No availability zone ID in instance metadata"
    [[ ${#zone} -le 63 && $zone =~ ^[a-z]+[1-9][0-9]*-az[1-9][0-9]*$ ]] ||
        fail "Invalid availability zone ID: $zone"
    printf '%s\n' "$zone"
}

issuer_request() {
    local deployment=$1 ca=$2 request=$3 role region url credentials auth digest
    role=$(jq -er '.issuer.role' "$deployment")
    region=$(jq -er '.issuer.region' "$deployment")
    url=$(jq -er '.issuer.url' "$deployment")
    credentials=$(imds "iam/security-credentials/$role")
    # Keep temporary credentials out of the process arguments and out of files.
    auth=$(jq -er '
        select(.Code == "Success") |
        select(all(.AccessKeyId, .SecretAccessKey, .Token; type == "string" and length > 0)) |
        "user = " + ((.AccessKeyId + ":" + .SecretAccessKey) | @json),
        "header = " + (("x-amz-security-token: " + .Token) | @json)
    ' <<< "$credentials")
    digest=$(sha256sum "$request" | cut -d ' ' -f 1)
    curl --disable --config - --fail --silent --show-error --proto '=https' --max-time 30 \
        --cacert "$ca" --capath /etc/logkeeper \
        --aws-sigv4 "aws:amz:$region:lambda" \
        --header "x-amz-content-sha256: $digest" --header 'content-type: application/json' \
        --data-binary "@$request" "$url" <<< "$auth"
}

issue_keeper() {
    local deployment=$1 endpoint_ca=$2 work=$3 key=$4 zone=$5 output=$6 reply chain der
    mkdir -p "$work"
    openssl req -new -key "$key" -subj '/CN=keepers' -outform DER -out "$work/request.der" \
        -addext "subjectAltName=URI:urn:logkeeper:zone:$zone"
    openssl base64 -A -in "$work/request.der" | jq -Rs '{csr: .}' > "$work/request.json"
    reply=$(issuer_request "$deployment" "$endpoint_ca" "$work/request.json")
    chain=$(jq -er '
        .chain | select(type == "array" and length > 0) |
        select(all(.[]; type == "string" and length > 0)) | .[]
    ' <<< "$reply")
    while IFS= read -r der; do
        printf '%s' "$der" | openssl base64 -A -d | openssl x509 -inform DER -outform PEM
    done <<< "$chain" > "$output"
}

keeper_sans() {
    openssl x509 -in "$1" -noout -ext subjectAltName |
        sed '1d' | tr ',' '\n' | sed 's/^[[:space:]]*//; s/[[:space:]]*$//'
}

keeper_id() {
    local id
    id=$(keeper_sans "$1" | sed -n 's/^URI:urn:logkeeper:node://p') || return
    [[ $id =~ ^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$ &&
        $id != 00000000-0000-0000-0000-000000000000 ]] || fail "Invalid keeper node SAN"
    printf '%s\n' "$id"
}

verify_keeper() {
    local certificate=$1 key=$2 ca=$3 cell=$4 id=$5 zone=$6
    shift 6
    local actual expected issued_key local_key
    openssl verify -no-CApath -no-CAstore -CAfile "$ca" -untrusted "$certificate" \
        -purpose sslserver "$@" "$certificate" >/dev/null || return
    openssl verify -no-CApath -no-CAstore -CAfile "$ca" -untrusted "$certificate" \
        -purpose sslclient "$@" "$certificate" >/dev/null || return
    issued_key=$(openssl x509 -in "$certificate" -pubkey -noout) || return
    local_key=$(openssl pkey -in "$key" -pubout) || return
    [[ $issued_key == "$local_key" ]] || fail "The issued keeper certificate names another TLS key"
    actual=$(keeper_sans "$certificate" | LC_ALL=C sort) || return
    expected=$(printf '%s\n' "URI:urn:logkeeper:node:$id" "URI:urn:logkeeper:cell:$cell" \
        URI:urn:logkeeper:pool:keepers "URI:urn:logkeeper:zone:$zone" | LC_ALL=C sort)
    [[ $actual == "$expected" ]] || fail "The issued keeper certificate has unexpected SANs"
}
