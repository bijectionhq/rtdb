#!/usr/bin/env bash
# The host launcher mounts the instance store, mints or
# loads the keeper's identity, writes the keeper config
# and runs the keeper container. `logkeeper-keeper renew` is the host's
# certificate renewer (SPEC §7.3), run by logkeeper-renew.service, and
# `logkeeper-keeper metrics` its metrics agent, run by logkeeper-metrics.service.
set -euo pipefail
shopt -s inherit_errexit
umask 077

fail() {
    echo "$*" >&2
    exit 1
}

# The keeper's memory holds segment keys and recent batches. No page of it
# reaches a disk: no swap, no core of a crashed process, no image of a crashed
# kernel and no hibernation. A host that keeps swap or a crash kernel starts
# no keeper.
keep_memory_off_disk() {
    systemctl mask --now swap.target
    swapoff -a
    [[ $(wc -l < /proc/swaps) -le 1 ]] || fail "The host keeps swap on"
    systemctl mask hibernate.target hybrid-sleep.target suspend-then-hibernate.target kdump.service
    systemctl stop kdump.service || true
    [[ $(cat /sys/kernel/kexec_crash_loaded 2>/dev/null || echo 0) == 0 ]] || fail "The host keeps a crash kernel loaded"
    sysctl -q -w 'kernel.core_pattern=|/bin/false'
}

mount_instance_store() {
    local destination=$1 devices device filesystem signatures stage_mount
    udevadm settle
    devices=$(lsblk --json --nodeps --paths --output NAME,TYPE,MODEL)
    device=$(jq -er '
        [.blockdevices[] | select(.type == "disk" and .model == "Amazon EC2 NVMe Instance Storage") | .name]
        | select(length == 1) | .[0]' <<< "$devices") ||
        fail "Expected exactly one EC2 NVMe instance-store disk"
    [[ $device =~ ^/dev/nvme[0-9]+n[0-9]+$ ]] || fail "Unexpected instance-store device: $device"

    mkdir -p "$destination"
    if ! findmnt --mountpoint "$destination" >/dev/null; then
        if findmnt --source "$device" >/dev/null; then
            fail "Instance store is mounted elsewhere: $device"
        fi
        [[ $(lsblk --noheadings --list --output TYPE "$device") == disk ]] ||
            fail "Instance store has a partition or dependent device: $device"
        filesystem=$(lsblk --noheadings --nodeps --output FSTYPE "$device")
        if [[ -z $filesystem ]]; then
            signatures=$(wipefs --noheadings --output TYPE "$device")
            [[ -z $signatures ]] || fail "Instance store has existing signatures: $device"
            mkfs.xfs -q -L logkeeper "$device"
        fi
        [[ $(blkid -p -s LABEL -o value "$device") == logkeeper ]] ||
            fail "Instance store is missing the logkeeper filesystem label: $device"
        mount -t xfs -o nodev,nosuid,noexec "$device" "$destination"
    fi
    stage_mount=$(findmnt --noheadings --output SOURCE,FSTYPE --mountpoint "$destination")
    [[ $stage_mount == "$device xfs" ]] || fail "Keeper data path is not the local XFS instance store"
}

# `certificate`'s notBefore and notAfter, in Unix seconds (GNU date).
certificate_window() {
    local certificate=$1 start end
    start=$(date -d "$(openssl x509 -in "$certificate" -noout -startdate | cut -d= -f2)" +%s)
    end=$(date -d "$(openssl x509 -in "$certificate" -noout -enddate | cut -d= -f2)" +%s)
    printf '%s %s\n' "$start" "$end"
}

# When `certificate` is renewed, in Unix seconds: two thirds of its lifetime
# (`RENEW_AT`), plus up to a twelfth (`RENEW_JITTER`). The draw is seeded by
# the certificate's own bytes, so it does not move when the renewer restarts,
# and differs between keepers. That puts it between 2/3 and 3/4, before the
# keeper reports `Expiring` at 5/6.
renewal_point() {
    local certificate=$1 window start end lifetime seed
    window=$(certificate_window "$certificate")
    read -r start end <<< "$window"
    lifetime=$(( end - start ))
    seed=$(openssl x509 -in "$certificate" -outform DER | sha256sum | cut -c1-12)
    printf '%s\n' $(( start + lifetime * 2 / 3 + 16#$seed % (lifetime / 12 + 1) ))
}

# Seconds from `now` until `certificate` is due for renewal (0 once due).
renewal_delay() {
    local certificate=$1 now=$2 point
    point=$(renewal_point "$certificate")
    printf '%s\n' $(( point > now ? point - now : 0 ))
}

# Seconds before retrying after `failures` failed renewals in a row: 1 minute,
# doubling up to 30 minutes, plus up to half of that at random (`random`,
# default $RANDOM, is the draw).
retry_delay() {
    local failures=$1 random=${2:-$RANDOM} base=60 step
    for (( step = 1; step < failures && base < 1800; step++ )); do
        base=$(( base * 2 ))
    done
    base=$(( base > 1800 ? 1800 : base ))
    printf '%s\n' $(( base + random % (base / 2 + 1) ))
}

# Copy the persisted certificate into the runtime directory the running
# keeper reloads from, atomically (write, then rename), if it is running.
# Callers hold the identity lock.
publish_certificate() {
    local state=$1 runtime=$2
    [[ -d $runtime ]] || return 0
    install -m 0440 -g 10001 "$state/certificate.pem" "$runtime/.certificate.pem.new"
    mv -f "$runtime/.certificate.pem.new" "$runtime/certificate.pem"
}

# Issue over the persisted key and the instance's actual zone, then replace
# the certificate atomically. Keep the old credential if any check fails.
renew_certificate() {
    local store=$1 runtime=$2 deployment=$3 ca=$4 endpoint_ca=$5 work=$6
    local state="$store/keeper" id zone cell lock
    exec {lock}>"$state/.lock"
    flock "$lock"
    read -r id < "$state/id"
    zone=$(availability_zone_id)
    cell=$(jq -er '.cell' "$deployment")
    verify_keeper "$state/certificate.pem" "$state/private-key.pem" "$ca" "$cell" "$id" "$zone" -no_check_time
    issue_keeper "$deployment" "$endpoint_ca" "$work" "$state/private-key.pem" "$zone" "$work/renewed.pem"
    verify_keeper "$work/renewed.pem" "$state/private-key.pem" "$ca" "$cell" "$id" "$zone"
    cp "$work/renewed.pem" "$state/certificate.pem.new"
    sync "$state/certificate.pem.new"
    mv -f "$state/certificate.pem.new" "$state/certificate.pem"
    sync "$state"
    publish_certificate "$state" "$runtime"
    exec {lock}>&-
    echo "Renewed the certificate of keeper $id" >&2
}

# One renewal attempt, as its own process so that `set -e` holds whatever
# the caller's context. Exits non-zero if the attempt failed.
renew_once() {
    local deployment=/etc/logkeeper/deployment.json
    # shellcheck source=issuer.sh
    source /usr/local/lib/logkeeper/issuer.sh
    renew_certificate /mnt/logkeeper /run/logkeeper "$deployment" /etc/logkeeper/ca.pem \
        /etc/logkeeper/issuer-https-ca.pem /run/logkeeper-renew
}

# The host's renewer (logkeeper-renew.service): sleep until the certificate's
# renewal point, renew, and retry failures with backoff until one succeeds.
# It wakes at least hourly, so a certificate replaced meanwhile (a new keeper
# after a lost disk) is rescheduled. It never stops or restarts the keeper:
# while renewal fails the keeper serves its current certificate, and refuses
# handshakes and signs nothing once that expires (EG2).
renew_loop() {
    local certificate=/mnt/logkeeper/keeper/certificate.pem failures=0 delay point last=""
    while :; do
        if [[ ! -f $certificate ]]; then
            # The keeper's first start mints its identity.
            sleep 60
            continue
        fi
        delay=$(renewal_delay "$certificate" "$(date +%s)")
        if (( delay > 0 )); then
            point=$(renewal_point "$certificate")
            if [[ $point != "$last" ]]; then
                echo "Keeper certificate renewal due at $(date -u -d "@$point" +%FT%TZ)"
                last=$point
            fi
            sleep $(( delay < 3600 ? delay : 3600 ))
            continue
        fi
        if "${BASH_SOURCE[0]}" renew-once; then
            failures=0
            continue
        fi
        failures=$(( failures + 1 ))
        delay=$(retry_delay "$failures")
        echo "Keeper certificate renewal failed ($failures in a row); retrying in ${delay}s" >&2
        sleep "$delay"
    done
}

# The keeper's CA-issued TLS identity is its only signing key: it serves and
# calls over mTLS with it and signs fence replies with it (there is no
# separate fence key). Its key and WAL live on the instance store.
# Prints the UUID that the issuer certifies for this instance.
prepare_keeper() {
    local store=$1 runtime=$2 deployment=$3 ca=$4 endpoint_ca=$5 zone=$6
    local state="$store/keeper" pending="$store/.pending" id cell existing lock
    cell=$(jq -er '.cell' "$deployment")

    if [[ ! -e $state ]]; then
        existing=$(find "$store" -mindepth 1 -maxdepth 1 ! -name .pending -print -quit)
        [[ -z $existing ]] || fail "Instance store has data without a keeper identity"
        mkdir -p "$pending/data"
        if [[ ! -f $pending/private-key.pem ]]; then
            openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$pending/private-key.pem.new" 2>/dev/null
            mv "$pending/private-key.pem.new" "$pending/private-key.pem"
        fi
        issue_keeper "$deployment" "$endpoint_ca" "$runtime" "$pending/private-key.pem" "$zone" "$pending/certificate.pem"
        id=$(keeper_id "$pending/certificate.pem")
        verify_keeper "$pending/certificate.pem" "$pending/private-key.pem" "$ca" "$cell" "$id" "$zone"
        printf '%s\n' "$id" > "$pending/id"
        mv "$pending" "$state"
    else
        [[ -d $state/data ]] || fail "Keeper identity exists but its data directory is missing"
        read -r id < "$state/id"
        # Restart during an issuer outage can reuse the identity. The keeper
        # itself refuses to use an expired credential while renewal retries.
        verify_keeper "$state/certificate.pem" "$state/private-key.pem" "$ca" "$cell" "$id" "$zone" -no_check_time
    fi
    exec {lock}>"$state/.lock"
    flock "$lock"
    cp "$state/certificate.pem" "$runtime/certificate.pem"
    cp "$state/private-key.pem" "$runtime/private-key.pem"
    cp "$ca" "$runtime/ca.pem"
    # Public historical anchors share the read-only mount, never the TLS bundle.
    local count i
    count=$(jq -er '(.retired_ca // []) | length' "$deployment")
    for ((i = 1; i <= count; i++)); do
        install -m 0444 "$(dirname "$ca")/retired-ca-$i.pem" "$runtime/retired-ca-$i.pem"
    done
    exec {lock}>&-

    # Make the identity durable before serving it.
    sync -f "$store"
    printf '%s\n' "$id"
}

# The pinned server loads its pool allowlist on startup. PoolDomain is the
# durable source, in RTDB's own registers bucket; neither the launch template nor the role names any pool.
# The caller asks again after a failure, and Bash ignores `errexit` in such a
# condition. So each step that can fail returns here: a list that was not read
# must never look like an empty one.
discover_pools() {
    local deployment=$1 work=$2 bucket prefix suffix domain prefixes pool key found
    bucket=$(jq -er '.pool_bindings_bucket' "$deployment") &&
        prefix=$(jq -er '.pool_register_prefix' "$deployment") &&
        suffix=$(jq -er '.pool_binding_suffix' "$deployment") &&
        domain=$(jq -er '.storage_domain' "$deployment") || return 1
    prefixes=$(aws s3api list-objects-v2 --bucket "$bucket" --prefix "$prefix" --delimiter / --output json |
        jq -r '.CommonPrefixes[]?.Prefix') || return 1
    : > "$work/pools.jsonl" || return 1
    while IFS= read -r pool; do
        pool=${pool#"$prefix"}
        pool=${pool%/}
        [[ $pool =~ ^[a-z0-9-]{1,63}$ ]] || continue
        case "$pool" in control|ingress|keepers) continue ;; esac
        key="$prefix$pool$suffix"
        found=$(aws s3api list-objects-v2 --bucket "$bucket" --prefix "$key" --delimiter / --output json |
            jq -r --arg key "$key" 'any(.Contents[]?; .Key == $key)') || return 1
        [[ $found == true ]] || continue
        aws s3api get-object --bucket "$bucket" --key "$key" "$work/pool-binding.json" >/dev/null || return 1
        jq -c --arg domain "$domain" --arg name "$pool" '
            if .format != 1 or (.value.domain | type) != "string" then error("Invalid PoolDomain binding")
            elif .value.domain == $domain then {domain: $domain, name: $name}
            else null end
        ' "$work/pool-binding.json" >> "$work/pools.jsonl" || return 1
    done <<< "$prefixes"
    jq -sc 'map(select(. != null)) | sort_by(.name)' "$work/pools.jsonl"
}

# The keeper's configuration (`logkeeper_server::Config`,
# deny_unknown_fields) from the pool's deployment and this keeper's UUID and
# addresses (no zone: the keeper's zone is its certificate's; one or
# more `[ipv6]:port`, every one it is reachable at; member networking is
# IPv6 only, R128, and the keeper refuses any IPv4 address):
# - `data`: the WAL (`<data>/segments`) on the instance store;
# - its TLS identity, which also signs fence replies;
# - `hints`: its hint under `hint/<cell>/` in Logkeeper's registers bucket,
#   from which nodes choose segment members;
# - `key_buckets`: where it reads that a segment's key is retired, before a drop;
# - `quiet_ms` (the cell's writer silence `q`, not below the nodes'),
#   `segment_expiry_secs` (at least 60 × q) and `capacity`.
render_config() {
    local deployment=$1 id=$2 pools=$3 addresses
    shift 3
    (( $# > 0 )) || fail "render_config needs at least one address"
    addresses=$(jq -cn '$ARGS.positional' --args "$@")
    jq -e --arg keeper "$id" --argjson addresses "$addresses" --argjson pools "$pools" '{
        keeper: $keeper,
        listen,
        metrics_listen,
        data: "/var/lib/logkeeper/data",
        certificate: "/etc/logkeeper/certificate.pem",
        private_key: "/etc/logkeeper/private-key.pem",
        ca: "/etc/logkeeper/ca.pem",
        retired_ca: (.retired_ca // []),
        quiet_ms,
        capacity,
        segment_expiry_secs,
        hints: {
            cell,
            bucket: ("s3://" + .registers_bucket),
            advertise: $addresses,
            ttl_secs: .hint_ttl_secs
        },
        key_buckets
    } + (if ($pools | length) == 0 then {} else {
        advance_directory: {pools: $pools}
    } end)' "$deployment"
}

pull_image() {
    local deployment=$1 image=$2 scratch=$3 registry auth
    registry=$(jq -er '.registry' "$deployment")
    [[ ${image%%/*} == "$registry" && $image =~ @sha256:[0-9a-f]{64}$ ]] ||
        fail "Expected a digest-pinned image from $registry"
    if ! docker image inspect "$image" >/dev/null 2>&1; then
        auth=$(mktemp -d "$scratch/docker.XXXXXX")
        aws ecr get-login-password | docker --config "$auth" login --username AWS --password-stdin "$registry"
        docker --config "$auth" pull "$image"
        rm -rf "$auth"
    fi
}

keeper_metrics() {
    local deployment=$1 endpoint
    endpoint=$(jq -er '.metrics_listen' "$deployment")
    curl --disable -gfsS --noproxy '*' --max-time 3 "http://$endpoint/metrics"
}

# Whether the keeper whose metrics are `$1` serves. One whose start waits
# answers scrapes too, with 0.
keeper_serves() {
    grep -qx 'logkeeper_up 1' <<< "$1"
}

# Tells systemd that this start waits for something outside the host, so that
# `TimeoutStartSec` ends only a start that hangs. A new process would wait too.
start_waits() {
    systemd-notify EXTEND_TIMEOUT_USEC=60000000 STATUS="Not serving: $1"
}

# The metrics agent's configuration (Prometheus reads JSON as YAML): the
# keeper's loopback endpoint as job `logkeeper`. Every host has the same
# target, so `instance` is the keeper's UUID, and `zone` its AZ ID.
render_metrics_config() {
    local deployment=$1 id=$2 zone=$3
    jq -e --arg id "$id" --arg zone "$zone" '{
        global: {scrape_interval: "15s"},
        scrape_configs: [{
            job_name: "logkeeper",
            static_configs: [{targets: [.metrics_listen], labels: {cell, zone: $zone, instance: $id}}]
        }],
        remote_write: [{url: .metrics.remote_write_url, sigv4: {region: .metrics.region}}]
    }' "$deployment"
}

# The host's metrics agent (logkeeper-metrics.service). It listens on
# loopback only and shares nothing with the keeper but the host's network,
# so neither its failure nor its receiver's touches the keeper.
run_metrics_agent() {
    local state=/mnt/logkeeper/keeper runtime=/run/logkeeper-metrics deployment=/etc/logkeeper/deployment.json
    local region image id zone
    region=$(jq -er '.region' "$deployment")
    export AWS_REGION="$region" AWS_DEFAULT_REGION="$region" AWS_PAGER=""
    # The keeper's first start mints its identity.
    while [[ ! -f $state/id ]]; do sleep 10; done
    read -r id < "$state/id"
    # shellcheck source=issuer.sh
    source /usr/local/lib/logkeeper/issuer.sh
    zone=$(availability_zone_id)
    image=$(jq -er '.metrics.image' "$deployment")
    pull_image "$deployment" "$image" "$runtime"
    render_metrics_config "$deployment" "$id" "$zone" > "$runtime/prometheus.json"
    chmod 0444 "$runtime/prometheus.json"
    exec docker run --rm --name logkeeper-metrics --pull never --read-only --cap-drop ALL --memory 512m \
        --log-driver none --security-opt no-new-privileges --network host \
        --tmpfs /agent:rw,noexec,nosuid,nodev,size=256m,mode=1777 \
        --mount "type=bind,source=$runtime/prometheus.json,target=/etc/prometheus/prometheus.json,readonly" \
        "$image" --agent --config.file=/etc/prometheus/prometheus.json --storage.agent.path=/agent \
        --web.listen-address='[::1]:9090'
}

container_running() {
    [[ $(docker inspect --format '{{.State.Running}}' logkeeper 2>/dev/null) == true ]]
}

# How the stopped container exited.
exit_status() {
    docker inspect --format '{{.State.ExitCode}}' logkeeper 2>/dev/null
}

# Ends the unit with the keeper's own status. 75 and 74 say that its store
# stopped, which does not show that the disk is lost, so systemd starts the
# keeper again on the same disk and nobody may replace it for this.
report_exit() {
    local status
    status=$(exit_status) || status=1
    case "$status" in
        75) echo "The keeper's disk hangs. That does not show that the disk is lost: do not empty or replace it. Reboot the host if it still hangs" >&2 ;;
        74) echo "The keeper's store stopped. That does not show that the disk is lost: do not empty or replace it. The keeper's log has the reason" >&2 ;;
        *) echo "Logkeeper container exited with status $status" >&2 ;;
    esac
    [[ $status =~ ^[1-9][0-9]*$ ]] || status=1
    exit "$status"
}

# A stop keeps the disk, and the next start serves it again. It must not drain:
# a drained keeper soon states that it may go, and it stays drained after that.
stop_keeper() {
    container_running || return 0
    docker stop --time 60 logkeeper >/dev/null
}

# Whether keeper `id` states that its disk may go: each segment it holds keeps
# its two other members (Logkeeper's operator guide, "Ask whether a keeper may
# go"). Any failure means no. Prints how many segments go on with two copies
# at most until they roll, or the reason. With `leave_max_segments` more
# segments than that are a refusal.
may_leave() {
    local deployment=$1 id=$2 cell bucket most answer
    local -a limit=()
    cell=$(jq -er '.cell' "$deployment") &&
        bucket=$(jq -er '.registers_bucket' "$deployment") &&
        most=$(jq -r '.leave_max_segments // empty' "$deployment") || return 1
    [[ -z $most ]] || limit=(--max-segments "$most")
    answer=$(timeout 10 docker exec logkeeper /usr/local/bin/logkeeper leave --cell "$cell" --keeper "$id" \
        --bucket "s3://$bucket" --certificate /etc/logkeeper/certificate.pem \
        --private-key /etc/logkeeper/private-key.pem --ca /etc/logkeeper/ca.pem "${limit[@]}" 2>&1) ||
        { printf '%s\n' "$answer"; return 1; }
    tail -n 1 <<< "$answer" | jq -er --arg id "$id" '
        select(.schema == "logkeeper/keeper-leave/v2" and .keeper == $id and .may_leave == true)
        | .segments | select(type == "number")' 2>/dev/null ||
        { printf 'Unexpected answer of logkeeper leave: %s\n' "$answer"; return 1; }
}

# Starts the keeper's image on the rendered configuration, with the given
# arguments in place of the image's own.
#
# Host networking: the keeper gets its S3 credentials from the
# instance metadata service (whose hop limit stays 1) and listens on the
# host's ports.
run_keeper() {
    local deployment=$1 runtime=$2 store=$3 image=$4 stream=$5 region log_group last_exit
    shift 5
    region=$(jq -er '.region' "$deployment") && log_group=$(jq -er '.log_group' "$deployment") || return 1
    # What logkeeper.service noted when the last process ended. A host that just
    # booted has none.
    last_exit=$(cat /run/logkeeper-last-exit 2>/dev/null) || last_exit=""
    docker run --detach --name logkeeper --pull never --read-only --cap-drop ALL \
        --log-driver awslogs --log-opt "awslogs-region=$region" --log-opt "awslogs-group=$log_group" \
        --log-opt "awslogs-stream=$stream" --log-opt mode=non-blocking \
        --security-opt no-new-privileges --network host \
        --mount "type=bind,source=$store/keeper/data,target=/var/lib/logkeeper" \
        --mount "type=bind,source=$runtime,target=/etc/logkeeper,readonly" \
        --env "AWS_REGION=$region" \
        --env "LOGKEEPER_LAST_EXIT=$last_exit" \
        "$image" "$@" >/dev/null
}

# Waits until the registers bucket answers, with the arguments of
# `run_keeper`. The keeper cannot be configured before that, so the image runs
# in the mode that opens no store and only publishes that this keeper does not
# serve, and for which bucket.
await_register() {
    echo "Cannot read the pools of this cell: waiting for the registers bucket" >&2
    run_keeper "$@" /etc/logkeeper/keeper.json --await-register
    while container_running; do
        start_waits "waiting for the registers bucket"
        sleep 5
    done
    docker rm --force logkeeper >/dev/null
}

# Tells Auto Scaling that this keeper serves. Until then its instance is
# `Pending:Wait`, so an instance refresh waits for it and takes no other keeper.
# Fails while Auto Scaling has to be told again. After a restart there is no
# action any more, which the caller finds by asking a few times.
complete_launch() {
    local instance=$1 hook=$2 group=$3
    timeout 10 aws autoscaling complete-lifecycle-action --instance-id "$instance" \
        --lifecycle-hook-name "$hook" --auto-scaling-group-name "$group" \
        --lifecycle-action-result CONTINUE 2>&1
}

# Watches the keeper. Tells Auto Scaling once it serves, and lets Auto Scaling
# terminate the instance only once the keeper has said that it may go. The host
# never says anything else: after
# a refusal, or if the host is dead, the lifecycle hook times out and the group
# retains the instance. A retained keeper goes on serving, drained. When an
# operator terminates it again, the new lifecycle action gets the answer.
monitor_keeper() {
    local deployment=$1 instance=$2 zone=$3 id=$4 group hook launch metrics lifecycle answer segments said=""
    local ready=0 draining=0 launched=0 refused=0
    group=$(jq -er '.group_prefix' "$deployment")$zone
    hook=$(jq -er '.drain_hook' "$deployment")
    launch=$(jq -er '.launch_hook' "$deployment")
    while container_running; do
        if metrics=$(keeper_metrics "$deployment" 2>/dev/null); then
            if (( ready == 0 )) && keeper_serves "$metrics"; then
                systemd-notify --ready STATUS="Serving"
                ready=1
            elif (( ready == 0 )); then
                start_waits "the start of the keeper waits, and its metrics and log say for what"
            fi
            systemd-notify WATCHDOG=1
        fi
        if (( ready == 1 && launched == 0 )); then
            if answer=$(complete_launch "$instance" "$launch" "$group"); then
                echo "Keeper $id serves: Auto Scaling puts this instance in service"
                launched=1
            elif [[ $answer != *ValidationError* ]]; then
                echo "Auto Scaling was not told that keeper $id serves, trying again: $answer" >&2
            elif (( ++refused >= 12 )); then
                launched=1
            fi
        fi
        # Before it serves, the keeper has no handler for the drain signal.
        if (( ready == 1 )) && lifecycle=$(imds autoscaling/target-lifecycle-state 2>/dev/null) &&
            [[ $lifecycle == Terminated ]]; then
            if (( draining == 0 )); then
                docker kill --signal USR1 logkeeper >/dev/null
                draining=1
                systemd-notify STATUS="Draining for Auto Scaling"
            fi
            if answer=$(may_leave "$deployment" "$id"); then
                segments=$answer
                # This fails while the instance is retained: it has no
                # lifecycle action then.
                if answer=$(timeout 10 aws autoscaling complete-lifecycle-action --instance-id "$instance" \
                    --lifecycle-hook-name "$hook" --auto-scaling-group-name "$group" \
                    --lifecycle-action-result CONTINUE 2>&1); then
                    echo "Keeper $id may go: Auto Scaling terminates this instance. $segments segments go on with two copies at most until they roll"
                    # The stop can outlast the unit's watchdog.
                    systemd-notify WATCHDOG=1 WATCHDOG_USEC=90000000
                    stop_keeper
                    return
                fi
                answer="Keeper $id may go, but no lifecycle action took it: $answer"
            fi
            if [[ $answer != "$said" ]]; then
                echo "This instance stays: $answer" >&2
                said=$answer
            fi
        fi
        sleep 5
    done
    report_exit
}

start_keeper() {
    local store=/mnt/logkeeper runtime=/run/logkeeper deployment=/etc/logkeeper/deployment.json
    local region image id zone port ipv6 mac instance pools
    local -a keeper
    # shellcheck source=issuer.sh
    source /usr/local/lib/logkeeper/issuer.sh
    keep_memory_off_disk

    region=$(jq -er '.region' "$deployment")
    export AWS_REGION="$region" AWS_DEFAULT_REGION="$region" AWS_PAGER=""
    image=$(jq -er '.image' "$deployment") || fail "Missing keeper image in launch configuration"
    pull_image "$deployment" "$image" "$runtime"

    mount_instance_store "$store"
    zone=$(availability_zone_id)
    id=$(prepare_keeper "$store" "$runtime" "$deployment" /etc/logkeeper/ca.pem /etc/logkeeper/issuer-https-ca.pem "$zone")
    port=$(jq -er '.port' "$deployment")
    # IPv6 only (R128): advertise the interface's IPv6 address and nothing
    # else; the instance's IPv4 address is a local NAT block shared by every
    # member and is never advertised. A keeper without IPv6 does not start.
    mac=$(imds mac) || fail "No MAC address in instance metadata"
    ipv6=$(imds "network/interfaces/macs/$mac/ipv6s" | head -n 1) ||
        fail "No IPv6 address in instance metadata"
    [[ $ipv6 == *:* && $ipv6 != *.* ]] || fail "A keeper needs an IPv6 address"
    render_config "$deployment" "$id" '[]' "[$ipv6]:$port" > "$runtime/keeper.json"

    # Operators find a keeper's UUID on its instance.
    instance=$(imds instance-id)
    aws ec2 create-tags --resources "$instance" \
        --tags "Key=LogkeeperId,Value=$id" "Key=LogkeeperRunning,Value=$image" >/dev/null
    echo "Keeper $id in $zone at [$ipv6]:$port on $image"

    chown 10001:10001 "$store/keeper/data"
    chgrp 10001 "$runtime" "$runtime/"{certificate.pem,private-key.pem,ca.pem,keeper.json}
    chmod 0750 "$runtime"
    chmod 0440 "$runtime/"{certificate.pem,private-key.pem,ca.pem,keeper.json}

    keeper=("$deployment" "$runtime" "$store" "$image" "$zone/$instance")
    until pools=$(discover_pools "$deployment" "$runtime"); do
        await_register "${keeper[@]}"
        sleep 5
    done
    render_config "$deployment" "$id" "$pools" "[$ipv6]:$port" > "$runtime/keeper.json"
    run_keeper "${keeper[@]}"
    monitor_keeper "$deployment" "$instance" "$zone" "$id"
}

if [[ ${BASH_SOURCE[0]} == "$0" ]]; then
    case "${1:-}" in
        "") start_keeper ;;
        stop) stop_keeper ;;
        renew) renew_loop ;;
        renew-once) renew_once ;;
        metrics) run_metrics_agent ;;
        *) fail "Usage: $0 [stop | renew | renew-once | metrics]" ;;
    esac
fi
