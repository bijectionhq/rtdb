#!/usr/bin/env bash
# A keeper's instance is in service only once the keeper serves, and goes only
# on the keeper's own permission. Run on Linux
# with an empty scratch directory. No container, AWS call or systemd is used.
set -euo pipefail

fleet=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
source "$fleet/keeper.sh"

scratch=$(cd -- "${1:?supply an empty scratch directory}" && pwd)
[[ -z $(find "$scratch" -mindepth 1 -maxdepth 1 -print -quit) ]]
keeper=13f27657-81a7-8dd1-88c4-043353d85520
printf '%s\n' '{"cluster":"cell-a","registers_bucket":"log-registers","group_prefix":"cell-a-keepers-","drain_hook":"logkeeper-drain","launch_hook":"logkeeper-serves"}' \
    > "$scratch/deployment.json"

# The case's inputs: `target`, the state that the instance goes to;
# `permitted_at` and `accepted_at`, the turn from which the keeper permits and
# Auto Scaling has an action (0: never); `serves_at`, the turn from which the
# keeper serves; and `told_at`, the turn from which Auto Scaling takes that it
# serves, with `refusal` as its answer before. A case ends at `turns`, when the container exits with `exits`.
turns=6 exits=1 told_at=1 refusal="Could not connect to the endpoint"
exit_status() { echo "$exits"; }
turn() { wc -l < "$scratch/turns"; }
from() { (( $1 > 0 && $(turn) >= $1 )); }
sleep() { echo >> "$scratch/turns"; }
timeout() { shift; "$@"; }
systemd-notify() { echo "$*" >> "$scratch/notices"; }
imds() { printf '%s\n' "$target"; }
keeper_metrics() { if from "$serves_at"; then echo 'logkeeper_up 1'; else printf '%s\n' '# TYPE logkeeper_up gauge' 'logkeeper_up 0'; fi; }
container_running() { [[ ! -e $scratch/stopped ]] && (( $(turn) <= turns )); }
docker() {
    echo "docker $*" >> "$scratch/calls"
    case "$1" in
        exec)
            from "$permitted_at" || { echo "keeper $keeper may not go"; return 1; }
            printf '{"schema":"%s","keeper":"%s","may_leave":true,"segments":7}\n' "$schema" "$keeper" ;;
        stop) touch "$scratch/stopped" ;;
        kill) ;;
        *) fail "Unexpected docker call: $*" ;;
    esac
}
aws() {
    if [[ $* == *logkeeper-serves* ]]; then
        echo "aws $*" >> "$scratch/launches"
        from "$told_at" || { echo "$refusal"; return 1; }
        return
    fi
    echo "aws $*" >> "$scratch/calls"
    from "$accepted_at" || { echo "ValidationError: no active lifecycle action"; return 1; }
}

watch() {
    rm -f "$scratch/stopped"
    : > "$scratch/calls"
    : > "$scratch/launches"
    : > "$scratch/notices"
    echo > "$scratch/turns"
    (monitor_keeper "$scratch/deployment.json" i-1 euw1-az1 "$keeper") > "$scratch/out" 2>&1
}
schema=logkeeper/keeper-leave/v2
count() { grep -c -- "$1" "$scratch/calls" || :; }

# In service: nobody drains, asks or completes.
target=InService serves_at=1 permitted_at=1 accepted_at=1
if watch; then fail "The watch of a running keeper ended"; fi
[[ ! -s $scratch/calls ]]

# Auto Scaling hears once that this keeper serves, and not before it does.
[[ $(cat "$scratch/launches") == 'aws autoscaling complete-lifecycle-action --instance-id i-1 --lifecycle-hook-name logkeeper-serves --auto-scaling-group-name cell-a-keepers-euw1-az1 --lifecycle-action-result CONTINUE' ]]
serves_at=3
if watch; then fail "The watch of a running keeper ended"; fi
[[ $(wc -l < "$scratch/launches") == 1 && $(grep -c 'EXTEND_TIMEOUT_USEC' "$scratch/notices") == 2 ]]
[[ $(grep -c -- '--ready' "$scratch/notices") == 1 ]]
serves_at=1

# A failed call is repeated. A restarted keeper has no action, and stops asking.
told_at=3
if watch; then fail "The watch of a running keeper ended"; fi
[[ $(wc -l < "$scratch/launches") == 3 ]]
turns=20 told_at=0 refusal="An error occurred (ValidationError): No active Lifecycle Action found"
if watch; then fail "The watch of a running keeper ended"; fi
[[ $(wc -l < "$scratch/launches") == 12 ]]
turns=6 told_at=1

# Permitted: one drain, the question names this keeper, then CONTINUE, then the stop.
target=Terminated serves_at=1 permitted_at=3 accepted_at=1
watch
[[ $(count 'docker kill --signal USR1 logkeeper') == 1 ]]
[[ $(count "leave --cluster cell-a --keeper $keeper --bucket s3://log-registers ") == 3 ]]
[[ $(count 'aws autoscaling complete-lifecycle-action') == 1 ]]
grep -F -- '--instance-id i-1 --lifecycle-hook-name logkeeper-drain --auto-scaling-group-name cell-a-keepers-euw1-az1 --lifecycle-action-result CONTINUE' \
    "$scratch/calls" >/dev/null
[[ $(tail -n 1 "$scratch/calls") == 'docker stop --time 60 logkeeper' ]]

grep -F 'may go: Auto Scaling terminates this instance. 7 segments go on with two copies' "$scratch/out" >/dev/null
[[ $(count '--max-segments') == 0 ]]

# A limit of the deployment goes to the keeper's own check. Zero is a limit.
cp "$scratch/deployment.json" "$scratch/plain.json"
jq '.leave_max_segments = 0' "$scratch/plain.json" > "$scratch/deployment.json"
permitted_at=1
watch
[[ $(count '--max-segments 0') == 1 ]]
mv "$scratch/plain.json" "$scratch/deployment.json"

# An answer of another form is no permission.
schema=logkeeper/keeper-leave/v1
if watch; then fail "An answer of another form let the instance go"; fi
[[ $(count 'aws ') == 0 && $(count 'docker stop') == 0 ]]
schema=logkeeper/keeper-leave/v2

# A keeper whose disk hangs ends the unit with its own status, and nothing says that the disk is lost.
target=InService exits=75
watch && ended=0 || ended=$?
[[ $ended == 75 ]]
grep -F 'does not show that the disk is lost' "$scratch/out" >/dev/null
target=Terminated exits=1

# Refused: nothing is completed and the keeper is not stopped.
permitted_at=0
if watch; then fail "A refused keeper let its instance go"; fi
[[ $(count 'aws ') == 0 && $(count 'docker stop') == 0 ]]
[[ $(grep -c 'This instance stays' "$scratch/out") == 1 ]]

# Retained: the permission has no action to complete until an operator
# terminates the instance again. The keeper serves until then.
permitted_at=1 accepted_at=4
watch
[[ $(count 'aws autoscaling complete-lifecycle-action') == 4 && $(count 'docker stop') == 1 ]]

# Not serving yet: the drain signal would kill it.
serves_at=0 permitted_at=1 accepted_at=1
if watch; then fail "A keeper that never served let its instance go"; fi
[[ ! -s $scratch/calls && ! -s $scratch/launches ]]
[[ $(grep -c -- '--ready' "$scratch/notices") == 0 ]]

# A stop of the unit does not drain.
serves_at=1
rm -f "$scratch/stopped"
: > "$scratch/calls"
echo > "$scratch/turns"
stop_keeper
[[ $(cat "$scratch/calls") == 'docker stop --time 60 logkeeper' ]]
