#!/usr/bin/env bash
# Exercise the driver in a disposable workspace with stand-ins for all build tools.
set -euo pipefail
cd "$(dirname "$0")/.."
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
mkdir -p "$tmp/bin" "$tmp/lib" "$tmp/dev"
cp dev/pgo-build.sh "$tmp/dev/pgo-build.sh"
cd "$tmp"
export PATH="$PWD/bin:$PATH"
unset RUSTFLAGS CARGO_ENCODED_RUSTFLAGS LLVM_PROFDATA BOLT_FDATA
cat > bin/rustc <<'EOF'
#!/bin/sh
case "$1" in
    -vV) echo 'host: test-host' ;;
    --print) echo "$PWD/lib" ;;
esac
EOF
cat > bin/llvm-profdata <<'EOF'
#!/bin/sh
set -eu
[ "$1" = merge ] && [ "$2" = -o ] && [ -s "$4" ] || exit 1
echo merged > "$3"
EOF
cat > bin/cargo <<'EOF'
#!/usr/bin/env bash
set -eu
[[ "$*" == *"--locked --profile perf --target test-host"* ]]
[[ $CARGO_BUILD_JOBS == 2 && $CARGO_NET_GIT_FETCH_WITH_CLI == true ]]
flags=$CARGO_ENCODED_RUSTFLAGS
[[ $flags == *-Ctarget-cpu=native* ]]
if [[ $flags == *-Cprofile-generate=* ]]; then
    [[ $1 == test ]]
    echo "test result: ok. ${CASES:-1} passed"
    echo raw > "$LLVM_PROFILE_FILE"
    exit 0
else
    [[ $flags == *-Cprofile-use=* && $flags != *profile-generate* ]]
    profile=${flags#*profile-use=}
    [[ -s ${profile%%$'\x1f'*} ]]
    [[ "$*" == *"-p rtdb-cli --bin rtdb"* ]]
    while [[ $1 != --target-dir ]]; do shift; done
    mkdir -p "$2/test-host/perf"
    echo final > "$2/test-host/perf/rtdb"
    chmod +x "$2/test-host/perf/rtdb"
fi
EOF
chmod +x bin/*
driver=dev/pgo-build.sh
output=target/perf-artifacts/test-host/rtdb
"$driver" --pgo --native --thin-lto
grep -qx final "$output"
echo retained > "$output"
if CASES=0 "$driver" --pgo --native; then exit 1; fi
grep -qx retained "$output"
[[ -z $(find target -name '.build.*') ]]
echo 'echo Darwin' > bin/uname
chmod +x bin/uname
if "$driver" --bolt 2>error; then exit 1; fi
grep -q macOS error
