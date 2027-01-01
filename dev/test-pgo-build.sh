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
    -vV) echo "host: $TEST_HOST" ;;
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
[[ "$*" == *"--locked --profile perf --target $TEST_HOST"* ]]
[[ $CARGO_BUILD_JOBS == 2 && $CARGO_NET_GIT_FETCH_WITH_CLI == true ]]
flags=$CARGO_ENCODED_RUSTFLAGS
[[ $flags == *-Ctarget-cpu=native* && $flags == *tokio_unstable* && $flags != *"$PWD"* ]]
[[ $flags == *aes_armv8* ]]
if [[ $TEST_HOST == aarch64-unknown-linux-gnu ]]; then
    [[ $flags == *-Cforce-frame-pointers=yes* ]]
else
    [[ $flags != *-Cforce-frame-pointers* ]]
fi
if [[ $flags == *-Cprofile-generate=* ]]; then
    [[ $1 == test && $LLVM_PROFILE_FILE == "$PWD/target/"* ]]
    echo "$*" >> training
    echo "test result: ok. ${CASES:-1} passed"
    echo raw > "$LLVM_PROFILE_FILE"
    exit 0
else
    [[ $flags == *-Cprofile-use=* && $flags != *profile-generate* ]]
    profile=${flags#*profile-use=}
    [[ -s ${profile%%$'\x1f'*} ]]
    [[ "$*" == *"-p rtdb-cli --bin rtdb"* ]]
    while [[ $1 != --target-dir ]]; do shift; done
    mkdir -p "$2/$TEST_HOST/perf"
    echo final > "$2/$TEST_HOST/perf/rtdb"
    chmod +x "$2/$TEST_HOST/perf/rtdb"
fi
EOF
chmod +x bin/*
driver=dev/pgo-build.sh
for TEST_HOST in aarch64-apple-darwin aarch64-unknown-linux-gnu; do
    export TEST_HOST
    output=target/perf-artifacts/$TEST_HOST/rtdb
    : > training
    "$driver" --pgo --native --thin-lto
    grep -qx final "$output"
    grep -q -- '-p rtdb-query --lib -- profile_full_block_order --ignored' training
    grep -q -- '-p rtdb-query --lib -- profile_top_100_order --ignored' training
    grep -q -- '-p rtdb-query --test scan --' training
    grep -q -- '-p rtdb-writer --lib -- disjoint_writer_throughput --ignored' training
done
echo retained > "$output"
if CASES=0 "$driver" --pgo --native; then exit 1; fi
grep -qx retained "$output"
[[ -z $(find target -name '.build.*') ]]
echo 'echo Darwin' > bin/uname
chmod +x bin/uname
if "$driver" --bolt 2>error; then exit 1; fi
grep -q macOS error
