#!/usr/bin/env bash
# Build a host artifact without instrumenting build scripts or proc macros.
set -euo pipefail
cd "$(dirname "$0")/.."
export CARGO_NET_GIT_FETCH_WITH_CLI=true CARGO_BUILD_JOBS=2
usage() { echo "Usage: $0 [--thin-lto] [--native] [--pgo] [--bolt]"; }
die() { echo "$*" >&2; exit 1; }

native=false pgo=false bolt=false
for option in "$@"; do
    case "$option" in
        --thin-lto) export CARGO_PROFILE_PERF_LTO=thin ;; # Already the profile default.
        --native) native=true ;;
        --pgo) pgo=true ;;
        --bolt) bolt=true ;;
        -h|--help) usage; exit 0 ;;
        *) usage >&2; exit 2 ;;
    esac
done

if $bolt; then
    [[ $(uname -s) == Linux ]] || die "BOLT requires Linux ELF. Omit --bolt on macOS."
    command -v llvm-bolt >/dev/null || die "Install llvm-bolt or omit --bolt."
    [[ -z ${BOLT_FDATA:-} || -s $BOLT_FDATA ]] || die "Missing or empty BOLT_FDATA."
fi
host=$(rustc -vV | sed -n 's/^host: //p')
[[ -n $host ]] || die "Cannot determine rustc host."
if $pgo; then
    libdir=$(rustc --print target-libdir --target "$host")
    profdata=${LLVM_PROFDATA:-"$libdir/../bin/llvm-profdata"}
    command -v "$profdata" >/dev/null ||
        die "Run rustup component add llvm-tools-preview or set LLVM_PROFDATA to a matching executable."
fi

# CARGO_ENCODED_RUSTFLAGS replaces Cargo config. Keep the workspace host flags.
[[ -z ${RUSTFLAGS:-}${CARGO_ENCODED_RUSTFLAGS:-} ]] || die "Unset ambient Rust flags for this build."
flags=(--cfg tokio_unstable)
case "$host" in
    aarch64-apple-darwin) flags+=(--cfg aes_armv8) ;;
    aarch64-unknown-linux-gnu) flags+=(-Cforce-frame-pointers=yes --cfg aes_armv8) ;;
esac
$native && flags+=(-Ctarget-cpu=native)
$bolt && flags+=(-Clink-arg=-Wl,--emit-relocs)
workspace_flags() {
    local IFS=$'\x1f'
    export CARGO_ENCODED_RUSTFLAGS="${flags[*]}"
}

# Dependencies can compile in the Cargo registry, where a workspace-relative
# profile cannot be opened. Keep them on their ordinary flags. Separate
# launcher names give Cargo distinct fingerprints for the two sets of objects.
profile_workspace() {
    export RUSTC_WORKSPACE_WRAPPER="$work/$1"
    cat > "$RUSTC_WORKSPACE_WRAPPER" <<'DRIVER'
#!/bin/sh
set -eu
case ${1:-} in -*) exec "${RUSTC:-rustc}" "$@" ;; esac
case " $* " in
    *" --target "*|*" --target="*)
        dir=${0%/*}
        profile=${dir#"$PWD/"}
        case ${0##*/} in
            record) set -- "$@" "-Cprofile-generate=$profile/raw" ;;
            apply) set -- "$@" "-Cprofile-use=$profile/merged.profdata" -Cllvm-args=-pgo-warn-missing-function=false ;;
        esac
        ;;
esac
exec "$@"
DRIVER
    chmod +x "$RUSTC_WORKSPACE_WRAPPER"
}

name=rtdb
out="$PWD/target/perf-artifacts/$host"
mkdir -p "$out"
work=$(mktemp -d "$out/.build.XXXXXXXX")
trap 'rm -rf -- "$work"' EXIT
trap 'exit 1' HUP INT TERM
common=(--locked --profile perf --target "$host" --target-dir "$work/target")

build() {
    cargo build "${common[@]}" -p rtdb-cli --bin "$name"
    binary="$work/target/$host/perf/$name"
}

train() {
    cargo test "${common[@]}" "$@" --test-threads=1 | tee "$work/results"
    grep -Eq 'test result: ok\. [1-9][0-9]* passed' "$work/results" ||
        die "Training selected no passing cases: $*"
}

workspace_flags
if $pgo; then
    [[ -z ${RUSTC_WORKSPACE_WRAPPER:-} ]] || die "Unset RUSTC_WORKSPACE_WRAPPER for profile training."
    mkdir "$work/raw"
    profile_workspace record
    export LLVM_PROFILE_FILE="$work/raw/%m-%p.profraw"
    train -p rtdb-query --lib -- profile_full_block_order --ignored
    train -p rtdb-query --lib -- profile_top_100_order --ignored
    train -p rtdb-query --test scan --
    train -p rtdb-writer --lib -- disjoint_writer_throughput --ignored
    unset LLVM_PROFILE_FILE
    raw=("$work"/raw/*.profraw)
    [[ -s ${raw[0]} ]] || die "Training produced no profile data."
    "$profdata" merge -o "$work/merged.profdata" "${raw[@]}"
    profile_workspace apply
fi

build
if $bolt; then
    options=(--icf=1)
    if [[ -n ${BOLT_FDATA:-} ]]; then
        options+=("-data=$BOLT_FDATA" --reorder-blocks=ext-tsp --reorder-functions=hfsort+ --split-functions)
    fi
    llvm-bolt "$binary" "${options[@]}" -o "$work/optimized"
    binary="$work/optimized"
fi
[[ -s $binary && -x $binary ]] || die "Missing executable $binary."
mv -f "$binary" "$out/$name"
echo "$out/$name"
