#!/usr/bin/env bash
# Workspace-only LLVM SanitizerCoverage (`sancov`) RUSTC_WRAPPER for RTDB DST.
#
# Instruments ONLY workspace crates (matching `DST_SANCOV_CRATES` or source paths under
# `${DST_WORKSPACE_ROOT}/rust/crates/`) with `-C passes=sancov-module`, leaving all
# third-party and vendored crates, build scripts, proc-macros, and rustc probes completely
# uninstrumented so they hit 100% S3 sccache and never pollute the 64 KiB edge bitmap.
#
# Delegates compilation to `DST_INNER_RUSTC_WRAPPER` (e.g., `sccache`) when set.

set -euo pipefail

if [[ $# -lt 1 ]]; then
    echo "usage: $0 <rustc> [args...]" >&2
    exit 2
fi

rustc="$1"
shift

inner_wrapper="${DST_INNER_RUSTC_WRAPPER:-}"
if [[ -n "$inner_wrapper" && "$inner_wrapper" == "$0" ]]; then
    inner_wrapper=""
fi

run_rustc() {
    if [[ -n "$inner_wrapper" ]]; then
        exec "$inner_wrapper" "$rustc" "$@"
    else
        exec "$rustc" "$@"
    fi
}

crate_name=""
source_file=""
is_probe=0
is_proc_macro=0
already_instrumented=0

args=("$@")
i=0
argc=${#args[@]}
while (( i < argc )); do
    arg="${args[i]}"
    case "$arg" in
        -vV|-V|--version|--print|--print=*)
            is_probe=1
            ;;
        --crate-name)
            if (( i + 1 < argc )); then
                i=$((i + 1))
                crate_name="${args[i]}"
            fi
            ;;
        --crate-name=*)
            crate_name="${arg#--crate-name=}"
            ;;
        --crate-type)
            if (( i + 1 < argc )); then
                i=$((i + 1))
                if [[ "${args[i]}" == *proc-macro* ]]; then
                    is_proc_macro=1
                fi
            fi
            ;;
        --crate-type=*)
            if [[ "${arg#--crate-type=}" == *proc-macro* ]]; then
                is_proc_macro=1
            fi
            ;;
        *sancov-module*)
            already_instrumented=1
            ;;
        -*)
            ;;
        *.rs)
            source_file="$arg"
            ;;
    esac
    i=$((i + 1))
done

# Skip probes, build scripts, proc-macros, and already-instrumented invocations.
if (( is_probe || is_proc_macro || already_instrumented )); then
    run_rustc "$@"
fi

case "$crate_name" in
    ""|___|build_script_*)
        run_rustc "$@"
        ;;
esac

should_instrument=0
if [[ -n "${DST_SANCOV_CRATES:-}" ]]; then
    norm_crate="${crate_name//-/_}"
    # Split DST_SANCOV_CRATES on commas and whitespace.
    normalized_list="${DST_SANCOV_CRATES//,/ }"
    for allowed in $normalized_list; do
        norm_allowed="${allowed//-/_}"
        if [[ -n "$norm_allowed" && "$norm_crate" == "$norm_allowed" ]]; then
            should_instrument=1
            break
        fi
    done
elif [[ -n "$source_file" ]]; then
    case "$source_file" in
        /*)
            abs_source="$source_file"
            ;;
        *)
            abs_source="${PWD%/}/${source_file#./}"
            ;;
    esac
    # Cargo passes absolute registry and git paths. Reject them before
    # resolving the wrapper's directory or starting any subprocess.
    case "$abs_source" in
        */rust/crates/*) ;;
        *) run_rustc "$@" ;;
    esac
    workspace_root="${DST_WORKSPACE_ROOT:-$(cd "${BASH_SOURCE[0]%/*}/.." && pwd)}"
    workspace_crates_prefix="${workspace_root%/}/rust/crates/"
    case "$abs_source" in
        "${workspace_crates_prefix}"*)
            should_instrument=1
            ;;
    esac
fi

if (( should_instrument )); then
    run_rustc "$@" \
        -C passes=sancov-module \
        -C llvm-args=-sanitizer-coverage-level=3 \
        -C llvm-args=-sanitizer-coverage-trace-pc-guard
fi

run_rustc "$@"
