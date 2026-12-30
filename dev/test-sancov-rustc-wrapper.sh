#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
WRAPPER="${ROOT}/dev/sancov-rustc-wrapper.sh"

TMPDIR_TEST="$(mktemp -d)"
trap 'rm -rf "$TMPDIR_TEST"' EXIT

FAKE_RUSTC="${TMPDIR_TEST}/fake-rustc"
cat >"$FAKE_RUSTC" <<'EOF'
#!/usr/bin/env bash
printf 'RUSTC:'
for a in "$@"; do
    printf ' [%s]' "$a"
done
printf '\n'
EOF
chmod +x "$FAKE_RUSTC"

FAKE_SCCACHE="${TMPDIR_TEST}/fake-sccache"
cat >"$FAKE_SCCACHE" <<'EOF'
#!/usr/bin/env bash
printf 'INNER:'
for a in "$@"; do
    printf ' [%s]' "$a"
done
printf '\n'
EOF
chmod +x "$FAKE_SCCACHE"

assert_has_sancov() {
    local label="$1"
    local output="$2"
    if [[ "$output" != *"[passes=sancov-module]"* ]] || [[ "$output" != *"[llvm-args=-sanitizer-coverage-trace-pc-guard]"* ]]; then
        echo "FAIL ($label): expected sancov flags, got: $output" >&2
        exit 1
    fi
}

assert_no_sancov() {
    local label="$1"
    local output="$2"
    if [[ "$output" == *"sancov-module"* ]] || [[ "$output" == *"sanitizer-coverage"* ]]; then
        echo "FAIL ($label): unexpected sancov flags, got: $output" >&2
        exit 1
    fi
}

# 1. Version / print probes never get instrumented.
out="$(cd "$ROOT" && "$WRAPPER" "$FAKE_RUSTC" -vV)"
assert_no_sancov "version probe" "$out"

out="$(cd "$ROOT" && "$WRAPPER" "$FAKE_RUSTC" - --crate-name ___ --print=file-names)"
assert_no_sancov "print probe" "$out"

# 2. Build scripts never get instrumented.
out="$(cd "$ROOT" && "$WRAPPER" "$FAKE_RUSTC" --crate-name build_script_build rust/crates/wire/build.rs --crate-type bin)"
assert_no_sancov "build script" "$out"

# 3. Proc-macros never get instrumented (both --crate-type forms).
out="$(cd "$ROOT" && "$WRAPPER" "$FAKE_RUSTC" --crate-name rtdb_codec_derive rust/crates/codec-derive/src/lib.rs --crate-type proc-macro)"
assert_no_sancov "proc-macro space" "$out"

out="$(cd "$ROOT" && "$WRAPPER" "$FAKE_RUSTC" --crate-name=rtdb_codec_derive rust/crates/codec-derive/src/lib.rs --crate-type=proc-macro)"
assert_no_sancov "proc-macro equals" "$out"

# 4. Third-party registry and vendored crates never get instrumented.
out="$(cd "$ROOT" && "$WRAPPER" "$FAKE_RUSTC" --crate-name arrow_array /Users/dev/.cargo/registry/src/index/arrow-array-60.3.0/src/lib.rs --crate-type lib)"
assert_no_sancov "third-party registry" "$out"

out="$(cd "$ROOT" && "$WRAPPER" "$FAKE_RUSTC" --crate-name example rust/vendor/example/src/lib.rs --crate-type lib)"
assert_no_sancov "vendored dependency" "$out"

out="$(cd "$ROOT" && "$WRAPPER" "$FAKE_RUSTC" --crate-name other "${TMPDIR_TEST}/rust/crates/other/src/lib.rs")"
assert_no_sancov "another workspace with the same layout" "$out"

# 5. Workspace library and integration test crates ARE instrumented.
out="$(cd "$ROOT" && "$WRAPPER" "$FAKE_RUSTC" --crate-name rtdb_writer rust/crates/writer/src/lib.rs --crate-type lib)"
assert_has_sancov "workspace lib" "$out"

out="$(cd "$ROOT" && "$WRAPPER" "$FAKE_RUSTC" --crate-name sim_tree "${ROOT}/rust/crates/sim/tests/sim_tree.rs" --test)"
assert_has_sancov "workspace integration test" "$out"

# 6. DST_SANCOV_CRATES allowlist overrides workspace path matching.
out="$(cd "$ROOT" && DST_SANCOV_CRATES="rtdb-writer,rtdb_tx" "$WRAPPER" "$FAKE_RUSTC" --crate-name rtdb_writer rust/crates/writer/src/lib.rs --crate-type lib)"
assert_has_sancov "allowlist match hyphen" "$out"

out="$(cd "$ROOT" && DST_SANCOV_CRATES="rtdb-writer,rtdb_tx" "$WRAPPER" "$FAKE_RUSTC" --crate-name rtdb_sql rust/crates/sql/src/lib.rs --crate-type lib)"
assert_no_sancov "allowlist miss" "$out"

# 7. DST_INNER_RUSTC_WRAPPER delegation preserves sccache wrapping.
out="$(cd "$ROOT" && DST_INNER_RUSTC_WRAPPER="$FAKE_SCCACHE" "$WRAPPER" "$FAKE_RUSTC" --crate-name arrow_array /tmp/registry/arrow/src/lib.rs --crate-type lib)"
assert_no_sancov "inner wrapper third-party" "$out"
if [[ "$out" != "INNER: [${FAKE_RUSTC}]"* ]]; then
    echo "FAIL (inner wrapper third-party): expected INNER delegation, got: $out" >&2
    exit 1
fi

out="$(cd "$ROOT" && DST_INNER_RUSTC_WRAPPER="$FAKE_SCCACHE" "$WRAPPER" "$FAKE_RUSTC" --crate-name rtdb_effects rust/crates/effects/src/lib.rs --crate-type lib)"
assert_has_sancov "inner wrapper workspace" "$out"
if [[ "$out" != "INNER: [${FAKE_RUSTC}]"* ]]; then
    echo "FAIL (inner wrapper workspace): expected INNER delegation, got: $out" >&2
    exit 1
fi

# 8. Idempotent if sancov-module already present.
out="$(cd "$ROOT" && "$WRAPPER" "$FAKE_RUSTC" --crate-name rtdb_effects rust/crates/effects/src/lib.rs -C passes=sancov-module)"
count="$(grep -o 'passes=sancov-module' <<<"$out" | wc -l | tr -d ' ')"
if [[ "$count" != "1" ]]; then
    echo "FAIL (idempotent): expected 1 sancov-module flag, got $count in: $out" >&2
    exit 1
fi

echo "PASS: all dev/sancov-rustc-wrapper.sh tests succeeded"
