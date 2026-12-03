# EG-W1 2-route-cutover-crypt-fixed

- SHA: `5661d87b28a003b7f82c32cf334acc82f82736a9`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 51.7
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-route-disk-aware-heavy.sh cargo check --locked -p rtdb-multi --features=dst --tests` (rust): exit 101
- `gate.py` exited 1. The invocation used `--range HEAD..HEAD`, `LANE=eg-multi-route`, `CARGO_TARGET_DIR` resolved from `$HOME/code/kernel-wave/targets/rtdb-t2`, `CARGO_BUILD_BUILD_DIR="$HOME/code/kernel-wave/targets/rtdb-t2/eg-multi-route-cutover-build"`, `CARGO_INCREMENTAL=0`, `CARGO_BUILD_JOBS=2`, `CARGO_PROFILE_DEV_DEBUG=0` and `CARGO_PROFILE_TEST_DEBUG=0`.
- Cargo refused to resolve the workspace under `--locked`. The only Rust manifest change since the preceding compile attempt is `3fcd3b8be5`, which added `rtdb-identity-issuer` under `crates/*` while leaving `Cargo.lock` without a package entry for that member.
- The pin includes the crypt repair `c3383c3eca`. No crate compiled and no test ran, so the repair has no compile verdict from this check.
- Main subsequently added the issuer lockfile entry in `d2540bb44f`.
- `python3 verification/rtdb/check_owners.py` exited 1 because the upstream `rust/crates/identity-issuer/Cargo.toml` lacks a wave owner. The scoped lookup for this evidence file exited 0 and resolved to `eg-multi-route`.
- Axioms: none.

Result: FAIL — the workspace lockfile needs to include the new issuer crate.
