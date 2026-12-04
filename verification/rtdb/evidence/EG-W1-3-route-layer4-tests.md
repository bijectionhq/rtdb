# EG-W1 3-route-layer4-tests

- SHA: `36075da06e18fcd0b1634caa2684fa763f16f25e`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 41.4
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-route-retry-before-tests.sh cargo test --locked -p rtdb-multi --features=dst --lib -- ingress::tests front::tests` (rust): exit 0
  - Tests passed: 10
- `gate.py` exited 0. The invocation used `--range HEAD..HEAD`, `LANE=eg-multi-route`, `CARGO_TARGET_DIR` resolved from `$HOME/code/kernel-wave/targets/rtdb-t2`, `CARGO_BUILD_BUILD_DIR="$HOME/code/kernel-wave/targets/rtdb-t2/eg-multi-route-cutover-build"`, `CARGO_INCREMENTAL=0`, `CARGO_BUILD_JOBS=2`, `CARGO_PROFILE_DEV_DEBUG=0`, `CARGO_PROFILE_TEST_DEBUG=0` and `RUST_TEST_THREADS=2`.
- Eight ingress cases and two node-front cases passed. They exercise fragmented ClientHello reads, a real rustls ClientHello, SNI parsing, route resolution, stale-route reconnect, SSLRequest refusal, ALPN and pgwire startup rewriting.
- 93 library cases were filtered out. No ignored case was selected. Full Multi, whole-cell and end-to-end gates remain separate.
- Axioms: none.

Result: PASS
