# EG-W1 2b-serve-submit

- SHA: `98be98ae9f60a27a1a0be2de2ab6cb3f2b125348`
- Host: `sachas-mini-2.home`
- Worktree changes: none
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor 98be98ae9f60a27a1a0be2de2ab6cb3f2b125348 origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code 20cb4fafaf3fffedefcac4ba1cb63ef4dab06041 98be98ae9f60a27a1a0be2de2ab6cb3f2b125348 -- rust/crates/flight-sql/src/adapter.rs rust/crates/flight-sql/src/config.rs rust/crates/flight-sql/src/lib.rs rust/crates/flight-sql/src/service.rs rust/crates/flight-sql/tests/flight/adapter.rs` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check '98be98ae9f^' 98be98ae9f -- rust` (.): exit 0

## Targeted preflight

- SHA: `20cb4fafaf3fffedefcac4ba1cb63ef4dab06041`
- Worktree changes: none
- Cargo: `1.98.0-nightly (a335d47ff 2026-06-26)`
- Rustc: `1.98.0-nightly (13f1859f2 2026-06-27)`
- Target: `$HOME/code/kernel-wave/targets/rtdb-t4`
- `CARGO_PROFILE_DEV_DEBUG=0`, `CARGO_PROFILE_TEST_DEBUG=0`, `RUST_MIN_STACK=16777216`
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-serve-heavy.yO1Ivk/retry-heavy cargo test --locked -p rtdb-flight-sql --features dst --test flight adapter_` (rust): exit 0
  - Three passed, covering Submit schema validation and ordered binding, Read regression, and held Read delivery.

The five changed Flight files match the tested tree at the landed SHA.
The rebase includes custody and adapter handoff changes outside the five-file diff, and the landed runtime and reverse checks are queued.

Result: PASS for targeted preflight and landed comparison.
