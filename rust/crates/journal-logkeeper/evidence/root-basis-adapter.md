# W9 root-basis-adapter

- SHA: `dc396cd11aff4aa2ccb5897b095bc070d40570d1`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 49.3
- cargo: cargo 1.94.1 (29ea6fb6a 2026-03-24)
- rustc: rustc 1.94.1 (e408947bf 2026-03-25)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/w9-heavy-guard.3kTULK cargo test --locked --profile w9-native -p rtdb-journal-logkeeper --features= -- --test-threads=1` (rust): exit 0
  - Tests passed: 52
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/w9-heavy-guard.3kTULK cargo test --locked --profile w9-native -p rtdb-journal-logkeeper --features=dst -- --test-threads=1` (rust): exit 0
  - Tests passed: 52

Result: PASS

The runtime, `journal-contract` and `journal-history` resolved Logkeeper `82749f98786dd659b2a463194e593b1642a8db1f`.
The gate set `RUSTUP_TOOLCHAIN=1.94.1`, `CARGO_PROFILE_W9_NATIVE_INHERITS=dev` and `CARGO_PROFILE_W9_NATIVE_DEBUG=0`.
The disk guard acquired the machine semaphore through `~/code/lk-kernel-wave/heavy.sh` and checked available space inside the slot before Cargo ran.
The gate set `TMPDIR` to an isolated directory for the exported histories.
Each configuration checked the revision 4 contract in process and wrote 22 JSONL files with wire version `8` across its memory and keeper-backed conformance scenarios.
The final exports contain 144 calls, including six `InvalidBasis` and two `NotLost` replies.
The focused recorder test checks the typed projection directly.
The shared pin, parent-root integration and composed replay remain pending.

## Pinned Logkeeper proof library

The detached Logkeeper checkout at `82749f98786dd659b2a463194e593b1642a8db1f` was an ancestor of Logkeeper `origin/main` before and after the run.

Worktree changes: none

`cargo +1.94.1 test --locked --profile w9-native -p journal-history --lib proof::tests -- --test-threads=1` passed all 17 tests through the same semaphore and profile settings above.
The inherited-record case accepts the parent root with the expected digest, rejects substituted root bytes and a different parent chain, and refuses an unavailable parent root.
The suite rejects an uncommitted position, a flipped masking bit and a broken fence or root basis.
The test uses the proof fixture's root fetcher. Production parent-root lookup and the composed replay remain pending.

Proof test log SHA-256: `8b885758aa937720a11163a38c67a8a9350b1d932091f97df486f73afeb6cd2c`.
