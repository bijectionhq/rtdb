# EG-W1 2-holder DB compilation

- SHA: `1390dd38d03fb7d20ece34084336d2e230eaf5da`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- Free disk at semaphore admission: 52.75 GiB
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-holder-disk.55mjeO8e/heavy cargo check --locked -p rtdb-db --features=dst --tests` (rust): exit 0

This record covers the DB check from `gate.py EG-W1 2-holder`.
The subsequent lineage command was interrupted in the semaphore queue with exit -15 after the machine dropped below 30 GiB free.
The outer gate exited 1, and lineage compilation remains pending.

Result: PASS
