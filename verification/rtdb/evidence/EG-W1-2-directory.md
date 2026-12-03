# EG-W1 2-directory

- SHA: `1390dd38d03fb7d20ece34084336d2e230eaf5da`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 28.2
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /private/tmp/rtdb-w9-case-review.UcEE30/check-free-slot cargo check --locked -p rtdb-directory --features=network,dynamodb --tests` (rust): exit 0

- Gate exit: 0.
- Axioms: none.
- W9 ran this independent crate gate at the common SHA. The disk figure is the probe before the build wait; its wrapper checks the threshold again in the acquired slot.

Result: PASS
