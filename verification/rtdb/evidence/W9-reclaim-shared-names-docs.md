# W9 reclaim-shared-names-docs

- SHA: `a9d6028fdebefd442386a99c91f3a22fda1cec95`
- Host: `sachas-mini-2.home`
- Range: `origin/main..HEAD`
- Worktree changes: none
- free_disk_gib: 31.0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git grep -n ledger_bytes_are_bound_to_the_database_and_revision HEAD -- rust/crates/storage/src/reclaim/ledger/authenticated.rs` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git grep -nF 'if cut.incarnation != state.database' HEAD -- rust/crates/reclaim/src/step.rs` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git grep -n '^impl From<SourcePosition> for Coord' HEAD -- rust/crates/reclaim/src/name.rs` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git grep -n '^Result: PASS$' -- verification/rtdb/evidence/W3-first-activation-audit.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check origin/main..HEAD` (.): exit 0

Result: PASS
