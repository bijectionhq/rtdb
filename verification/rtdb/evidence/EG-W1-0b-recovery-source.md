# EG-W1 0b-recovery-source

- SHA: `1506748accfb04b75c26b2257ce51b93d5f79c37`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 30.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor HEAD origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code 20f5628dd7 HEAD -- rust/crates/server/src/multi/activation rust/crates/journal-logkeeper` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check 'HEAD^' HEAD` (.): exit 0

- Targeted pre-push test on local source `93b11cadf6`: `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked -p rtdb-server --features multi --lib recovery_key_custody_releases_only_after_exact_authority_settlement` (rust): exit 0.
  - Tests passed: 1.
- The source comparison covers the activation test, its control-journal fixture, and the RTDB Logkeeper adapter.
- A later Cargo preflight at local `6a0a1de309` reported `E0599` because the Node custody scan calls `reserve` on a borrowed `MemoryBudget` instead of its Arc-backed handle.
- The same receiver appears at the landed SHA. A fresh Rust run requires a landed successor with the Node correction.
- This verdict covers the three landed-source Git checks above.
- Axioms: none.

Result: PASS
