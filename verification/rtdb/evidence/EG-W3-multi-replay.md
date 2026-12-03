# EG-W3 multi-replay

- SHA: `43ae8593b508ec99f8dfd742de13892e49a5278f`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 49.8
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor HEAD origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py multi-replay` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py` (.): exit 1

- Invocation: `BIJECTION_LOCAL_EXECUTION=owner-authorized LANE=eg-multi-holder python3 verification/rtdb/gate.py EG-W3 multi-replay --range HEAD..HEAD --command 'git merge-base --is-ancestor HEAD origin/main' --command 'python3 verification/rtdb/shell_gate.py multi-replay' --command 'python3 verification/rtdb/shell_gate.py'`: exit 1.
- The new Multi replay shell passed. The full shell check failed because `default-catalog` still expects the removed attach and detach staging and allocation statements in `replication/src/driver/db_op.rs`.
- `git diff --exit-code 43ae8593b5^ 43ae8593b5 -- verification/rtdb/shells/default-catalog.json rust/crates/replication/src/driver/db_op.rs`: exit 0. Those inputs were unchanged by this landing.
- No Rust or proof run. Axioms: none.

Result: FAIL — command exited 1
