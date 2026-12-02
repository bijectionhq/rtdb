# W3 oracle-fixture

- SHA: `702ec55e3b9c8e89075c10ea6d2f9b9c64e65290`
- Host: `sachas-mini.home`
- Range: `HEAD^..HEAD`
- Worktree changes: present
- free_disk_gib: 127.5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized bash -o pipefail -c 'cd verification/rtdb && /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 env lean --run link/areas/reclaim_kernel/oracle.lean | cmp - ../../rust/crates/reclaim/tests/fixtures/reclaim.tsv'` (.): exit 0

Result: PASS

The Lean emitter recreated all 4,096 fixture lines byte for byte.

- `verification/rtdb/RTDB/Reclaim/Exec.lean` `abf1d232eb62b8accfea26bfc298d058fd0e3ca4`
- `verification/rtdb/link/areas/reclaim_kernel/oracle.lean` `b2b62bcbe7d1af38be41d4921d3a9eb3d6103788`
- `rust/crates/reclaim/tests/fixtures/reclaim.tsv` `7b042ff7d03f780f398185f83254def57c0e9867`
