# W0 W10-epoch-key-lease

- SHA: `c41920bde3bc17faf23bdc0d64263eb5a2fe30c4`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 66.0
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w10-quorum-overlap.SleGm3/heavy-guard /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Assumptions.KeyLease` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Assumptions.KeyLease` (verification/rtdb): exit 0

Result: PASS

The System build passed 132 jobs.
The source fences passed and the audit checked 13,007 RTDB declarations.
The tracked proof sources and gate inputs match the landed proof `a199bc8c5e894a873e9ac039b3e59651637a06e9`.
The 131-module transitive closure of `RTDB.System` and `RTDB.System.Assumptions.KeyLease`, together with the gate inputs, has fingerprint `5c0518af89ccfd05a41abe4912d4dc371a157197cf1f63418f16cc7c5ac0ed1f` at both commits.
The [first-settlement receipt](W0-W10-first-key-settlement-direct.md) defines the fingerprint procedure.
The worktree changes were generated Lean cache files.

The bound includes the rate error and the loss of sub-microsecond precision at the two sample endpoints.
The fixture shows 30,030,032 true microseconds suffice for a 30-second local lease at 1,000 ppm under the stated sample relation.
The replay and key-home code still need qualification against the lease checked at actual use and the puncture observation.
