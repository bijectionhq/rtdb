# W0 W10-system-clock-fence

- SHA: `0a23edaae678c774d116b6f24073c304bf24c381`
- Host: `sachas-mini-2.home`
- Range: `HEAD^..HEAD`
- Worktree changes: present
- free_disk_gib: 29.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/rtdb-w10-lean.ch0fip/clock-fence/check/audit_axioms.py --selftest` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/rtdb-w10-lean.ch0fip/clock-fence/check/audit_axioms.py --module RTDB.System.Units --module RTDB.System.Assumptions --module RTDB.System.Assumptions.DeclaredLoss` (.): exit 0

Result: PASS

The tested migration landed at `8303c7eba1`.
The tracked worktree matched the tested commit, and the local `.lake` cache was untracked.
Guarded direct Lean 4.35.0 elaboration with warnings as errors rebuilt `RTDB.Serve.Lease`, `RTDB.Erase.Timed`, `RTDB.System.Units`, `RTDB.System.Params`, `RTDB.System.Assumptions` and `RTDB.System.Assumptions.DeclaredLoss` in an isolated output directory.
Those six source files matched the landed versions byte for byte.
The isolated audit used W1's strict fence, published at `50247fd00d` with Git blob `e04f00abefed8aa60cffe810b32d2ddc197f2842`.
All seven self-tests passed and the audit checked 11,808 declarations.
The audit reused cached objects for other modules and checked the current sources for fence violations.
