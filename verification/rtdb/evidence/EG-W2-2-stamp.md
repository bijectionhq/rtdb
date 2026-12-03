# EG-W2 2-stamp

- SHA: `bc0f6b1c34233e1dba46d04b8b0cef9968cd6ce8`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 30.1
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /private/tmp/eg-w2-sim-chalk.PlrVHt/cell-heavy-guard /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System.Sim.Oracles.Stamp` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/eg-w2-sim-stamp.0sohxR/verification/rtdb/audit_axioms.py --module RTDB.System.Sim.Oracles.Stamp` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.elan/bin/lake env lean /private/tmp/eg-w2-sim-chalk.PlrVHt/cell-stamp-axioms.lean` (verification/rtdb): exit 0

The build ran five Lean jobs and the audit checked 2,094 built RTDB declarations.
The wrapper called `/Users/sachaichbiah/code/lk-kernel-wave/heavy.sh` and measured 30.1 GiB free when the semaphore admitted the build.

Each of these `RTDB.System.Sim` theorems depends only on `propext` and `Quot.sound`.

- `wrong_stamp_challenge_rejected`
- `reused_stamp_challenge_rejected`
- `outside_anchor_set_rejected`
- `too_few_stamp_signers_rejected`
- `repeated_stamp_signer_rejected`

Result: PASS for the scoped Lean build and axiom checks.
