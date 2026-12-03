# EG-W2 2-reads

- SHA: `38d1552149dc9b91d543d716a9b498098283fb30`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 31.5
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /private/tmp/eg-w2-sim-chalk.PlrVHt/cell-heavy-guard /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System.Sim.Oracles.Reads` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/eg-w2-sim-reads.ISMVPN/verification/rtdb/audit_axioms.py --module RTDB.System.Sim.Oracles.Reads` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.elan/bin/lake env lean /private/tmp/eg-w2-sim-chalk.PlrVHt/cell-reads-axioms.lean` (verification/rtdb): exit 0

The build ran five Lean jobs and the audit checked 2,096 built RTDB declarations.
The wrapper called `/Users/sachaichbiah/code/lk-kernel-wave/heavy.sh` and measured 30.5 GiB free when the semaphore admitted the build.

Each of these `RTDB.System.Sim` theorems depends only on `propext` and `Quot.sound`.

- `cached_fresh_cut_rejected`
- `unexpected_rows_rejected`
- `causal_cut_below_token_rejected`
- `unsupported_read_loss_rejected`

Result: PASS for the scoped Lean build and axiom checks.
