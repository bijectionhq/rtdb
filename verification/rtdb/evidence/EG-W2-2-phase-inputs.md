# EG-W2 2-phase-inputs

- SHA: `4087396d8a52591ff5ca0c440d43566ee408c9ae`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 34.9
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /private/tmp/eg-w2-sim-chalk.PlrVHt/cell-heavy-guard /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System.Sim` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/eg-w2-sim-oracles-next.3yCDdj/verification/rtdb/audit_axioms.py --module RTDB.System.Sim` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/system/cell/closure.py --check-registry` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env -C verification/rtdb /Users/sachaichbiah/.elan/bin/lake env lean /private/tmp/eg-w2-sim-chalk.PlrVHt/cell-phase-inputs-axioms.lean` (.): exit 0

The build ran 18 Lean jobs. The audit checked 3,015 built RTDB declarations.
The wrapper called `/Users/sachaichbiah/code/lk-kernel-wave/heavy.sh` and measured 34.8 GiB free when the semaphore admitted the build.

The final command queried these declarations under `RTDB.System.Sim`.

| Declaration | Axioms |
| --- | --- |
| `closed_iff` | `propext`, `Quot.sound` |
| `repeated_time_rejected` | `propext`, `Classical.choice`, `Quot.sound` |
| `duplicate_key_effect_rejected` | `propext`, `Quot.sound` |
| `changed_retry_result_rejected` | `propext`, `Quot.sound` |
| `early_write_answer_rejected` | `propext`, `Quot.sound` |
| `early_replacement_rejected` | `propext`, `Quot.sound` |
| `misdirected_release_rejected` | `propext`, `Quot.sound` |
| `quiet_replacements_respect_spacing` | `propext`, `Quot.sound` |
| `traceResourceSamples` | `propext`, `Classical.choice`, `Quot.sound` |

Result: PASS for the scoped Lean build, registry and axiom checks.
