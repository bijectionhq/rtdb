# W0 W10-rev3-public-kernel

- SHA: `2d23f0ebf02827d556563897f71856d822153c89`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 76.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B /tmp/rtdb-w10-rev3-gate.Dvg6r9/check.py` (.): exit 0

Result: PASS

The isolated materialized Lean dependency matched pushed Logkeeper `c79e2ff8619d7663a71b1ec5d0126d3cea800f92` with no tracked changes.
The machine semaphore guarded `lake +leanprover/lean4:v4.35.0 build Logkeeper.Kernel.Rev3` in the Logkeeper `verification/lean` package.
Lake completed 10 jobs.
Logkeeper's own `Logkeeper/Kernel/run_rev3_controls.py` rejected all twelve mutations.
A targeted Lean audit traversed the built `Logkeeper.Kernel.Rev3` constants and found only standard axioms in 1,752 declarations.
To reproduce the focused audit, run `lake env lean` in the same package on a scratch file importing `Logkeeper.Kernel.Rev3` and `Lean`.
In a `run_cmd`, iterate `(← Lean.getEnv).constants.toList`, use `getModuleIdxFor?` and `header.moduleNames` to select modules under `Logkeeper.Kernel.Rev3`, and check each declaration with `Lean.collectAxioms`.
The allowed axioms are `propext`, `Classical.choice` and `Quot.sound`.
Run the controls from that package with `python3 -B Logkeeper/Kernel/run_rev3_controls.py --lake ~/.elan/bin/lake` through the same semaphore.

This receipt measures the Logkeeper dependency in isolation.
The exported one-history and T9 results require `System.Inv`, and the complete reachable public replay and integrated W10 gate still require their own proofs and checks.
