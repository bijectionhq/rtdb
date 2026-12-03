# W0 W10-scoped-topology-direct

- SHA: `b0cad7b2445f97468cdf724e7ec66d457098e14c`
- Host: `sachas-mini.home`
- Range: `HEAD^..HEAD`
- Worktree changes: present
- free_disk_gib: 75.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B /tmp/rtdb-w10-scoped-topology.aRrbtQ/check-exact.py` (.): exit 0

Result: PASS

Direct Lean 4.35.0 with warnings as errors rebuilt 92 modules, including `RTDB.System.Params.ScopedJournal` and `RTDB.System`.
The axiom audit checked 12,834 declarations and the source fences passed.
The proof landed at `6fd3345bb6` with byte-identical sources in the scoped import closure and matching gate files.
The landed source-fence scan covered 281 modules.
The worktree status recorded the untracked local Lake cache.
The 127-module import closure has fingerprint `66ccda360338263695ffcefce5b2f2570a6259ee7e56f29375f3648eee9265f1`.
Use the [keeper quiet direct check procedure](W0-W10-keeper-quiet-millis-direct.md) with the same Lake cache baseline and `RTDB.System` and `RTDB.System.Params.ScopedJournal` as targets.
The SHA-256 of the UTF-8 module names emitted in rebuild order with one trailing newline per name is `72efadf8f5fef141e3e423bbba70130ab933e3cccb753db111514f1b50ae8f31`.
To reproduce via Lake on the landed commit, run `python3 verification/rtdb/gate.py W0 W10-scoped-topology --range HEAD^..HEAD --lean RTDB.System RTDB.System.Params.ScopedJournal` with the lane environment and guard.
