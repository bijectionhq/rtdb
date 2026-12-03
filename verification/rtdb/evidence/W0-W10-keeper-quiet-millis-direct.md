# W0 W10-keeper-quiet-millis-direct

- SHA: `d477e4d60c93e94c763afdc0d196ec4e720012cc`
- Host: `sachas-mini.home`
- Range: `HEAD^..HEAD`
- Worktree changes: present
- free_disk_gib: 34.6
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B /tmp/rtdb-w10-quiet-millis.uOM2g3/check-exact.py` (.): exit 0

Result: PASS

Direct Lean 4.35.0 with warnings as errors rebuilt 89 modules, including `RTDB.Serve.Lease`, `RTDB.System.Assumptions.KeeperQuiet` and `RTDB.System`.
The axiom audit checked 12,782 declarations and the source fences passed.
The source landed at `7e8366ec34` with byte-identical tracked proof and gate inputs and a source-fence pass over 280 modules.
The worktree status recorded the untracked local Lake cache.
The 126-module import closure has fingerprint `7b61ce979077a737ef54f36c18011abe8a63cfc584179e9deb6eda20921c7802`.
Use the [direct check procedure](W0-W10-first-key-settlement-direct.md) with the [cutover recovery Lake gate](W0-W10-system-cutover-recovery.md) as the cache baseline and `RTDB.System` and `RTDB.System.Assumptions.KeeperQuiet` as the targets.
Visit the two targets in that order, visiting each module’s RTDB imports in source order before that module.
Rebuild when the source differs from the baseline commit, a dependency was rebuilt, or the baseline object is absent.
Link all other imported objects from the baseline.
The SHA-256 of the UTF-8 module names emitted in rebuild order with one trailing newline per name is `c787e672350bebebf35a638f94326610087c4c010d448780ae2a63e06363c3fc`.
To reproduce via Lake on the landed commit, run `python3 verification/rtdb/gate.py W0 W10-keeper-quiet-millis --range HEAD^..HEAD --lean RTDB.System RTDB.System.Assumptions.KeeperQuiet` with the lane environment and guard.
