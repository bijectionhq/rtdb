# W0 W10-shared-logkeeper-crypto

- SHA: `efdb76baa14cea6216e5594bc17f0bdeadaf9cb8`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 30.4
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w10-quorum-overlap.SleGm3/heavy-guard /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Multi.Logkeeper` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Multi.Logkeeper` (verification/rtdb): exit 0

Result: PASS

The System build passed 141 jobs. Source fences passed and the audit checked 13,089 RTDB declarations.
The tracked proof inputs match the landed proof `eab0ae74a4b0944e9823aef812cc2c935d31def8`.
The 134-module transitive closure of `RTDB.System` and `RTDB.System.Multi.Logkeeper`, together with the gate inputs, has fingerprint `2cbdf97a5c8517256336e45f606d383894c4708d6d0544dc91bfaf75a0eaa7ff`.
The [first-settlement receipt](W0-W10-first-key-settlement-direct.md) defines the fingerprint procedure.
The tracked Logkeeper manifest and the compiled package both use `c28ee87a61c5c7ea2da725342bd18de174c9d6a7`.
The worktree changes were generated Lean cache files.

The port derives chain injectivity from the deployment's shared hash premise and an injective tagged input encoding.
The caller supplies the IDEAL reachability and ordered reads for the same state.
The shipped-runtime refinement remains open.
