# W0 W10-ideal-reroot-preview

- SHA: `36c0a3c49328ddcec4d83de1ef42f2d96058d941`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 35.0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/rtdb-w10-pin.4wjICU/check-ideal-reroot.py` (.): exit 0
- The isolated RTDB source baseline is `86e3a046b0eff9a916db5f8285106317af09116c` with six unchanged prerequisite Lean modules.
- The isolated Lake manifest and checkout both pin Logkeeper `73c4d625cefe1317b06b6ec678bd23553be2ad3e`, with Lean source tree `875769543b112a0fec766c8308aed4492dc04667`.
- Lean completed 20 jobs. The audits checked 724 RTDB declarations and 394 Logkeeper theorems across ten modules.
- The checked reroot statement extends a verified prefix by the exact virtual record at the next position.
- The step-relation check proves that any existing step whose endpoints are both Cold preserves the cut.
- The source overlay, manifest and full output are archived on `sachas-mini-2.home` at `~/code/rtdb-kernel-wave/reports/r-w10-system-ideal-reroot.tar.gz`, SHA-256 `8b4fe3357d5a1293ba2597d39b393fc9399c6f633ce023eec9e729edf94e18cd`.
  Apply the overlay to a copy of the baseline `verification/rtdb` subtree and materialize the pinned package with guarded `lake update logkeeper`.
  Set `RTDB_HEAVY` to the machine semaphore wrapper and run the archived `check-ideal-reroot.py` with the `BIJECTION_LOCAL_EXECUTION=owner-authorized` guard.

Result: PASS
