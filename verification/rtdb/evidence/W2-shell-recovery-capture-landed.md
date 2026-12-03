# W2 shell-recovery-capture-landed

- SHA: `8ff8c33b0e7976fe82099599a7c2e2b5bce53f0d`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 28.3
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/r-w2-validate-native-capture.py` (.): exit 0

- The native recovery case emitted 11 events during the clean `8ff8c33b0e` run. The capture SHA-256 is `533e3940a3391bdb39784fd179940869a96f693821ee3653a49631da986c9030`.
- The existing Lean checker uses the same 12 transitive checker modules and pinned toolchain files as the capture revision. It accepted the capture through position 3 and rejected the acknowledgement beyond durability at line 6 with `RTDB.Recovery.Trace.Refusal.earlyAck`.

Result: PASS
