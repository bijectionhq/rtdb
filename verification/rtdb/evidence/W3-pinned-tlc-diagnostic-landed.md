# W3 pinned-tlc-diagnostic-landed

- SHA: `71d81329277386dc50d05a9de3b1056ec28c657d`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 70.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B verification/rtdb/gate.py --selftest` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B /tmp/r-w3-check-pinned-tlc-diagnostic.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B verification/run.py --check-case-list` (.): exit 0

Result: PASS

Seven gate self-tests passed.
The recorded pinned TLC output distinguishes an unnamed failure of the sole declared temporal property from a named action failure.
The matching rules reject a second declaration, a different property, the wrong process status and echoed expectation text.
The active case list retains all original names.
