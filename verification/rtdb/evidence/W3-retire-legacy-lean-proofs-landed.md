# W3 retire-legacy-lean-proofs-landed

- SHA: `45fc30c473fbeb3a9e1003698577399cfce606f7`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 29.1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B verification/run.py --check-case-list` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B verification/rtdb/check_inventory.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B verification/rtdb/check_owners.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B /tmp/r-w3-lean-legacy-retire.9YupcuPl/check_retirement.py` (.): exit 0

Result: PASS

Nine original provider and reader proof cases use the maintained Reclaim modules.
The 1,039-case parity registry includes all 971 retained original names.
The inventory covers 1,363 model and Verus inputs, and 4,603 materialized paths resolve to their owners.
Both historical source links resolve to the original Git blob bytes, including the reader proof's recorded SHA-256.
