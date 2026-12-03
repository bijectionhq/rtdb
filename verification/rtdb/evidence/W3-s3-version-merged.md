# W3 s3-version-merged

- SHA: `2e0a42b21a76d2c1907471838f4258d66a90e43e`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 29.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/r-w3-check-s3-proof-retirement.py 95024b73c6` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_inventory.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py` (.): exit 0

Result: PASS

The structural comparison matched three law bodies and four mutation and diagnostic pairs to the original area at `95024b73c6`.
The two law diagnostics now target `reclaim_kernel/provider_laws.rs`.
All seven old inventory rows are retired and the production validator remains active under `reclaim_kernel`.
The surviving area tree is `4559003bdd5d09bed77dc7aadd65ae6e1d26d4d2`. Its clean Verus refresh remains pending.
