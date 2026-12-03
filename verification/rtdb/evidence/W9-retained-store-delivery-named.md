# W9 retained-store-delivery-named

- SHA: `daffcf1d52061c86f41197436dbd10e3bb37d858`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 42.8
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w9-retire-docs/verification/rtdb/run_area.py retained_store_delivery` (.): exit 0

Result: PASS

Verus 0.2026.11.20.9da409b and Z3 4.16.0 verified all ten required production and proof functions.
All seven controls failed at their declared postconditions, including the stale writer epoch with the other delivery conditions intact.
