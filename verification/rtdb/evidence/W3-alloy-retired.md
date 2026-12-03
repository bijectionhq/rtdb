# W3 alloy-retired

- SHA: `609cce77e4f42bb0b09080306035606c2d128a34`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 30.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -m unittest verification.rtdb.gate.GateTests.test_release_runner_excludes_retired_tool_cases_and_options` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/run.py --check-case-list` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/r-w3-check-reclaim-inventory.py` (.): exit 0

Result: PASS

The runner exposes no Alloy case or option.
All 998 retained original parity cases remain registered.
All 24 live `RTDBReclaim*` and `reclaim_kernel` entries matched their active inventory rows and source owners.
No retired W3 row appeared in the live-input scan.
The repository-wide inventory and ownership checks ran at the same revision. [Inventory gate](W3-inventory-after-alloy.md)
