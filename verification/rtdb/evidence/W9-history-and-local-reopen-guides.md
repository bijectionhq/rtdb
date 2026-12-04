# W9 history-and-local-reopen-guides

- SHA: `ed5a7e3e4a9c511c098e11f21df0ff02e4813a47`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 29.5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_inventory.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py verification/README.adoc dev/doc/rtdb-kernel-guarantees.adoc` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/w9-root.pz98rP/check-history.py` (.): exit 0

Result: PASS

The eleven original TLC routes retain their names, order and expected outcomes under the maintained history configurations. The post-retirement W1 gate and the W2 retained replay gate both ran from clean landed revisions.
The local reopen check inspected the new fixture source. This documentation gate ran no Rust tests.
The pre-push whole-tree vocabulary check found obsolete terminology in a recent Adapter test outside the guide paths. The finding is recorded for the Adapter owner.
