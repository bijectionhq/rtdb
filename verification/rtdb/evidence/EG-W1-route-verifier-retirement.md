# EG-W1 route-verifier-retirement

- SHA: `fb33ddc1616629f2a503b5732b4ea753a44273a2`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 39.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor HEAD origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized env PYTHONPATH=verification/rtdb python3 -c 'from pathlib import Path; from check_inventory import inventory; from run_area import manifests; areas = {"holder_handoff", "member_probe"}; rows = [row for (path, area), row in inventory().items() if area in areas or any(path.startswith(f"verification/verus/{name}/") for name in areas)]; assert areas.isdisjoint(manifests()); assert {row["area"] for row in rows} == areas | {"-"}; assert all(row["owner"] == "eg-multi-route" and row["state"] == "retired" and row["verdict"] == "retire" and not Path(row["path"]).exists() for row in rows); print(len(rows), "retired inventory rows")'` (.): exit 0
- `gate.py` exited 0. Both verifier mounts are absent, and the 13 historical inventory rows are retained as retired.
- `python3 verification/rtdb/check_owners.py` exited 0 and resolved 5,255 paths.
- `python3 verification/rtdb/check_inventory.py` exited 1 on the separate `receiver_clock` mount of the removed `rust/crates/directory/src/receiver_clock_step.rs`.
- Axioms: none. This gate checks registry state. Lean, Verus and native tests were unrun at this SHA.

Result: PASS
