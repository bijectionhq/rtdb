# W9 owned-inventory

- SHA: `6b162df81fc2fa3da9d953b373562658260f3450`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 29.3
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path; import sys; sys.path.insert(0, "verification/rtdb"); from check_inventory import inventory; from run_area import area_inputs,manifests; rows=inventory(); selected={key: row for key,row in rows.items() if row["owner"]=="r-w9-retire-docs"}; active={key for key,row in selected.items() if row["state"]=="active"}; missing=[path for path,area in sorted(active) if not Path(path).is_file()]; assert not missing, missing; areas={area for path,area in active if area != "-" and path.endswith("/area.json")}; manifests_by_area=manifests(); root=Path.cwd(); coverage={area: ({(str(path.relative_to(root)),area) for path in area_inputs(manifests_by_area[area])} ^ {key for key,row in rows.items() if key[1]==area and row["state"]=="active"}) for area in areas}; drift={area:paths for area,paths in coverage.items() if paths}; assert not drift, drift; print(f"Checked {len(selected)} W9 rows, {len(active)} active inputs and {len(areas)} active Verus areas")'` (.): exit 0

Result: PASS
