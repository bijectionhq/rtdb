# W1 model-retirement

- SHA: `b3da2f0dae014ee32989e4bf4f21571c1e17d928`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 28.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py --selftest` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import sys; from pathlib import Path; sys.path.insert(0, "verification/rtdb"); from check_inventory import inventory; rows = inventory().values(); endpoints = {"IidByteOrder": "RTDB.Core.Values", "StagedPrefix": "RTDB.Core.Resolve"}; assert {row["path"].split("/")[-1].removesuffix(".lean"): row["target"] for row in rows if row["path"] in {f"verification/lean/{name}.lean" for name in endpoints} and row["state"] == "retired"} == endpoints; assert all(not Path(f"verification/lean/{name}.lean").exists() and not Path(f"verification/cases/lean-{name}.json").exists() for name in endpoints)'` (.): exit 0

Result: PASS
