# W5 catalog-exec-laws-landed

- SHA: `dff1eb1c3f215f03e5de9c9080844dd4d490caa8`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 38.6
- `BIJECTION_LOCAL_EXECUTION=owner-authorized bash /tmp/rtdb-w5-catalog-exec-landed-check.sh` (.): exit 0

The wrapper used the pinned `leanprover/lean4:v4.35.0` toolchain from `verification/rtdb/tools.env`.
The commands below show the checks it ran from the repository root, with the freshly created fixture file denoted by `$fresh_fixture`.

- `"$RTDB_LAKE" "+$RTDB_LEAN_TOOLCHAIN" -d verification/rtdb build RTDB.Repr.Exec` exited 0 after three build jobs.
- `python3 verification/rtdb/audit_axioms.py --module RTDB.Repr.Exec` exited 0 after auditing 565 declarations.
- `"$RTDB_LAKE" "+$RTDB_LEAN_TOOLCHAIN" -d verification/rtdb env lean --run "$PWD/verification/rtdb/link/areas/catalog_publish/CatalogDifferential.lean" --seeds 8 > "$fresh_fixture"` exited 0 and generated 120 rows.
- `cmp "$fresh_fixture" verification/rtdb/RTDB/Repr/fixtures/catalog.tsv` exited 0.

Result: PASS
