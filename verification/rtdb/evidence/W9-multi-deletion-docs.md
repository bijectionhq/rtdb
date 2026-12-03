# W9 multi-deletion-docs

- SHA: `f8d9a2f88ce40bcf5d85defdc2a9426b6fe0e9ee`
- Host: `sachas-mini.home`
- Range: `HEAD^..HEAD`
- Worktree changes: none
- free_disk_gib: 46.6
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path; names = ("RTDBDeletion.tla", "RTDBDeletion.cfg", "RTDBDeletionWithoutLegacyHorizon.cfg", "RTDBDeletionWithoutSpacing.cfg", "RTDBDeletionUndrainedAdministrator.cfg"); assert all((Path("dev/tla") / name).read_bytes() == (Path("verification/multi/tla") / name).read_bytes() for name in names)'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0

Result: PASS
