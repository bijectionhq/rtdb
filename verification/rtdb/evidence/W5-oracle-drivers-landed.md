# W5 oracle-drivers-landed

- SHA: `10e3c811ccc2af31f9a27f7d84def0c1b84809ff`
- Host: `sachas-mini.home`
- Range: `HEAD^..HEAD`
- Worktree changes: none
- free_disk_gib: 29.5
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 exe rtdb-oracle --emit catalog_publish` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 exe rtdb-oracle --emit compaction_heap` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 exe rtdb-oracle --emit compaction_step` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code HEAD -- verification/rtdb/RTDB/Repr/fixtures/catalog.tsv verification/rtdb/RTDB/Repr/fixtures/merge-key.tsv verification/rtdb/RTDB/Repr/fixtures/merge-stream.tsv` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized bash /tmp/rtdb-w5-relocated-oracle-drivers.sh` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Repr RTDB.Reclaim.Compaction RTDB` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/rtdb-w5-oracle-landing.UXREYm/verification/rtdb/audit_axioms.py --module RTDB.Reclaim.Compaction --module RTDB` (verification/rtdb): exit 0

Result: PASS
