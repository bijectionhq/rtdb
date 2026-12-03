# W5 fresh-compaction-oracles-landed-retry

- SHA: `160fde2f85e9cb2a2f5c80c4773e665eae8ec80b`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 59.4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized bash /tmp/rtdb-w5-fresh-oracles-retry.sh` (.): exit 0
- `lake +leanprover/lean4:v4.35.0 build RTDB.Repr.Exec RTDB.Repr.Exec.MergeKeys RTDB.Repr.Exec.MergeStream` (`verification/rtdb`): exit 0
- `lake +leanprover/lean4:v4.35.0 env lean --run link/areas/catalog_publish/CatalogDifferential.lean` regenerated 120 rows matching `RTDB/Repr/fixtures/catalog.tsv`.
- `lake +leanprover/lean4:v4.35.0 env lean --run link/areas/compaction_heap/MergeKeyDifferential.lean` regenerated 96 rows matching `RTDB/Repr/fixtures/merge-key.tsv`.
- `lake +leanprover/lean4:v4.35.0 env lean --run link/areas/compaction_step/MergeStreamDifferential.lean` regenerated 768 rows matching `RTDB/Repr/fixtures/merge-stream.tsv`.

Result: PASS
