# W2 allium-trim-publication

- SHA: `fc8d54b7095a79746584588a36dee37a81c15def`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 28.0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/r-w2-allium-compare.py /tmp/r-w2-allium-skills.KwYDwn/allium 72e2d93bd1` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check 72e2d93bd1 HEAD -- dev/doc/db.allium` (.): exit 0

- The Allium `weed` review traced Kafka trim through `CommittedPrefix::authorize`, `KafkaLog::trim_prefix` and `source_trim_position`. It traced publication-kind admission through `project_entry` and the opposite-kind regression in the replication decoder.
- Allium CLI v3.7.2 reported the same 37 existing diagnostics as `72e2d93bd1`. The raw check returned 1 for the inherited diagnostics on both revisions. The comparison added no diagnostics and `analyse` found no process findings for `dev/doc/db.allium`.

Result: PASS
