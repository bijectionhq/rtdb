# W9 ancestor-copy-erasure-guide

- SHA: `5a0f2cb944e93d9ed5bd8241698b1b64ed2280f1`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 77.8
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
src = lambda path: Path(path).read_text()
design = src("verification/kernel/6-erasure.md")
assert "The default erase covers the issuing database and all its descendants." in design
assert "requires the authority of the lineage root database" in design
assert "An erasure is not complete until a targeted check passes" in design
publish = src("rust/crates/db/src/multi/flush.rs")
assert publish.index("self.append_group(tenure, vec![Record::Publish(record)]).await?;") < publish.index("crate::domain::condemn_copies(")
assert "condemn_copies(" not in src("rust/crates/db/src/replay.rs")
collection = src("rust/crates/db/src/domain/collection/condemned.rs")
start = collection.index("pub(crate) async fn erase_condemned")
assert collection.index("holders.catch_up().await?;", start) < collection.index("delete_missing_ok(store, &key).await?;", start) < collection.index("entry.deleted = true", start)
assert "self.report_copy_retained(&copy, &name, &holding)" in collection
print("Checked the owner scope and completion decisions, the publish-to-obligation gap and the outside-family collection check")'` (.): exit 0

Result: PASS
