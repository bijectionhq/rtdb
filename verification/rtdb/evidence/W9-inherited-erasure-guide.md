# W9 inherited-erasure-guide

- SHA: `ac1b11fe25a38117b4dba494dc360dbf2deee394`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 41.5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path; notice = Path("rust/crates/db/src/multi/notices.rs").read_text(); retirement = Path("rust/crates/db/src/multi/key_reclaim.rs").read_text(); rotation = Path("rust/crates/db/src/multi/rotation.rs").read_text(); candidate = Path("rust/crates/tx/src/transact/candidate.rs").read_text(); design = Path("verification/kernel/6-erasure.md").read_text(); assert "erased: Vec<(TableRef, EntityId)>" in notice and "map(|(table, ids)| Op::Erase { table, ids })" in notice; assert notice.index("Err(rtdb_storage::Error::UnitErased") < notice.index("break;") < notice.index("Record::NoticeApplied"); assert ".filter(|(_, sealed)| generation.is_none_or(|generation| *sealed == generation))" in notice and "self.notice_laggards(Some(old.generation))" in rotation; assert "own.versions.clear()" in candidate; assert "reached.filter(|_| clean || forced)" in retirement and "namers.extend(self.notice_laggards(Some(old.generation)).await?)" in retirement; assert "min(β, s+1)" in design and "own later writes" in design; print("Checked the generation-scoped notice gate, entity-wide application, unreadable notice path and bounded fork requirement")'` (.): exit 0

Result: PASS
