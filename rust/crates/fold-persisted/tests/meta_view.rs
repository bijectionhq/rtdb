use rtdb_fold_persisted::meta::{BranchTable, FoldMeta, FoldMetaEffect, FoldMetaView};
use {rtdb_value::{error::Result, id::TableRef, timestamp::Timestamp, position::WireBasis as Basis}, rtdb_types::applied_cut::Cut};

#[test]
fn metadata_view_reads_the_held_cut() -> Result<()> {
    fn observe(view: &impl FoldMetaView, table: &TableRef) -> (Option<u64>, usize, u64) {
        (
            view.definition_at(table, Timestamp(10)).map(|definition| definition.generation),
            view.custody_origins().count(),
            view.store_history_floor(),
        )
    }

    let database = [1; 16];
    let table = TableRef::new("public", "docs");
    let before = FoldMeta::new(database);
    let after = before.advance(Cut { basis: Basis::new(database, 1), system_time: Timestamp(10) })?
        .apply(FoldMetaEffect::Define { table: table.clone(), definition: BranchTable { generation: 1, ..BranchTable::default() } })?
        .apply(FoldMetaEffect::CreateCustodyGroup { group: [2; 16] })?
        .apply(FoldMetaEffect::ReclaimStoreHistory { keep_from: 1 })?;

    assert_eq!(observe(&before, &table), (None, 0, 0));
    assert_eq!(observe(&after, &table), (Some(1), 1, 1));
    Ok(())
}
