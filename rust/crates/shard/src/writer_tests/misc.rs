use super::*;

/// At N = 2 a scoped transaction is refused definitely before any shard decides it: its receipt is
/// projected by counting the `rtdb$batches` rows that write a label the scope reads up to its cut, which at N > 1 are
/// every shard's, so it is never inside one place, and §6, which reads rows rather than batches, does not count them
/// across streams. Nothing reaches home's log, and the shards go on writing.
#[tokio::test]
async fn a_database_of_two_shards_refuses_a_scoped_transaction_definitely_and_appends_nothing() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "row")).await.unwrap();
    writer.start_shards_with(std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    let log = writer.db_log.clone();
    let before = log.head().await.unwrap();
    let pipeline = crate::WriterHandle::new(writer);
    let labels = || rtdb_value::labels::LabelScope { read: BTreeSet::new(), write: BTreeSet::new() };

    let scoped = pipeline.transact_scoped(put(2, 2, "scoped"), labels(), [7; 32], rtdb_value::labels::ReaderScope::scoped(labels()).for_decision()).await.unwrap_err();
    assert_eq!(scoped.code.name, crate::SHARD_UNSUPPORTED, "{scoped:?}");

    assert_eq!(log.head().await.unwrap(), before);

    // A restricted decision reaches the shard writer (SHARD-v2 §4): the table is ungoverned, so nothing it reads is hidden.
    let mut guarded = put(3, 3, "restricted decision");
    guarded.guards.push(rtdb_tx::transact::Guard::Version {
        table: rtdb_value::id::TableRef::new("public", "notes"),
        id: rtdb_value::id::EntityId::Integer(3),
        valid_at: None,
        expect: rtdb_tx::transact::Version::Absent,
    });
    pipeline.transact_admitted(guarded, rtdb_value::labels::ReaderScope::PublicOnly.for_decision()).await.unwrap();

    let unscoped = pipeline.transact(put(4, 4, "unscoped")).await.unwrap();
    assert!(unscoped.basis.position() > 0, "the refusal left the shards writing");
}
