use super::*;

crate::multi::test_support::cases::erased_family_fixture!();

#[tokio::test]
async fn a_chain_whose_ledgers_hold_more_than_the_erase_ledger_bytes_is_overloaded_on_erase() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "first")).await.unwrap();
    writer.apply_transaction(&put(2, 2, "second")).await.unwrap();
    writer.apply_transaction(&erase(3, 1)).await.unwrap();
    writer.options.erase_ledger_bytes = rtdb_fold_persisted::ledger::erase_ledger::SUBJECT_BYTES;
    let error = writer.apply_transaction(&erase(4, 2)).await.unwrap_err();
    assert_eq!((error.category, error.code.as_str()), (rtdb_value::error::AnomalyCategory::Busy, rtdb_fold_persisted::ledger::erase_ledger::OVERLOADED_ERASE),
        "two erased iids cost more than the bytes of one");
    let error = writer.erasure_work().refresh_ledgers().await.unwrap_err();
    assert_eq!(error.code.as_str(), rtdb_fold_persisted::ledger::erase_ledger::OVERLOADED_ERASE, "and each refresh refuses alike");
    writer.options.erase_ledger_bytes = 2 * rtdb_fold_persisted::ledger::erase_ledger::SUBJECT_BYTES;
    writer.erasure_work().refresh_ledgers().await.expect("two erased iids fit the bytes of two");
}

#[tokio::test]
async fn the_resolvers_head_reads_under_the_lineage_erasures() {
    use rtdb_fold_persisted::catalog::{Limits, UnpublishedBudget};
    use rtdb_fold_persisted::persisted::{CountRange, ReadKey};
    let (cell, _parent, mut child) = erased_in_a_family().await;
    cell.past_lease();
    child.erasure_work().refresh_ledgers().await.unwrap();
    let head = child.write_state.writer.as_ref().unwrap().pipeline.read_head(&put(9, 9, "probe")).unwrap();
    let key = ReadKey::Count { table: table(), range: CountRange::Present { columns: vec!["text".into()], valid_at: None } };
    let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: 1 << 20, l0_files_per_table: u32::MAX }).unwrap().admit(0, 0).unwrap();
    let reads = rtdb_fold_persisted::persisted::prefetch(&head, &child.buffers, &std::collections::BTreeSet::from([key.clone()]), head.cut(), &mut admission)
        .await.unwrap();
    assert_eq!(reads.count(&key), Some(1), "a constraint resolved at the writer's head never counts the erased row");
}

#[tokio::test]
async fn a_descendants_root_whose_ancestors_erase_job_fails_rearms_that_job_as_a_due_item() {
    let (cell, _parent, mut child) = erased_in_a_family().await;
    let due = Arc::new(DueItems::default());
    child.options.obligation_sink = Some(due.clone());
    let raw: Arc<dyn rtdb_unit_store::ObjectStore> = cell.store.clone();
    let ledger = rtdb_blob::key::ObjectKey::new(format!("data/test/erase-ledger/{}", DATABASE.simple())).unwrap();
    for entry in raw.list(Some(&ledger)).await.unwrap() {
        raw.delete(&entry.key).await.unwrap();
        raw.put(&entry.key, bytes::Bytes::from_static(b"not a ledger entry")).await.unwrap();
    }
    child.flush_cut.unrooted = Some(rtdb_fold_core::erasure::LedgerMark::empty());

    assert!(child.erasure_work().cover_unrooted().await.is_err(), "the parent's erase job cannot read its ledger");
    assert!(due.due(DATABASE, rtdb_store::directory::obligations::ObligationReason::Erase).is_some(), "the parent's erase job is due again");
    assert!(child.flush_cut.unrooted.is_none(), "the due item, not this writer's next root, carries the retry");
}

#[tokio::test]
async fn a_puncture_reaches_the_log_of_the_issuer_and_of_a_descendant_as_a_masking_record() {
    use rtdb_format::schema::Schema;
    let (cell, mut parent, mut child) = erased_in_a_family().await;
    let outcome = Collector::over(cell.passes.storage(), cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.punctured > 0, "{outcome:?}");
    let position = rtdb_fold_persisted::ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap()[0];
    let logged = |database: &WriterCore| database.state().entry_sections.iter().any(|entry| {
        entry.section(rtdb_fold_persisted::sections::Punctured::NAME)
            .and_then(|section| section.decode::<rtdb_fold_persisted::sections::Punctured>().ok())
            .is_some_and(|punctured| punctured.issuer == DATABASE.into() && punctured.erase.0 == position)
    });

    cell.at(5_000);
    parent.apply_transaction(&put(7, 9, "after the puncture")).await.unwrap();
    parent.forks().retained_root(None).await.unwrap();
    child.apply_transaction(&put(8, 9, "after the puncture")).await.unwrap();
    child.forks().retained_root(None).await.unwrap();
    assert!(logged(&parent) && logged(&child), "each writer of the subtree logs the puncture at its next root");
    for database in [DATABASE, CHILD] {
        assert!(rtdb_fold_persisted::ledger::erase_ledger::unlogged_punctures(cell.units().as_ref(), "test", DATABASE, database).await.unwrap().is_empty(),
            "a logged puncture is not logged again");
    }
}
