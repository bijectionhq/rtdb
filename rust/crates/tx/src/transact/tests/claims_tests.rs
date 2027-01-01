use super::*;

/// Whatever a later commit writes over a claimed row fails the claim, also where no statement at the claim's instant shows it:
/// a slice of the past, one of the future, an end of the row, and the same content once more after a delete.
#[tokio::test]
async fn a_row_claim_fails_after_any_later_write_of_the_row_and_holds_after_one_of_another() -> Result<()> {
    use rtdb_fold_persisted::live::TransactionBuffer;
    use rtdb_domain::claim::footprint::{ClaimFootprint, ClaimRegion};

    #[derive(Clone, Copy)]
    enum Write { Put(i64, Interval), Delete(Interval), Erase }

    let table = TableRef::new("public", "docs");
    let id = EntityId::Integer(1);
    let at = |position: u64| Cut { basis: Basis::new([1; 16], position), system_time: Timestamp(10 * position as i64) };
    let cases = [
        ("a slice of the past", false, vec![Write::Put(1, Interval::new(Timestamp(1), Timestamp(5))?)]),
        ("a slice of the future", false, vec![Write::Put(1, Interval::new(Timestamp(1_000), Timestamp(2_000))?)]),
        ("an end of the row", false, vec![Write::Delete(Interval::new(Timestamp(1_000), Interval::ALL.upper())?)]),
        ("a delete and the same row again", false, vec![Write::Delete(Interval::ALL), Write::Put(1, Interval::ALL)]),
        ("an erase", false, vec![Write::Erase]),
        ("another row", true, vec![Write::Put(2, Interval::ALL)]),
    ];
    for (name, holds, later) in cases {
        let store = rtdb_unit_store::memory::writer();
        let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let mut head = HeadState::empty(
            rtdb_storage_encoding::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
            rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), Default::default(), rtdb_keys::memory::lineage_keys(),
        );
        // The first version is covered at the claim's cut by the second.
        let put = Write::Put(1, Interval::ALL);
        let mut last = 0;
        for write in [put, put].into_iter().chain(later) {
            last += 1;
            let mut tx = TransactionBuffer::new(head.snapshot().clone(), db_writer::tx_key(at(last))?, Arc::clone(&budget))?;
            match write {
                Write::Put(id, valid) => tx.put(table.clone(), StructFields::from([("_id".into(), Value::I64(id))]), valid)?,
                Write::Delete(valid) => tx.delete(table.clone(), &id, valid)?,
                Write::Erase => tx.erase(table.clone(), &id)?,
            }
            let live = head.live().apply(&tx.stage()?)?;
            head = HeadState::from_parts((**head.catalog()).clone(), Arc::new(head.meta.advance(at(last))?), live, head.snapshot().lineage_keys().clone())?;
        }
        let iid = head.snapshot().lineage_keys().table(&table).of(&id);
        let keys = [db_writer::claim_read(&table, iid, true, 2), db_writer::claim_read(&table, iid, false, 2), ReadKey::BatchTime { pos: 2 }].into();
        let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
        let mut admission = rtdb_catalog::Admission::read(&budget)?;
        let held = rtdb_fold_persisted::persisted::prefetch(&head, &storage, &keys, at(last), &mut admission).await?;
        let reads = db_writer::Reads::new(&held, &head);
        let view = state::View { head: &head, cut: at(last), reads: &reads };
        for standing in [true, false] {
            let claim = ClaimEvidence {
                basis: at(2).basis, footprint: ClaimFootprint::from_regions([ClaimRegion::Row { table: table.clone(), iid, standing }]),
                binding: Default::default(), live_at: None, valid_at: None,
            };
            assert_eq!(decide::claim_unchanged(&view, &claim, at(last).system_time, &DecisionScope::unrestricted(),
                &decide::WrittenRows::default())?, holds, "{name}, standing: {standing}");
        }
    }
    Ok(())
}

#[test]
fn a_claim_over_a_row_whose_expiry_cannot_be_read_is_refused_whatever_else_changed() {
    let version = |position, expires: Value| Version {
        system_from: Timestamp(10), position: Some(position), valid: Interval::ALL,
        cells: Some(StructFields::from([("_expires".into(), expires)])),
    };
    let judged = crate::claim_step::Judged { position: 1, time: 10, live_at: 10, valid_at: 10, now: 11 };
    let later = version(2, Value::Null);
    assert!(decide::history_stands(&judged, &[version(1, Value::Null)]).unwrap());
    assert!(!decide::history_stands(&judged, std::slice::from_ref(&later)).unwrap());
    for history in [vec![version(1, Value::I64(11))], vec![later, version(1, Value::I64(11))]] {
        let refused = decide::history_stands(&judged, &history).unwrap_err();
        assert_eq!(refused.code, rtdb_fold_persisted::errors::EVENT_ROW);
    }
}

/// The row expires at 11.
#[tokio::test]
async fn a_sql_claim_fails_once_a_row_it_judged_alive_has_expired() -> Result<()> {
    let at = |time| (Some(time), Some(time));
    assert_claims_over_one_row(Some(11), Interval::ALL, &[
        ((None, None), 10, true), ((None, None), 11, false), (at(10), 11, false), (at(11), 12, true), (at(11), 10, false),
    ]).await
}

/// The row is valid in [11, 13). On a quiet database the cut stays at 10 while each retry judges at a later time, so a
/// boundary the statement already read must not fail its claim.
#[tokio::test]
async fn a_sql_claim_holds_past_a_valid_time_boundary_its_statement_already_read() -> Result<()> {
    let at = |time| (Some(time), Some(time));
    assert_claims_over_one_row(None, Interval::new(Timestamp(11), Timestamp(13))?, &[
        ((None, None), 10, true), ((None, None), 11, false), (at(10), 11, false), (at(11), 12, true), (at(12), 13, false),
        (at(13), 14, true), (at(11), 10, false),
    ]).await
}

/// A tracked query reads lifetimes at its cut, 10, and valid time at its node's clock. The first row expires at 11, so the
/// query at 12 still showed it, and one instant for both rules would let the claim pass at 13.
#[tokio::test]
async fn a_tracked_querys_claim_judges_a_lifetime_from_its_cut_and_valid_time_from_its_clock() -> Result<()> {
    assert_claims_over_one_row(Some(11), Interval::ALL, &[((None, Some(12)), 13, false), ((None, Some(12)), 10, true)]).await?;
    // The second row is valid in [11, 13). The clock at 12 read past its start, and a clock ahead of the commit saw it early.
    assert_claims_over_one_row(None, Interval::new(Timestamp(11), Timestamp(13))?, &[
        ((None, Some(12)), 12, true), ((None, Some(12)), 13, false), ((None, Some(11)), 10, false), ((None, Some(9)), 10, true),
    ]).await
}

#[test]
fn an_erase_only_submit_s_own_change_entries_leave_a_suspension_unbroken() {
    use rtdb_submit::submit::{EraseScope, Mutation as AdapterMutation, Submit};
    use rtdb_typed_index::seek::Index;
    use rtdb_schema::model::TableName;
    let notes = TableName { schema: "app".into(), name: "notes".into() };
    let typed = |ops: Vec<AdapterMutation>| GuardedWrite::adapter([4; 32], Submit {
        blinding: None,
        database_id: [1; 32], retry_key: test_key(&[9; 16]), guards: Vec::new(), ops, within: None,
    });
    let erase = || AdapterMutation::Erase(EraseScope { scope_keys: [b"unit/subject".to_vec()].into() });
    let put = |table: TableRef| Effect::Put {
        table, valid: Interval::ALL, cells: StructFields::from([("_id".into(), Value::Utf8("a".into()))]),
    };
    let erased = Effect::EraseVersions {
        table: notes.table_ref(), id: EntityId::Binary(vec![1]), iid: rtdb_storage_encoding::id::Iid::default(), versions: Vec::new(), ends_visible: true,
        kept_counts: Default::default(),
    };
    let changes = || vec![erased.clone(), put(Index::Changes.of(&notes))];
    let beyond = |request: Option<&GuardedWrite>, effects: &[Effect]| {
        let recorded = request.map(|request| {
            RecordedRequest::of(request, Answered::Applied).unwrap().decode().unwrap()
        });
        crate::log_entry::effects_commit_beyond_erasure(recorded.as_ref().and_then(|recorded| recorded.submission()), effects)
    };
    let markers = [Effect::Put {
        table: crate::erased_units::marker_table(), valid: Interval::ALL,
        cells: StructFields::from([("_id".into(), crate::erased_units::marker_id(b"unit/subject").as_value())]),
    }];
    assert!(!beyond(Some(&typed(vec![erase()])), &markers), "a unit is closed even when no rows carried it");
    assert!(beyond(None, &markers), "a record without the erase request cannot derive the marker");
    assert!(!beyond(Some(&typed(vec![erase()])), &[erased.clone(), put(Index::Changes.of(&notes))]),
        "an erase's own change entry");
    assert!(beyond(Some(&typed(vec![erase()])), &[erased.clone(), put(notes.table_ref())]), "a put of the erased table");
    assert!(beyond(Some(&typed(vec![erase()])), &[erased.clone(), put(TableRef::new("app", "other$changes"))]),
        "the change entry of a table the record does not erase");
    let client = AdapterMutation::Put { table: notes.clone(), row: rtdb_submit::submit::PutRow {
        key: rtdb_schema::model::PrimaryKey { prefix: b"home".to_vec(), suffix: b"a".to_vec() }, units: Default::default(),
        valid_from: None, valid_to: None, expires: None, columns: Default::default(),
    } };
    assert!(beyond(Some(&typed(vec![erase(), client])), &changes()), "a client's put beside an erase is never derived");
    assert!(beyond(None, &changes()), "a record without its request derives nothing");

    let resolves = Effect::FamilyErase { issuer: [3; 16], position: 11, units: vec![[5; 32]], part: 0, more: false };
    let resolution = |written: Effect| [erased.clone(), written, resolves.clone()];
    let balance = || put(rtdb_bounds::bound::bounds_table().table.table_ref());
    assert!(!beyond(None, &resolution(put(Index::Changes.of(&notes)))), "a resolution posts the change of the row it erases");
    assert!(beyond(None, &resolution(put(notes.table_ref()))), "a resolution puts no row");
    assert!(!beyond(None, &resolution(balance())), "a resolution gives back what the row took from its bound");
    assert!(!beyond(Some(&typed(vec![erase()])), &[erased.clone(), balance()]), "and so does an erase");
    assert!(beyond(None, &[balance()]), "a bound changed by nothing that erases");
}

#[test]
fn only_erasure_effects_leave_a_suspension_unbroken() {
    let table = || TableRef::new("public", "notes");
    assert!(!Effect::commits_beyond_erasure(&Effect::Erase {
        table: table(),
        id: EntityId::Binary(vec![1]),
    }));
    assert!(!Effect::commits_beyond_erasure(&Effect::EraseVersions {
        table: table(),
        id: EntityId::Binary(vec![1]),
        iid: rtdb_storage_encoding::id::Iid([1; 16]),
        versions: Vec::new(),
        ends_visible: false,
        kept_counts: Default::default(),
    }));
    assert!(Effect::commits_beyond_erasure(&Effect::Delete {
        table: table(),
        id: EntityId::Binary(vec![1]),
        valid: Interval::ALL, units: Default::default(),
    }));
    assert!(Effect::commits_beyond_erasure(&Effect::DeletePlaced {
        table: table(),
        id: EntityId::Binary(vec![1]),
        iid: rtdb_storage_encoding::id::Iid::default(),
        valid: Interval::ALL, units: Default::default(),
    }));
}

/// A claim's basis past the last applied version is refused, though the batch-time lookup would answer one with the
/// head's time. A basis that an in-place restore undid is refused.
#[tokio::test]
async fn a_claim_basis_past_the_applied_version_or_undone_is_refused() -> Result<()> {
    use std::collections::BTreeSet;
    use rtdb_fold_persisted::{history::Restore, persisted::ReadKey};

    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let mut head = HeadState::empty(
        rtdb_storage_encoding::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    );
    let database_id = head.cut().basis.database_id();
    let basis = |position| Basis::new(database_id, position);
    for (position, time) in [(5, 10), (9, 20)] {
        let cut = Cut { basis: basis(position), system_time: Timestamp(time) };
        let write = rtdb_fold_persisted::live::TransactionBuffer::new(head.snapshot().clone(), db_writer::tx_key(cut)?, Arc::clone(&budget))?
            .stage()?;
        let live = head.live().apply(&write)?;
        let meta = Arc::new(head.meta.advance(cut)?);
        head = HeadState::from_parts((**head.catalog()).clone(), meta, live, head.snapshot().lineage_keys().clone())?;
    }
    let cut = head.cut();
    let applied = head.clone().with_applied_version(rtdb_storage_encoding::coord::Version(11));
    let reads = ReadSet::empty(cut);
    let prefix = db_writer::Reads::new(&reads, &applied);
    assert_eq!(state::claim_cut(&head.meta, &prefix, cut, basis(10))?, Cut { basis: basis(10), system_time: cut.system_time });
    assert_eq!(state::claim_cut(&head.meta, &prefix, cut, basis(12)).unwrap_err().code.name, "rtdb/unknown-basis");
    let future = [10, 12, u64::MAX];
    let keys: BTreeSet<ReadKey> = [5, 7].into_iter().chain(future).map(|pos| ReadKey::BatchTime { pos }).collect();
    let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    let mut admission = rtdb_catalog::Admission::read(&budget).unwrap();
    let prefetched = rtdb_fold_persisted::persisted::prefetch(&head, &storage, &keys, cut, &mut admission).await?;
    let reads = db_writer::Reads::new(&prefetched, &head);
    assert_eq!(reads.batch_time(u64::MAX)?, Some(Timestamp(20)));
    for position in future {
        assert_eq!(state::claim_cut(&head.meta, &reads, cut, basis(position)).unwrap_err().code.name, "rtdb/unknown-basis", "{position}");
        assert_eq!(state::exact(&reads, cut, basis(position)).unwrap_err().code.name, "rtdb/unknown-basis", "{position}");
    }
    assert_eq!(state::claim_cut(&head.meta, &reads, cut, basis(7))?.system_time, Timestamp(10));
    let mut other = database_id;
    other[0] ^= 0xff;
    assert_eq!(state::claim_cut(&head.meta, &reads, cut, Basis::new(other, 10)).unwrap_err().code.name, "rtdb/unknown-basis");

    let restored = head.meta.restored(Restore {
        position: 5, cap: Timestamp(10), marker_commit: Some(Timestamp(1_010)), at: 11, through: 10, root: [0; 32], scope_change: None, previous_marker: None,
    })?;
    for position in [7, 10] {
        assert_eq!(state::claim_cut(&restored, &reads, cut, basis(position)).unwrap_err().code.name, rtdb_value::error::CUT_UNDONE, "{position}");
    }
    assert_eq!(state::claim_cut(&restored, &reads, cut, basis(5))?.basis, basis(5), "5 itself is not undone");
    Ok(())
}

#[test]
fn a_record_declaring_or_writing_a_typed_table_reads_the_registry_and_each_written_row_s_history() -> Result<()> {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let head = HeadState::empty(
        rtdb_storage_encoding::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    );
    let state = TransactState::new(head.clone(), Arc::clone(&budget));
    let tx = |effects: Vec<Effect>| TransactionRecord::Tx(ResolvedTransact {
        receipt_units: Default::default(), ended_labels: Default::default(), dated_units: Vec::new(),
        fingerprint: [9; 32], receipt: receipt(b"key"), metadata: Metadata::default(), effects, receipt_namespace: None, admitted_at: Timestamp(30),
        census_moment: Timestamp(30), request: Some(request(b"key")), adapter_frame: None, opened: Default::default(), appended: None,
    });
    let typed = TableRef::new("app", "parts");
    let least = |table: &TableRef| super::super::db_writer::least_read(table, Timestamp(30));
    assert_eq!(least(&TableRef::new("public", "docs")), Timestamp(30));
    assert_eq!(least(&rtdb_bounds::bound::bounds_table().table.table_ref()), Timestamp(30), "each move of a bound holds from its commit on");
    assert_eq!(least(&typed), Timestamp::MIN, "a slice that the write leaves alone may expire");
    let registry = super::super::db_writer::whole_table(&crate::typed::cells::definitions());
    let TransactionRecord::Tx(mut declaration) = tx(vec![]);
    declaration.metadata.define(typed.clone(), BranchTable::default());
    assert_eq!(state.index_reads(&TransactionRecord::Tx(declaration)), BTreeSet::from([registry.clone()]));
    let placement = Effect::Place { table: typed.clone(), placement: rtdb_storage_encoding::id::PlacementClass::Home };
    assert_eq!(state.index_reads(&tx(vec![placement])), BTreeSet::from([registry.clone()]));
    let id = EntityId::Binary(b"row".to_vec());
    let keys = state.index_reads(&tx(vec![Effect::Delete { table: typed.clone(), id: id.clone(), valid: Interval::ALL, units: Default::default() }]));
    let iid = head.snapshot().row_iid(&typed, &id, None)?;
    assert_eq!(keys, BTreeSet::from([ReadKey::Believed { table: typed.clone(), iid, from: Timestamp::MIN }, registry.clone()]));
    let gone = state.index_reads(&tx(vec![Effect::Erase { table: typed.clone(), id: id.clone() }]));
    assert_eq!(gone, keys, "an erase changes the entries of what stands, as a delete does");
    let erased = Effect::EraseVersions {
        table: typed, id: EntityId::Binary(rtdb_storage_encoding::row_key::row_key(b"home", b"row")),
        iid, versions: Vec::new(), ends_visible: true, kept_counts: Default::default(),
    };
    assert_eq!(
        state.index_reads(&tx(vec![erased])),
        BTreeSet::from([registry]),
    );
    let plain = Effect::Erase { table: TableRef::new("public", "docs"), id: EntityId::String("a".into()) };
    assert!(state.index_reads(&tx(vec![plain])).is_empty(), "a table that is not typed derives no entry");
    Ok(())
}

#[tokio::test]
async fn catalog_replacement_invalidates_an_empty_boundary_publication() -> Result<()> {
    use crate::replay::{Committed, StagedBatch, StagedFrame};
    use rtdb_storage_encoding::coord::Lsn;
    use rtdb_catalog::publish::RootPublish;
    use rtdb_fold_persisted::{catalog::roots, sections::{FlushCut, RootPublish as Publication}};
    use rtdb_format_keys::log_record::ContinuingRecord;
    use crate::record_codec::Entry;
    use rtdb_storage_encoding::coord::{Lsn as RootLsn, Version, WriterEpoch};

    let catalogs = crate::follower::tests::test_catalogs();
    let db = uuid::Uuid::from_bytes([7; 16]);
    let empty = roots::empty(db, &catalogs);
    let before = Cut { basis: Basis::new(db.into_bytes(), 1), system_time: Timestamp(10) };
    let meta = empty.meta.advance(before)?;
    let window = meta.readable_window();
    let image = catalogs.checkpoint(empty.catalog(), &meta)?;
    let through = RootLsn(1);
    let (root, sealed) = roots::write_root(&image, empty.catalog(), through, &catalogs.store).await?;
    let publish = RootPublish {
        through, frontier: Version(1), root: root.digest, fold: sealed.fold_digest(through)?,
        chain: [1; 32], t_through: before.system_time,
        reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
    };
    let beacon = |sections| Entry {
        epoch: WriterEpoch(1), witnessed: Vec::new(), fork: None, coordinates: Default::default(),
        record: ContinuingRecord::Beacon, sections,
    };
    let boundary = |end| rtdb_history::Entry::single(&FlushCut::Boundary { end: RootLsn(end), through_tx: None });
    let open = || Committed::from_root_object(db, &catalogs, window, publish.clone());
    let mut restored = open().await?;
    assert!(restored.names_newest_root());
    let original = restored.transactions.head().clone();
    restored.transactions.rebase(original.localize_fork_pages().await?)?;
    assert!(!restored.names_newest_root());
    assert!(restored.publication_at(Lsn(1)).is_none());
    restored.transactions.rebase(original)?;
    assert!(restored.names_newest_root());
    restored.apply(Lsn(2), beacon(boundary(1)?), 0).await?;
    assert_eq!(restored.publication_at(Lsn(1)), Some(&publish));
    restored.apply(Lsn(3), beacon(boundary(2)?), 0).await?;
    assert!(restored.publication_at(Lsn(1)).is_none());

    let mut staged = Committed::over(empty.with_meta(Arc::new(meta)), &catalogs, window, Lsn(2), None).await?;
    staged.chain = Some(crate::replay::published_chain(&publish));
    assert!(staged.publication_at(Lsn(1)).is_none());
    let publication = || rtdb_history::Entry::single(&Publication(publish.clone()));
    staged.apply(Lsn(2), beacon(publication()?), 0).await?;
    assert!(staged.names_newest_root());

    let table = TableRef::new("public", "docs");
    let mut erase = native_request(b"boundary-erase");
    erase.then = Effects::rows(vec![RowEffect::Erase {
        table: table.clone(), ids: vec![EntityId::Integer(1)],
    }]);
    let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(
        Arc::clone(&catalogs.store), 4 << 20, Arc::clone(&catalogs.monotonic),
    ));
    let append = prepare_typed(&staged.transactions, &buffers, &erase, 3, None).await?;
    let cut = append.cut();
    let meta = Arc::clone(append.meta());
    let (batch, decision) = StagedBatch::from_decision(append)?;
    let sections = decision.materialize()?.body().unwrap().clone();
    let mut entry = beacon(sections.clone());
    let before = staged.transactions.cut();
    let previous = Arc::clone(&staged.transactions.head().meta);
    let stale = StagedFrame { at: Lsn(3), entry: &mut entry, charge: 0, batch: &batch, meta: &previous };
    assert!(staged.apply_staged_group(&mut [stale])?.is_none());
    assert_eq!(staged.transactions.cut(), before);
    assert!(entry.sections == sections);

    // The acknowledged entry is not the one this decision emitted, so the decision's rows are not installed for it.
    let mut other = beacon(boundary(2)?);
    let foreign = StagedFrame { at: Lsn(3), entry: &mut other, charge: 0, batch: &batch, meta: &meta };
    assert!(staged.apply_staged_group(&mut [foreign])?.is_none());
    assert_eq!(staged.transactions.cut(), before);

    let frame = StagedFrame { at: Lsn(3), entry: &mut entry, charge: 0, batch: &batch, meta: &meta };
    assert!(staged.apply_staged_group(&mut [frame])?.is_some());
    assert_eq!(staged.transactions.cut(), cut);

    let mut replayed = open().await?;
    replayed.apply(Lsn(2), beacon(boundary(1)?), 0).await?;
    assert!(replayed.apply(Lsn(3), beacon(sections), 0).await?.is_some());
    for state in [&staged, &replayed] {
        assert_eq!(state.transactions.head().catalog().last_erase(&table), Some(Version(3)));
        assert!(state.publication_at(Lsn(1)).is_none());
    }
    let error = replayed.apply(Lsn(4), beacon(publication()?), 0).await.unwrap_err();
    assert_eq!(error.code, rtdb_tx_contract::errors::MULTI_REPLAY);
    assert_eq!(error.message.as_deref(), Some("The re-published root is not the applied catalog"));
    assert_eq!(replayed.head, Lsn(3));
    assert!(replayed.publication_at(Lsn(1)).is_none());
    Ok(())
}

/// The first frame defines a placed table, the second puts a row that only that placement keys, and the third adds a column to
/// the definition. The group is not promoted, and the ordinary replay takes each frame at the head that the one before it left.
#[tokio::test]
async fn a_group_that_holds_a_definition_is_left_whole_for_the_ordinary_replay() -> Result<()> {
    use crate::replay::{Committed, StagedBatch, StagedFrame};
    use rtdb_storage_encoding::coord::Lsn;
    use rtdb_catalog::publish::RootPublish;
    use rtdb_fold_persisted::{catalog::roots, sections::FlushCut};
    use rtdb_format_keys::log_record::ContinuingRecord;
    use crate::record_codec::Entry;
    use rtdb_schema::model::{ColumnDef, ColumnType, TableDef, TableName, Value};
    use rtdb_submit::submit::{Mutation, PutRow, Term};
    use rtdb_storage_encoding::coord::{Lsn as RootLsn, Version, WriterEpoch};

    let catalogs = crate::follower::tests::test_catalogs();
    let db = BoundedSeats::DATABASE.uuid();
    let empty = roots::empty(db, &catalogs);
    let before = Cut { basis: Basis::new(db.into_bytes(), 1), system_time: Timestamp(10) };
    let meta = empty.meta.advance(before)?;
    let window = meta.readable_window();
    let image = catalogs.checkpoint(empty.catalog(), &meta)?;
    let (root, sealed) = roots::write_root(&image, empty.catalog(), RootLsn(1), &catalogs.store).await?;
    let publish = RootPublish {
        through: RootLsn(1), frontier: Version(1), root: root.digest, fold: sealed.fold_digest(RootLsn(1))?,
        chain: [1; 32], t_through: before.system_time,
        reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
    };
    let beacon = |sections| Entry {
        epoch: WriterEpoch(1), witnessed: Vec::new(), fork: None, coordinates: Default::default(),
        record: ContinuingRecord::Beacon, sections,
    };
    let boundary = || rtdb_history::Entry::single(&FlushCut::Boundary { end: RootLsn(1), through_tx: None });
    let mut grouped = Committed::from_root_object(db, &catalogs, window, publish.clone()).await?;
    grouped.apply(Lsn(2), beacon(boundary()?), 0).await?;
    let mut replayed = Committed::from_root_object(db, &catalogs, window, publish).await?;
    replayed.apply(Lsn(2), beacon(boundary()?), 0).await?;

    let table = TableName::new("app", "notes").unwrap();
    let column = |name: &str| ColumnDef { name: name.into(), ty: ColumnType::Int64, nullable: true, backfill: None };
    let define = |columns| Mutation::Define(TableDef {
        table: table.clone(), columns, indexes: Vec::new(), valid_mode: false.into(), expires: false,
        primary_key: vec!["_id".into()], partition_by: Some("_id".to_owned()),
    });
    let put = Mutation::Put { table: table.clone(), row: PutRow {
        key: rtdb_schema::model::PrimaryKey { prefix: b"tenant".to_vec(), suffix: b"n1".to_vec() }, units: Default::default(),
        valid_from: None, valid_to: None, expires: None, columns: [("body".into(), Term::Value(Value::Int64(1)))].into(),
    } };
    let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(
        Arc::clone(&catalogs.store), 4 << 20, Arc::clone(&catalogs.monotonic),
    ));
    let mut author = grouped.transactions.clone();
    let mut decided = Vec::new();
    for (position, op) in (3..).zip([define(vec![column("body")]), put, define(vec![column("body"), column("extra")])]) {
        let request = BoundedSeats::request(position as u8, vec![op], DecisionScope::unrestricted());
        let append = prepare_typed(&author, &buffers, &request, position, None).await?;
        assert_eq!(author.adopt_prepared(&append)?.outcome, Outcome::Then);
        let meta = Arc::clone(append.meta());
        let (batch, decision) = StagedBatch::from_decision(append)?;
        let sections = decision.materialize()?.body().unwrap().clone();
        decided.push((Lsn(position), beacon(sections.clone()), batch, meta));
        replayed.apply(Lsn(position), beacon(sections), 0).await?.expect("a decision answers its receipt");
    }

    let mut frames: Vec<_> = decided.iter_mut()
        .map(|(at, entry, batch, meta)| StagedFrame { at: *at, entry, charge: 0, batch, meta }).collect();
    assert!(grouped.apply_staged_group(&mut frames)?.is_none(), "the binding of a staged batch takes no definition");
    for (at, entry, ..) in decided {
        grouped.apply(at, entry, 0).await?.expect("a frame of the group keeps its sections");
    }
    let (left, right) = (grouped.transactions.head(), replayed.transactions.head());
    let stored = table.table_ref();
    assert_eq!(left.cut(), right.cut());
    assert!(!left.snapshot().placement(&stored).is_home());
    assert_eq!(left.snapshot().placement(&stored), right.snapshot().placement(&stored));
    let basis = left.cut().basis;
    assert!(left.meta.definition(&stored, basis).is_some());
    assert_eq!(left.meta.definition(&stored, basis), right.meta.definition(&stored, basis));
    Ok(())
}
