#![cfg(feature = "shard")]
//! The erase job over a database of shards (SHARD-v2 R5c): a typed table whose rows carry the erasure unit on both
//! shards is purged in every shard's database, and the erase is purged for the member only once each is covered.
#![cfg(feature = "hosted")]

mod fixtures;

use std::sync::{Arc, atomic::{AtomicI64, Ordering}};

use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_shard::WriterShards as _;
use rtdb_typed::{submit as adapter, model::{ColumnDef, ColumnType, PlaceBy, TableDef, TableName, Value}};
use rtdb_value::{labels::DecisionVisibility, timestamp::Timestamp};
use uuid::Uuid;

use fixtures::hosted_cell::HostedCell;

const DATABASE: Uuid = Uuid::from_u128(0x5348_4152_4445_5241);
const UNIT: &[u8] = b"tenant/gone";

fn table() -> TableName { TableName::new("app", "rows").unwrap() }

fn define() -> adapter::Mutation {
    adapter::Mutation::Define(TableDef {
        table: table(),
        columns: vec![ColumnDef { name: "value".to_owned(), ty: ColumnType::Binary, nullable: true, backfill: None }],
        indexes: Vec::new(),
        valid_time: false,
        expires: false,
        place_by: None,
    })
}

/// The same table, placed across the owners by its keys' place (SHARD-v2 typed place_by).
fn define_placed() -> adapter::Mutation {
    let adapter::Mutation::Define(def) = define() else { unreachable!("a definition") };
    adapter::Mutation::Define(TableDef { place_by: Some(PlaceBy::place()), ..def })
}

/// A row of place `place` carrying `unit`.
fn put(id: &[u8], place: &[u8], unit: &[u8]) -> adapter::Mutation {
    adapter::Mutation::Put {
        table: table(),
        row: adapter::PutRow {
            bound_debits: Default::default(),
            id: id.to_vec(),
            place: place.to_vec(),
            units: [unit.to_vec()].into(),
            valid_from: None,
            valid_to: None,
            expires: None,
            columns: [("value".to_owned(), adapter::Term::Value(Value::Binary(b"pii".to_vec())))].into(),
        },
    }
}

fn erase(unit: &[u8]) -> adapter::Mutation {
    adapter::Mutation::Erase(adapter::EraseUnits { units: [unit.to_vec()].into(), permit: [5; 32], hold: None })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn placed_uniqueness_uses_both_sides_of_a_cell_split_after_takeover() {
    use rtdb_typed::model::{IndexDef, IndexKind};
    use rtdb_value::place::row_key;

    async fn submit(writer: &rtdb_writer::WriterHandle, retry: u8, ops: Vec<adapter::Mutation>) -> adapter::Evidence {
        let epoch = writer.adapter_writer().await.unwrap().epoch;
        let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
        let request = adapter::Submit { database_id, retry_key: vec![retry; 16], guards: vec![], ops, alternative: None, within: None };
        writer.adapter_submit(epoch, [4; 32], request, adapter::SubmitSeal::ReceiptOnly, None,
            DecisionVisibility::unrestricted()).await.unwrap().0.adapter.unwrap()
    }

    fn assert_duplicate(evidence: adapter::Evidence) {
        let refusal = match evidence {
            adapter::Evidence::Unrecorded(refusal) | adapter::Evidence::Refused(refusal) => refusal,
            other => panic!("expected a duplicate refusal, got {other:?}"),
        };
        let (_, cause) = refusal.site_and_cause();
        assert_eq!(cause, &adapter::Refusal::Duplicate { table: table(), index: "by_value".into() });
    }

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    let adapter::Mutation::Define(mut definition) = define_placed() else { unreachable!() };
    definition.indexes.push(IndexDef { name: "by_value".into(), kind: IndexKind::Ordered { columns: vec!["value".into()] } });
    clock.store(105, Ordering::SeqCst);
    assert!(matches!(submit(&writer, 1, vec![adapter::Mutation::Define(definition)]).await, adapter::Evidence::Applied { .. }));

    let place = b"one logical place";
    let head = writer.confirmed_head().await.unwrap();
    let table_ref = table().table_ref();
    let located = |id: &[u8]| rtdb_tx::typed::placer::declared_cell(&head, &table_ref, &row_key(place, id));
    let moved = b"existing";
    let moved_cell = located(moved);
    let moved_number = moved_cell.number().unwrap();
    assert_ne!(moved_cell, moved_cell.place().anchor_cell());
    let home = (0..256).map(|id| format!("candidate-{id}").into_bytes())
        .find(|id| located(id) != moved_cell).unwrap();
    let home_cell = located(&home);
    assert_eq!(home_cell.place(), moved_cell.place());
    let require = adapter::Mutation::RequireUnique(adapter::UniqueCondition {
        table: table(), index: "by_value".into(), place: place.to_vec(), values: vec![Value::Binary(b"pii".to_vec())],
    });
    clock.store(110, Ordering::SeqCst);
    assert!(matches!(submit(&writer, 2, vec![require.clone(), put(moved, place, UNIT)]).await, adapter::Evidence::Applied { .. }));
    writer.flush().await.unwrap();

    clock.store(120, Ordering::SeqCst);
    writer.start_shards_with(std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), vec![PlaceRange::of_cells(moved_number, u128::from(moved_number) + 1)]).await.unwrap();
    let reads = writer.shard_reads().await.unwrap().unwrap();
    assert_eq!(reads.placement.owner(moved_cell).shard, ShardId(1));
    assert_eq!(reads.placement.owner(home_cell).shard, ShardId::HOME);
    clock.store(130, Ordering::SeqCst);
    assert_duplicate(submit(&writer, 3, vec![require.clone(), put(&home, place, UNIT)]).await);
    writer.flush().await.unwrap();
    writer.shutdown().await.unwrap();

    clock.store(140, Ordering::SeqCst);
    let writer = cell.writer(DATABASE, 2).await;
    let reads = writer.shard_reads().await.unwrap().unwrap();
    assert_eq!(reads.placement.owner(moved_cell).shard, ShardId(1));
    assert_duplicate(submit(&writer, 4, vec![require.clone(), put(&home, place, UNIT)]).await);

    clock.store(150, Ordering::SeqCst);
    let remove = adapter::Mutation::Delete { table: table(), place: place.to_vec(), id: moved.to_vec() };
    let replace = submit(&writer, 5, vec![require.clone(), put(&home, place, UNIT), remove]).await;
    assert!(matches!(replace, adapter::Evidence::Applied { .. }), "{replace:?}");
    clock.store(160, Ordering::SeqCst);
    assert_duplicate(submit(&writer, 6, vec![require, put(moved, place, UNIT)]).await);
}

/// SHARD-v2 R5c: rows carrying a unit sit in both shards' databases; the erase by that unit names the shard's database
/// in its ledger entry, and the erase job reads and rewrites the shard's files as it does home's, recording the shard's
/// database covered. The member's purge needs home's and the shard's coverage both.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_erase_by_unit_is_covered_in_home_s_database_and_in_each_shard_s() {
    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    writer.start_shards_with(std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    // Shard 1 takes the places whose prefix lies in [0x40, 0x80): a quarter of them, so many rows reach both shards.
    writer.split_shard(ShardId::HOME, ShardId(1), vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }]).await.unwrap();
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    let submit = |retry: u8, ops| adapter::Submit { database_id, retry_key: vec![retry; 16], guards: vec![], ops, alternative: None, within: None };

    clock.store(105, Ordering::SeqCst);
    writer.adapter_submit(epoch, [4; 32], submit(1, vec![define()]), adapter::SubmitSeal::ReceiptOnly, None, rtdb_value::labels::DecisionVisibility::unrestricted()).await.unwrap();
    // 48 places, each one row carrying the unit, so both shards hold rows below the erase's version.
    let places: Vec<Vec<u8>> = (0..48u8).map(|index| vec![b'p', index]).collect();
    clock.store(110, Ordering::SeqCst);
    let rows = places.iter().map(|place| put(place, place, UNIT)).collect();
    writer.adapter_submit(epoch, [4; 32], submit(2, rows), adapter::SubmitSeal::ReceiptOnly, None, rtdb_value::labels::DecisionVisibility::unrestricted()).await.unwrap();
    writer.flush().await.unwrap();

    clock.store(120, Ordering::SeqCst);
    writer.adapter_submit(epoch, [4; 32], submit(3, vec![erase(UNIT)]), adapter::SubmitSeal::ReceiptOnly, None, rtdb_value::labels::DecisionVisibility::unrestricted()).await.unwrap();
    // The flush publishes each shard's root and home's root of roots listing them, over the erase's ledger entry.
    writer.flush().await.unwrap();

    let position = rtdb_fold_persisted::ledger::erase_ledger::listed(cell.storage().units(), "test", DATABASE).await.unwrap()[0];
    let entry = fixtures::suspension::erase_ledger_entry(&cell, "test", DATABASE, position).await;
    let shards = entry.shards();
    assert_eq!(shards.len(), 1, "the entry names the database of shard 1's stream, the one stream of its own: {entry:?}");

    let outcomes = cell.collector().run_erasures(DATABASE).await.unwrap();
    let outcome = outcomes.get(&position).expect("the erase job ran the erase");
    assert_eq!(outcome.audit, Some(Default::default()), "no shard's file still holds an erased version: {outcome:?}");
    for database in std::iter::once(&DATABASE).chain(&shards) {
        assert!(outcome.reached.contains(database), "the job reached {database}: {outcome:?}");
    }
    let evidence = rtdb_erasure::progress::EraseProgressRecords::new(cell.storage().units(), "test").evidence(DATABASE, position).await.unwrap();
    assert!(evidence.covered.contains_key(&DATABASE), "home's database is covered: {evidence:?}");
    for shard in &shards {
        assert!(evidence.covered.contains_key(shard), "shard database {shard} is covered, so the member's purge can reach Purged: {evidence:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merged_shard_erase_waits_for_disposal_and_the_witnessed_lease_deadline() {
    use rtdb_unit_store::reclaim_ledger::{CollectionKey, CollectionRecords, DisposalSettled};

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    writer.start_shards_with(std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), vec![PlaceRange::Prefixes {
        start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]),
    }]).await.unwrap();
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    for (retry, time, ops) in [
        (1, 105, vec![define_placed()]),
        (2, 110, vec![put(b"first", b"placed", UNIT)]),
        (3, 120, vec![erase(UNIT)]),
    ] {
        clock.store(time, Ordering::SeqCst);
        let request = adapter::Submit { database_id, retry_key: vec![retry; 16], guards: vec![], ops, alternative: None, within: None };
        writer.adapter_submit(epoch, [4; 32], request, adapter::SubmitSeal::ReceiptOnly, None,
            rtdb_value::labels::DecisionVisibility::unrestricted()).await.unwrap();
        writer.flush().await.unwrap();
    }

    let position = rtdb_fold_persisted::ledger::erase_ledger::listed(cell.storage().units(), "test", DATABASE).await.unwrap()[0];
    let entry = fixtures::suspension::erase_ledger_entry(&cell, "test", DATABASE, position).await;
    let [retired] = entry.shards().try_into().expect("the erase named the one placed shard");
    writer.merge_shard(ShardId(1)).await.unwrap();
    writer.flush().await.unwrap();
    // The merge retires the giver; home's collection ends it once P2′ holds (SHARD-v2 R60 P1 §4): home's checkpoint covers the merge
    // and home is rooted past v_m⁺, which a later write at a later time and two flush rounds give (GUESSED fixture, unrun).
    clock.store(125, Ordering::SeqCst);
    writer.adapter_submit(epoch, [4; 32], adapter::Submit {
        database_id, retry_key: vec![9; 16], guards: vec![], ops: vec![put(b"after", b"placed", b"tenant/after")], alternative: None, within: None,
    }, adapter::SubmitSeal::ReceiptOnly, None, rtdb_value::labels::DecisionVisibility::unrestricted()).await.unwrap();
    writer.flush().await.unwrap();
    writer.flush().await.unwrap();

    let records = CollectionRecords::new(cell.store().as_ref());
    let progress = rtdb_erasure::progress::EraseProgressRecords::new(cell.storage().units(), "test");
    assert!(records.disposal_settled(retired).await.unwrap().is_none());
    cell.set_keeper_interval(130, 130);
    let pending = cell.collector().run_erasures(DATABASE).await.unwrap_err();
    assert_eq!(pending.code.name, rtdb_log::errors::LOG_UNAVAILABLE.name);
    assert!(!progress.covered(DATABASE, position).await.unwrap().contains_key(&retired));

    let logkeeper_contract::Head::End { end, .. } = cell.logs().observer(retired).head().await.unwrap().value
        else { panic!("merging closed the shard log") };
    let settled = DisposalSettled { end: end.0, lease_deadline: rtdb_log::WitnessedDeadline::from_micros(4_000_000) };
    let key = CollectionKey::DisposalSettled { database: retired }.encode().unwrap();
    cell.store().create(&key, serde_json::to_vec(&settled).unwrap().into()).await.unwrap();

    cell.set_keeper_interval(3_999_999, 4_000_001);
    let pending = cell.collector().run_erasures(DATABASE).await.unwrap_err();
    assert_eq!(pending.code.name, rtdb_log::errors::LOG_UNAVAILABLE.name);
    assert!(!progress.covered(DATABASE, position).await.unwrap().contains_key(&retired));

    cell.set_keeper_interval(4_000_000, 4_000_001);
    cell.collector().run_erasures(DATABASE).await.unwrap();
    assert_eq!(progress.covered(DATABASE, position).await.unwrap().get(&retired), Some(&end.0));
}

/// SHARD-v2 R5c, ix-guard R28 (unrun; fixtures guessed, see VERIFY-DEBT): rows of one unit sit in a base file shard 1 flushed
/// and shard 2 took over by reference when `0x60..0x80` split off it. The erase by that unit is purged for both shards'
/// databases: the receiver is an erase-plan member once its root is listed (0896b8cc5f), and the member's purge needs the
/// receiver's copy rewritten or punctured as well, not only the giver's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_erase_by_unit_with_rows_in_a_shared_base_file_is_covered_in_the_giver_and_the_receiver() {
    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    writer.start_shards_with(std::num::NonZeroU32::new(3).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }]).await.unwrap();
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    let submit = |retry: u8, ops| adapter::Submit { database_id, retry_key: vec![retry; 16], guards: vec![], ops, alternative: None, within: None };

    clock.store(105, Ordering::SeqCst);
    writer.adapter_submit(epoch, [4; 32], submit(1, vec![define()]), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
    // Rows carrying the unit, in places on both sides of the later split, flushed by shard 1 into the file shard 2 will share.
    let places: Vec<Vec<u8>> = (0..48u8).map(|index| vec![b'p', index]).collect();
    clock.store(110, Ordering::SeqCst);
    let rows = places.iter().map(|place| put(place, place, UNIT)).collect();
    writer.adapter_submit(epoch, [4; 32], submit(2, rows), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
    writer.flush().await.unwrap();
    // Shard 2 takes the upper half of shard 1's places by reference: its base is shard 1's flushed image.
    writer.split_shard(ShardId(1), ShardId(2), vec![PlaceRange::Prefixes { start: [0x60, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }]).await.unwrap();
    writer.flush().await.unwrap();

    clock.store(120, Ordering::SeqCst);
    writer.adapter_submit(epoch, [4; 32], submit(3, vec![erase(UNIT)]), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
    writer.flush().await.unwrap();

    let position = rtdb_fold_persisted::ledger::erase_ledger::listed(cell.storage().units(), "test", DATABASE).await.unwrap()[0];
    let entry = fixtures::suspension::erase_ledger_entry(&cell, "test", DATABASE, position).await;
    let shards = entry.shards();
    assert_eq!(shards.len(), 2, "the entry names both shards' databases, the receiver's too: {entry:?}");

    // Before the erase job ran, the purge is pending for every member: no shard's copy is rewritten, the receiver's
    // included, and the progress records name no covered database (guessed: the entry alone records no coverage).
    let progress = rtdb_erasure::progress::EraseProgressRecords::new(cell.storage().units(), "test");
    let pending = progress.evidence(DATABASE, position).await.unwrap();
    for shard in &shards {
        assert!(!pending.covered.contains_key(shard), "the purge stays pending while shard database {shard}'s copy is not rewritten: {pending:?}");
    }
    assert_eq!(pending.patched + pending.punctured + pending.index_sections, 0, "nothing was rewritten or punctured yet: {pending:?}");

    let outcomes = cell.collector().run_erasures(DATABASE).await.unwrap();
    let outcome = outcomes.get(&position).expect("the erase job ran the erase");
    assert_eq!(outcome.audit, Some(Default::default()), "neither shard's copy of the shared file still holds an erased version: {outcome:?}");
    let evidence = progress.evidence(DATABASE, position).await.unwrap();
    for shard in &shards {
        assert!(evidence.covered.contains_key(shard), "shard database {shard} is covered, the receiver's included: {evidence:?}");
    }
    assert!(evidence.patched + evidence.punctured > 0, "the shared file's copy was rewritten or punctured, not skipped: {evidence:?}");
}

/// SHARD-v2 §4, §5, R5c (unrun; fixtures guessed, see VERIFY-DEBT): a table placed across the owners by its keys' place
/// takes 48 rows of one unit in a single typed submission that spans both owners, a cross-shard transaction. The erase by
/// that unit is a global record decided at home, and the erase job purges the unit's versions in home's database and in
/// shard 1's, the member's purge waiting for both.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_erase_by_unit_over_a_placed_table_is_covered_in_every_owner() {
    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    writer.start_shards_with(std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }]).await.unwrap();
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    let submit = |retry: u8, ops| adapter::Submit { database_id, retry_key: vec![retry; 16], guards: vec![], ops, alternative: None, within: None };

    clock.store(105, Ordering::SeqCst);
    writer.adapter_submit(epoch, [4; 32], submit(1, vec![define_placed()]), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
    let places: Vec<Vec<u8>> = (0..48u8).map(|index| vec![b'p', index]).collect();
    clock.store(110, Ordering::SeqCst);
    let rows = places.iter().map(|place| put(place, place, UNIT)).collect();
    writer.adapter_submit(epoch, [4; 32], submit(2, rows), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await
        .expect("a submission over both owners commits as one cross-shard transaction");
    writer.flush().await.unwrap();

    clock.store(120, Ordering::SeqCst);
    writer.adapter_submit(epoch, [4; 32], submit(3, vec![erase(UNIT)]), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await
        .expect("an erase by unit over a table placed across owners is a global record home decides");
    writer.flush().await.unwrap();

    let position = rtdb_fold_persisted::ledger::erase_ledger::listed(cell.storage().units(), "test", DATABASE).await.unwrap()[0];
    let entry = fixtures::suspension::erase_ledger_entry(&cell, "test", DATABASE, position).await;
    let shards = entry.shards();
    assert_eq!(shards.len(), 1, "the entry names the database of shard 1's stream: {entry:?}");

    let outcomes = cell.collector().run_erasures(DATABASE).await.unwrap();
    let outcome = outcomes.get(&position).expect("the erase job ran the erase");
    assert_eq!(outcome.audit, Some(Default::default()), "no owner's file still holds an erased version: {outcome:?}");
    for database in std::iter::once(&DATABASE).chain(&shards) {
        assert!(outcome.reached.contains(database), "the job reached {database}: {outcome:?}");
    }
    let evidence = rtdb_erasure::progress::EraseProgressRecords::new(cell.storage().units(), "test").evidence(DATABASE, position).await.unwrap();
    assert!(evidence.covered.contains_key(&DATABASE), "home's database is covered: {evidence:?}");
    for shard in &shards {
        assert!(evidence.covered.contains_key(shard), "shard database {shard} is covered, so the member's purge can reach Purged: {evidence:?}");
    }
}

/// SHARD-v2 R60 §4, §3 RE1 (UNRUN since its unignore; the restore in place at N > 1 runs through the shard runtime): a scoped erase's
/// closure at the owning shard survives a restore of the database of shards to before the erase, and the placement is kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scoped_erase_closure_survives_restore_at_the_owning_shard() {
    use std::{collections::BTreeSet, num::NonZeroU32};

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    writer.start_shards_with(NonZeroU32::new(2).unwrap()).await.unwrap();
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    let submit = |epoch, retry, mutation| writer.adapter_submit(
        epoch, [4; 32], adapter::Submit {
            database_id, retry_key: vec![retry; 16], guards: vec![], ops: vec![mutation], alternative: None, within: None,
        },
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted(),
    );

    clock.store(105, Ordering::SeqCst);
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let (definition, _) = submit(epoch, 1, define_placed()).await.unwrap();
    assert!(matches!(definition.adapter, Some(adapter::Evidence::Applied { .. })));
    writer.split_shard(ShardId::HOME, ShardId(1), vec![PlaceRange::Prefixes {
        start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]),
    }]).await.unwrap();
    let head = writer.confirmed_head().await.unwrap();
    let reads = writer.shard_reads().await.unwrap().unwrap();
    let table = table().table_ref();
    let other_owner = BTreeSet::from([ShardId(1)]);
    let place = (0..256).map(|id| format!("restore-{id}").into_bytes()).find(|name| {
        let place = rtdb_tx::typed::placer::declared_place(&head, &table, name);
        reads.placement.owner_shards_at(place, reads.placement.version()).unwrap() == other_owner
    }).unwrap();

    clock.store(110, Ordering::SeqCst);
    let (before, _) = submit(epoch, 2, put(b"before", &place, UNIT)).await.unwrap();
    assert!(matches!(before.adapter, Some(adapter::Evidence::Applied { .. })));
    writer.flush().await.unwrap();
    clock.store(120, Ordering::SeqCst);
    let (erase, _) = submit(epoch, 3, erase(UNIT)).await.unwrap();
    assert!(matches!(erase.adapter, Some(adapter::Evidence::Applied { .. })));
    writer.flush().await.unwrap();

    clock.store(130, Ordering::SeqCst);
    let restored = writer.restore_to(before.system_time, None).await.unwrap();
    assert_eq!(restored.cap, before.system_time);
    assert!(restored.cap < erase.system_time);
    let restored_head = writer.confirmed_head().await.unwrap();
    let restored_reads = writer.shard_reads().await.unwrap().unwrap();
    let restored_place = rtdb_tx::typed::placer::declared_place(&restored_head, &table, &place);
    assert_eq!(
        restored_reads.placement.owner_shards_at(restored_place, restored_reads.placement.version()).unwrap(),
        other_owner,
    );
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let (late, _) = submit(epoch, 4, put(b"late", &place, UNIT)).await.unwrap();
    assert!(matches!(
        late.adapter,
        Some(adapter::Evidence::Refused(adapter::Refusal::Erased { unit, .. })
            | adapter::Evidence::Unrecorded(adapter::Refusal::Erased { unit, .. })) if unit == UNIT
    ));
    let (unrelated, _) = submit(epoch, 5, put(b"free", &place, b"tenant/free")).await.unwrap();
    assert!(matches!(unrelated.adapter, Some(adapter::Evidence::Applied { .. })));
}

/// SHARD-v2 R53 (unrun; fixtures follow the merged-shard test and are guesses): a shard merged away before an erase is not
/// named by that erase's entry, yet its retired log, not yet collected, may hold the erased unit's versions. The family window
/// settles over the complete owner inventory the durable placement names, so the later erase also waits for the retired
/// database's settled disposal, and no member is woken to name it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_erase_after_a_merge_waits_for_the_retired_owner_database_it_does_not_name() {
    use rtdb_unit_store::reclaim_ledger::{CollectionKey, DisposalSettled};

    const LATER: &[u8] = b"tenant/later";
    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    writer.start_shards_with(std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), vec![PlaceRange::Prefixes {
        start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]),
    }]).await.unwrap();
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    let submit = |retry: u8, ops| adapter::Submit { database_id, retry_key: vec![retry; 16], guards: vec![], ops, alternative: None, within: None };
    for (retry, time, ops) in [
        (1, 105, vec![define_placed()]),
        (2, 110, vec![put(b"first", b"placed", UNIT), put(b"second", b"placed", LATER)]),
        (3, 120, vec![erase(UNIT)]),
    ] {
        clock.store(time, Ordering::SeqCst);
        writer.adapter_submit(epoch, [4; 32], submit(retry, ops), adapter::SubmitSeal::ReceiptOnly, None,
            rtdb_value::labels::DecisionVisibility::unrestricted()).await.unwrap();
        writer.flush().await.unwrap();
    }
    let listed = rtdb_fold_persisted::ledger::erase_ledger::listed(cell.storage().units(), "test", DATABASE).await.unwrap();
    let first = fixtures::suspension::erase_ledger_entry(&cell, "test", DATABASE, listed[0]).await;
    let [retired] = first.shards().try_into().expect("the first erase named the one placed shard");
    writer.merge_shard(ShardId(1)).await.unwrap();
    writer.flush().await.unwrap();

    clock.store(130, Ordering::SeqCst);
    writer.adapter_submit(epoch, [4; 32], submit(4, vec![erase(LATER)]), adapter::SubmitSeal::ReceiptOnly, None,
        rtdb_value::labels::DecisionVisibility::unrestricted()).await.unwrap();
    writer.flush().await.unwrap();
    let listed = rtdb_fold_persisted::ledger::erase_ledger::listed(cell.storage().units(), "test", DATABASE).await.unwrap();
    let position = *listed.last().unwrap();
    let later = fixtures::suspension::erase_ledger_entry(&cell, "test", DATABASE, position).await;
    assert!(later.shards().is_empty(), "the erase after the merge names no shard database");
    // The later write rooted home past v_m⁺: the next flush round's collection ends the retired giver once P2′ holds (SHARD-v2
    // R60 P1 §4; GUESSED fixture, unrun).
    writer.flush().await.unwrap();

    let progress = rtdb_erasure::progress::EraseProgressRecords::new(cell.storage().units(), "test");
    cell.set_keeper_interval(4_000_000, 4_000_001);
    let pending = cell.collector().run_erasures(DATABASE).await.unwrap_err();
    assert_eq!(pending.code.name, rtdb_log::errors::LOG_UNAVAILABLE.name, "the retired owner database is in the inventory");
    assert!(!progress.covered(DATABASE, position).await.unwrap().contains_key(&retired));

    let logkeeper_contract::Head::End { end, .. } = cell.logs().observer(retired).head().await.unwrap().value
        else { panic!("merging closed the shard log") };
    let settled = DisposalSettled { end: end.0, lease_deadline: rtdb_log::WitnessedDeadline::from_micros(4_000_000) };
    let key = CollectionKey::DisposalSettled { database: retired }.encode().unwrap();
    cell.store().create(&key, serde_json::to_vec(&settled).unwrap().into()).await.unwrap();
    cell.collector().run_erasures(DATABASE).await.unwrap();
    assert_eq!(progress.covered(DATABASE, position).await.unwrap().get(&retired), Some(&end.0),
        "the later erase covers the retired log through its terminal position");
}

/// SHARD-v2 R56 K7, K8 (unrun; guessed fixtures: the placed table of the tests above split over two shards, scoped from
/// its `Place`, an empty staged part at home, the host's own receipt and retry): a sharded Publish whose terminal part
/// erases by unit is answered only once the erase's ledger entry is written and the masking mark passed it, so the answer
/// already hides the erased unit from a later write, and its retry is answered the same way, with no second entry. The
/// fixture cannot read the mark itself (its registers are the opener's), so the mark is witnessed by what it gates: the
/// committed entry the answer returned over and the erased refusal of a write under the unit right after.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publish_carrying_a_scoped_erase_is_answered_only_after_the_masking_mark_passes_it() {
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
    use rtdb_writer::publication::PublicationAdmission;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    writer.start_shards_with(std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), vec![PlaceRange::Prefixes {
        start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]),
    }]).await.unwrap();
    let bind = writer.adapter_writer().await.unwrap();
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    let submit = |retry: u8, ops| adapter::Submit { database_id, retry_key: vec![retry; 16], guards: vec![], ops, alternative: None, within: None };
    for (retry, time, ops) in [
        (1, 105, vec![define_placed()]),
        (2, 110, vec![put(b"first", b"placed", UNIT)]),
    ] {
        clock.store(time, Ordering::SeqCst);
        writer.adapter_submit(bind.epoch, [4; 32], submit(retry, ops), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted())
            .await.unwrap();
        writer.flush().await.unwrap();
    }

    let admission = PublicationAdmission { writer: bind, grant: None };
    let id = PublicationId {
        database: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())),
        principal: [4; 32],
        key: vec![9; 16],
    };
    let empty = Part::new(Vec::new(), Vec::new(), None).unwrap();
    let staged = writer.stage_publication_part(admission, id.clone(), PartKey { cell: PartCell::HOME, name: vec![1] }, None, empty).await.unwrap();
    let tail = Part::new(Vec::new(), vec![erase(UNIT)], None).unwrap();
    clock.store(120, Ordering::SeqCst);
    let publish = || writer.publish_publication(
        admission, id.clone(), staged.manifest, Some(tail.clone()), None, DecisionVisibility::unrestricted(), adapter::SubmitSeal::ReceiptOnly,
    );
    let (receipt, _) = publish().await.expect("the Publish and its erase commit");
    assert!(matches!(receipt.adapter, Some(adapter::Evidence::Applied { .. })), "{receipt:?}");
    assert!(receipt.erasure.is_some(), "the answer carries the erasure it waited for: {receipt:?}");

    let units = cell.storage().units();
    let listed = rtdb_fold_persisted::ledger::erase_ledger::listed(units, "test", DATABASE).await.unwrap();
    assert_eq!(listed.len(), 1, "the answer is given over one written ledger entry: {listed:?}");
    let entry = fixtures::suspension::erase_ledger_entry(&cell, "test", DATABASE, listed[0]).await;
    assert_eq!(entry.shards().len(), 1, "the entry names the placed shard's database: {entry:?}");

    let (late, _) = writer.adapter_submit(
        bind.epoch, [4; 32], submit(3, vec![put(b"late", b"placed", UNIT)]), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted(),
    ).await.unwrap();
    assert!(matches!(
        &late.adapter,
        Some(adapter::Evidence::Refused(adapter::Refusal::Erased { unit, .. })
            | adapter::Evidence::Unrecorded(adapter::Refusal::Erased { unit, .. })) if unit == UNIT
    ), "the masking mark had passed the erase when it was acknowledged: {late:?}");

    let (retried, _) = publish().await.expect("a retry of the Publish is answered");
    assert_eq!(retried.basis, receipt.basis, "the retry answers the first receipt");
    assert!(retried.erasure.is_some());
    assert_eq!(rtdb_fold_persisted::ledger::erase_ledger::listed(units, "test", DATABASE).await.unwrap(), listed, "no second entry");
}

/// SHARD-v2 §5.1 K12, R52, R56 (unrun; guessed fixtures: a head fork child of the placed parent, placed over two
/// shards and so scoped, with its own rows of the unit on both owners, then the root's erase by unit after the fork; the child's own
/// write is what finds the family erase unresolved): a sharded fork member resolves its root's erase by a derived scoped `Xact`
/// of its own. The member's resolution lands in the family ledger, its owners fold the closure so a later write of the unit is
/// refused, a write of another unit is not, and the member's erase job covers its own shard database.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sharded_fork_member_resolves_its_root_s_erase_by_its_own_derived_scoped_erase() {
    const CHILD: Uuid = Uuid::from_u128(0x5348_4152_4445_5242);

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    cell.create(DATABASE).await;
    let parent = cell.writer(DATABASE, 1).await;
    let parent_epoch = parent.adapter_writer().await.unwrap().epoch;
    let id_of = |writer: &rtdb_writer::WriterHandle| rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    let parent_submit = |retry: u8, ops| adapter::Submit {
        database_id: id_of(&parent), retry_key: vec![retry; 16], guards: vec![], ops, alternative: None, within: None,
    };
    let places: Vec<Vec<u8>> = (0..48u8).map(|index| vec![b'p', index]).collect();
    clock.store(105, Ordering::SeqCst);
    parent.adapter_submit(parent_epoch, [4; 32], parent_submit(1, vec![define_placed()]), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted())
        .await.unwrap();
    parent.flush().await.unwrap();

    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork_at(rtdb_value::coord::DatabaseId(*CHILD.as_bytes()), at).await.unwrap();
    fixtures::lineage::bear_head_fork(&cell, CHILD, DATABASE, at, root).await;

    let child = cell.writer(CHILD, 1).await;
    child.start_shards_with(std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    child.split_shard(ShardId::HOME, ShardId(1), vec![PlaceRange::Prefixes {
        start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]),
    }]).await.unwrap();
    let child_epoch = child.adapter_writer().await.unwrap().epoch;
    let child_submit = |retry: u8, ops| adapter::Submit {
        database_id: id_of(&child), retry_key: vec![retry; 16], guards: vec![], ops, alternative: None, within: None,
    };
    clock.store(110, Ordering::SeqCst);
    let rows = places.iter().map(|place| put(place, place, UNIT)).collect();
    child.adapter_submit(child_epoch, [4; 32], child_submit(1, rows), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted())
        .await.expect("the member's rows of the unit land on both of its owners");
    child.flush().await.unwrap();

    // The root erases the unit after the fork; the member's next write finds the family erase unresolved and resolves it.
    clock.store(120, Ordering::SeqCst);
    parent.adapter_submit(parent_epoch, [4; 32], parent_submit(2, vec![erase(UNIT)]), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted())
        .await.unwrap();
    parent.flush().await.unwrap();
    cell.past_lease();
    clock.store(130, Ordering::SeqCst);
    let (free, _) = child.adapter_submit(
        child_epoch, [4; 32], child_submit(2, vec![put(b"free", &places[0], b"tenant/free")]), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted(),
    ).await.unwrap();
    assert!(matches!(free.adapter, Some(adapter::Evidence::Applied { .. })), "a write of another unit is unaffected: {free:?}");
    child.flush().await.unwrap();

    let units = cell.storage().units();
    let position = rtdb_fold_persisted::ledger::erase_ledger::listed(units, "test", DATABASE).await.unwrap()[0];
    let resolution = rtdb_fold_persisted::ledger::erase_ledger::resolution(units, "test", CHILD, DATABASE, position).await.unwrap();
    assert!(resolution.is_some(), "the member's derived erase is recorded as its resolution of the root's erase");

    let (late, _) = child.adapter_submit(
        child_epoch, [4; 32], child_submit(3, vec![put(b"late", &places[1], UNIT)]), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted(),
    ).await.unwrap();
    assert!(matches!(
        &late.adapter,
        Some(adapter::Evidence::Refused(adapter::Refusal::Erased { unit, .. })
            | adapter::Evidence::Unrecorded(adapter::Refusal::Erased { unit, .. })) if unit == UNIT
    ), "both of the member's owners closed the unit: {late:?}");

    let own = rtdb_fold_persisted::ledger::erase_ledger::listed(units, "test", CHILD).await.unwrap();
    assert!(!own.is_empty(), "the derived erase wrote the member's own ledger entry");
    let outcomes = cell.collector().run_erasures(CHILD).await.unwrap();
    assert!(outcomes.values().all(|outcome| outcome.audit == Some(Default::default())),
        "no owner's file of the member still holds a version of the erased unit: {outcomes:?}");
}

/// SHARD-v2 §5.1 K1, K3, X12 (R56, unrun): a database is scoped from its first `Place`, with no switch. Rows carrying a unit,
/// written and flushed while the database was never placed (N = 1, registering nothing), are registered by home's scan at the
/// first split before its `Place` appends; an erase by the unit after the split is then a scoped `Xact` whose ledger entry names
/// the shard that holds those rows, and a later write of the unit is refused `Erased`. Guessed fixture: the 48 places spread over
/// the quarter the split gives shard 1.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_erase_after_the_first_split_finds_the_rows_written_before_it() {
    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    writer.start_shards_with(std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    let bind = writer.adapter_writer().await.unwrap();
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    let submit = |retry: u8, ops| adapter::Submit { database_id, retry_key: vec![retry; 16], guards: vec![], ops, alternative: None, within: None };
    clock.store(105, Ordering::SeqCst);
    writer.adapter_submit(bind.epoch, [4; 32], submit(1, vec![define_placed()]), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
    let places: Vec<Vec<u8>> = (0..48u8).map(|index| vec![b'p', index]).collect();
    clock.store(110, Ordering::SeqCst);
    let rows = places.iter().map(|place| put(place, place, UNIT)).collect();
    writer.adapter_submit(bind.epoch, [4; 32], submit(2, rows), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
    writer.flush().await.unwrap();

    clock.store(120, Ordering::SeqCst);
    writer.split_shard(ShardId::HOME, ShardId(1), vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }]).await.unwrap();
    let bind = writer.adapter_writer().await.unwrap();
    clock.store(130, Ordering::SeqCst);
    writer.adapter_submit(bind.epoch, [4; 32], submit(3, vec![erase(UNIT)]), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted())
        .await.expect("the scoped erase commits");
    let units = cell.storage().units();
    let listed = rtdb_fold_persisted::ledger::erase_ledger::listed(units, "test", DATABASE).await.unwrap();
    assert_eq!(listed.len(), 1, "one scoped erase, one entry: {listed:?}");
    let entry = fixtures::suspension::erase_ledger_entry(&cell, "test", DATABASE, listed[0]).await;
    assert_eq!(entry.shards().len(), 1, "the entry names the shard that holds the rows written before the split: {entry:?}");

    clock.store(140, Ordering::SeqCst);
    let (late, _) = writer.adapter_submit(
        bind.epoch, [4; 32], submit(4, vec![put(b"late", &places[0], UNIT)]), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted(),
    ).await.unwrap();
    assert!(matches!(
        &late.adapter,
        Some(adapter::Evidence::Refused(adapter::Refusal::Erased { unit, .. })
            | adapter::Evidence::Unrecorded(adapter::Refusal::Erased { unit, .. })) if unit == UNIT
    ), "the unit is closed after the scoped erase: {late:?}");
}

/// The two-shard placed database of the tests above, scoped from its `Place`, with its table defined and one row of `UNIT`
/// written: the writer, its binding and the database id its submits name.
async fn scoped_placed(cell: &HostedCell, clock: &AtomicI64) -> (rtdb_writer::WriterHandle, adapter::AdapterWriter, [u8; 32]) {
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    writer.start_shards_with(std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), vec![PlaceRange::Prefixes {
        start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]),
    }]).await.unwrap();
    let bind = writer.adapter_writer().await.unwrap();
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    for (retry, time, ops) in [(1, 105, vec![define_placed()]), (2, 110, vec![put(b"first", b"placed", UNIT)])] {
        clock.store(time, Ordering::SeqCst);
        writer.adapter_submit(bind.epoch, [4; 32], adapter::Submit {
            database_id, retry_key: vec![retry; 16], guards: vec![], ops, alternative: None, within: None,
        }, adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
        writer.flush().await.unwrap();
    }
    (writer, bind, database_id)
}

/// SHARD-v2 R53, R37 (unrun; guessed fixtures: the placed table of the tests above split over two shards, scoped from its
/// `Place`, a protected part staged at home carrying `UNIT` and published into the durable root by a flush, the erase
/// submitted after it and not flushed, so the erase job reads the root that still names the part; the flush that follows
/// publishes the discard and the key custody retires once the lease clock passed both regions): a staged part carrying an
/// erased unit holds the family purge receipt (`erase-staging-held`) until the part is discarded and its payload keys are
/// retired in both regions, and the receipt then settles. While staging holds, every run of the erase job fails again and the
/// receipt stays pending (the due runner re-firing the job is `lifecycle_cutover`'s
/// `an_erase_job_held_by_staging_fires_again_and_settles_once_staging_clears`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_staged_part_carrying_an_erased_unit_holds_the_family_purge_receipt_until_it_is_discarded_and_its_keys_retired() {
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
    use rtdb_writer::publication::PublicationAdmission;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let (writer, bind, database_id) = scoped_placed(&cell, &clock).await;
    let writer = Arc::new(writer);
    let handle = rtdb_database::DatabaseHandle::open(Arc::clone(&writer));
    let admission = PublicationAdmission { writer: bind, grant: None };
    let id = PublicationId {
        database: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())),
        principal: [4; 32],
        key: vec![9; 16],
    };
    let carrying = Part::new(Vec::new(), vec![put(b"staged", b"placed", UNIT)], None).unwrap();
    writer.stage_publication_part(admission, id.clone(), PartKey { cell: PartCell::HOME, name: vec![1] }, None, carrying).await.unwrap();
    writer.flush().await.unwrap();

    clock.store(120, Ordering::SeqCst);
    writer.adapter_submit(bind.epoch, [4; 32], adapter::Submit {
        database_id, retry_key: vec![3; 16], guards: vec![], ops: vec![erase(UNIT)], alternative: None, within: None,
    }, adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
    let units = cell.storage().units();
    let position = rtdb_fold_persisted::ledger::erase_ledger::listed(units, "test", DATABASE).await.unwrap()[0];
    let progress = rtdb_erasure::progress::EraseProgressRecords::new(units, "test");
    let site = writer.erase_site().await.unwrap();
    let erased = rtdb_value::coord::Cut::new(*DATABASE.as_bytes(), position);

    // Staging holds: the pass fails retryably each time it runs, the claim names the database whose staging holds, and the
    // receipt is owed.
    for attempt in 0..2 {
        let held = cell.collector().run_erasures(DATABASE).await.unwrap_err();
        assert_eq!(held.code.name, rtdb_erasure::errors::ERASE_STAGING_HELD.name, "attempt {attempt}: {held:?}");
        let evidence = progress.evidence(DATABASE, position).await.unwrap();
        assert!(evidence.rewrite_staged.values().any(|staged| staged.contains(DATABASE.as_bytes())),
            "attempt {attempt}: the claim names home's staging as holding: {evidence:?}");
        assert!(!rtdb_database::purge_landed(&site, position).await.unwrap(), "attempt {attempt}: the receipt stays pending while staging holds");
        let head = handle.current_head().await.unwrap();
        let refusal = handle.erase_status(erased, &head, None).await.unwrap_err();
        assert_eq!(refusal.kind, rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::EraseStagingHeld));
    }

    // The flush publishes the root that discards the part; the lease clock passes the retirement of its keys in both regions.
    writer.flush().await.unwrap();
    cell.past_lease();
    cell.collector().run_erasures(DATABASE).await.expect("staging is clear, so the pass settles");
    assert!(rtdb_database::purge_landed(&site, position).await.unwrap(), "the family purge receipt settles once staging cleared");
    let head = handle.current_head().await.unwrap();
    assert!(matches!(handle.erase_status(erased, &head, None).await.unwrap(), rtdb_typed::purge::ErasureState::Purged { .. }));
}

/// SHARD-v2 R53 (unrun; guessed fixtures: the placed table of the tests above, an erase of `UNIT` and, after it, an erase of
/// `UNIT` and `LATER` together, whose rewrite can discharge the first): the positions a family purge receipt names are exactly
/// the positions of the completed claims it settled from, and the passes it counts are those claims' passes. Read from the
/// durable ledger entries and progress records with the pure settlement the database adapter runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_family_purge_receipt_names_the_positions_of_the_claims_it_settled_from() {
    use std::collections::{BTreeMap, BTreeSet};
    use rtdb_erasure::receipt::{Discharge, Position, settle};

    const LATER: &[u8] = b"tenant/later";
    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let (writer, bind, database_id) = scoped_placed(&cell, &clock).await;
    let both = adapter::Mutation::Erase(adapter::EraseUnits { units: [UNIT.to_vec(), LATER.to_vec()].into(), permit: [5; 32], hold: None });
    for (retry, time, ops) in [(3, 115, vec![put(b"second", b"placed", LATER)]), (4, 120, vec![erase(UNIT)]), (5, 130, vec![both])] {
        clock.store(time, Ordering::SeqCst);
        writer.adapter_submit(bind.epoch, [4; 32], adapter::Submit {
            database_id, retry_key: vec![retry; 16], guards: vec![], ops, alternative: None, within: None,
        }, adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
        writer.flush().await.unwrap();
    }
    cell.past_lease();
    cell.collector().run_erasures(DATABASE).await.unwrap();

    let units = cell.storage().units();
    let listed = rtdb_fold_persisted::ledger::erase_ledger::listed(units, "test", DATABASE).await.unwrap();
    let first = listed[0];
    let progress = rtdb_erasure::progress::EraseProgressRecords::new(units, "test");
    let mut closed: BTreeMap<u64, BTreeSet<[u8; 32]>> = BTreeMap::new();
    let mut evidence = BTreeMap::new();
    for &at in &listed {
        let entry = fixtures::suspension::erase_ledger_entry(&cell, "test", DATABASE, at).await;
        closed.insert(at, entry.units.iter().copied().collect());
        evidence.insert(at, progress.evidence(DATABASE, at).await.unwrap());
    }
    let positions: BTreeMap<u64, Position<'_>> = listed.iter().map(|at| (*at, Position { units: &closed[at], evidence: &evidence[at] })).collect();
    let receipt = settle(first, &positions).expect("the first erase settles from its ledger and progress records");
    assert!(rtdb_database::purge_landed(&writer.erase_site().await.unwrap(), first).await.unwrap(), "the adapter settles the same receipt");

    let discharged_at: BTreeSet<u64> = receipt.discharged.values().filter_map(|discharge| match discharge {
        Discharge::Rewritten { at, .. } | Discharge::Clear { at, .. } => Some(*at),
        Discharge::Disposed { .. } => None,
    }).collect();
    assert!(receipt.positions.contains(&first), "the erase's own position is always named");
    for at in &discharged_at {
        assert!(receipt.positions.contains(at), "a position whose completed claim discharged a database is named: {receipt:?}");
    }
    for at in receipt.positions.iter().filter(|at| **at != first) {
        assert!(discharged_at.contains(at), "a later position is named only if one of its claims discharged a database of the erase: {receipt:?}");
        assert!(closed[at].is_superset(&closed[&first]), "and only if its erase closes every unit the first closes");
    }
    for (at, pass) in &receipt.passes {
        assert!(receipt.positions.contains(at), "a counted pass belongs to a named position: {receipt:?}");
        assert!(evidence[at].swept_by_pass.contains_key(pass), "a counted pass recorded its work, so its claim is completed");
    }
    let sum = receipt.passes.iter().filter_map(|(at, pass)| evidence[at].swept_by_pass.get(pass).copied())
        .fold((0, 0), |(patched, punctured), work| (patched + work.patched, punctured + work.punctured));
    assert_eq!((receipt.work.patched, receipt.work.punctured), sum, "each attributed pass's work is counted once");
}
