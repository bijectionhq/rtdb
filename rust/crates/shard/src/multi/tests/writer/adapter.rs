use rtdb_value::labels::DecisionVisibility;
use bytes::Bytes;
use rtdb_index::total::Overflow;
use logkeeper_contract::{HeadVersion, Heads, Next, SegmentReads, Sealed};
use rtdb_fold_persisted::census::Totals;
use rtdb_fold_persisted::durable_roots::recovery::Won;
use rtdb_format::census::COUNTER_FIELD;
use rtdb_typed::submit::{self as adapter, AddResult, Branch, Evidence, Guard, Key, Refusal};
use rtdb_tx::transact::Receipt;
use rtdb_tx::transaction_api::settlement::Outcome;
use rtdb_value::error::ADAPTER_FENCED;

use super::*;

crate::test_support::cases::typed_submission_fixture!();

/// The erasure unit the versions an erase reaches carry.
const UNIT: &[u8] = b"unit/subject";

/// Every adapter row `database` reads at `cut` with its newest version a put, as (storage key, stored cells).
async fn stored_rows_at(database: &WriterCore, cut: rtdb_value::coord::TimedCut) -> Vec<(Vec<u8>, StructFields<Value>)> {
    use rtdb_fold_persisted::catalog::{Limits, UnpublishedBudget};
    use rtdb_fold_persisted::persisted::ReadKey;
    use rtdb_format::event::StoredOperation;
    let table = adapter_table().table_ref();
    let head = database.head();
    let range = ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() };
    let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: 16 << 20, l0_files_per_table: 64 }).unwrap().admit(0, 0).unwrap();
    let events = rtdb_fold_persisted::persisted::prefetch(&head, &database.buffers(), &std::collections::BTreeSet::from([range]), cut, &mut admission).await.unwrap();
    events.range(&table, &[], &[]).unwrap().iter().filter_map(|(key, versions)| {
        let StoredOperation::Put(cells) = &versions.first()?.operation else { return None; };
        Some((key.clone(), cells.clone()))
    }).collect()
}

async fn stored_rows(database: &WriterCore) -> Vec<(Vec<u8>, StructFields<Value>)> {
    stored_rows_at(database, database.head().cut()).await
}

fn expiring_put(place: &[u8], id: &[u8], expires: i64) -> adapter::Mutation {
    let adapter::Mutation::Put { table, mut row } = put_value(id, b"row") else { unreachable!() };
    row.place = place.to_vec();
    row.expires = Some(adapter::Instant::At(expires));
    adapter::Mutation::Put { table, row }
}

/// The adapter rows holding a value that `database` reads at `cut`, as (id, value).
async fn adapter_rows_at(database: &WriterCore, cut: rtdb_value::coord::TimedCut) -> Vec<(Vec<u8>, Vec<u8>)> {
    stored_rows_at(database, cut).await.into_iter().filter_map(|(key, cells)| {
        let (_, id) = rtdb_value::place::split_key(&key)?;
        let Some(Value::Binary(value)) = cells.get("value") else { return None; };
        Some((id.to_vec(), value.clone()))
    }).collect()
}

/// The adapter rows holding a value that `database`'s head reads, as (id, value).
async fn adapter_rows(database: &WriterCore) -> Vec<(Vec<u8>, Vec<u8>)> {
    adapter_rows_at(database, database.head().cut()).await
}

/// The counter column of the adapter row `id` at `database`'s head.
async fn counter_of(database: &WriterCore, id: &[u8]) -> Option<i64> {
    let key = adapter_key(id);
    stored_rows(database).await.into_iter().find(|(stored, _)| *stored == key).and_then(|(_, cells)| match cells.get(COUNTER_FIELD) {
        Some(Value::I64(value)) => Some(*value),
        _ => None,
    })
}

/// The census totals of `rows`, recounted from their stored cells as the census measures a row of a table without
/// declared indexes: its storage key, and its document without `_id` or the written basis.
fn recount<'a>(rows: impl Iterator<Item = &'a (Vec<u8>, StructFields<Value>)>) -> Totals {
    use rtdb_value::canonical_size::document_bytes;
    rows.fold(Totals::default(), |mut total, (key, cells)| {
        let mut document = cells.clone();
        document.remove("_id");
        document.remove(rtdb_format::SystemColumn::WrittenBasis.name());
        document.retain(|_, value| !matches!(value, Value::Undefined));
        total.live_keys += 1;
        total.logical_key_bytes += key.len() as u64 + 1;
        total.logical_value_bytes += document_bytes(&document).unwrap();
        total
    })
}

/// The census totals of the stored `rows` the census group `group` holds.
fn recount_group(rows: &[(Vec<u8>, StructFields<Value>)], group: &rtdb_format::census::CensusGroup) -> Totals {
    let table = adapter_table().table_ref();
    recount(rows.iter().filter(|(key, _)| group.admits(&table, key)))
}

/// The place of the test row named `name`: a member of the family its name names up to its first slash, so a family
/// census group or fork filter entry holds exactly the rows whose names start with the family and a slash.
fn family_place(name: &[u8]) -> Vec<u8> {
    match name.iter().position(|byte| *byte == b'/') {
        Some(split) => [&name[..split], b"\0".as_slice(), &name[split + 1..]].concat(),
        None => name.to_vec(),
    }
}

/// A put of the adapter row named `name` at its [`family_place`], carrying `units`.
fn put_in_family(name: &[u8], value: &[u8], units: &[&[u8]]) -> adapter::Mutation {
    let mut op = adapter_put(name, value, units);
    if let adapter::Mutation::Put { row, .. } = &mut op {
        row.place = family_place(name);
    }
    op
}

fn delete_in_family(name: &[u8]) -> adapter::Mutation {
    adapter::Mutation::Delete { table: adapter_table(), place: family_place(name), id: name.to_vec() }
}

/// The census group `name` of the adapter rows `selector` admits.
fn adapter_group(name: &str, selector: rtdb_value::place::Selector) -> rtdb_format::census::CensusGroup {
    rtdb_format::census::CensusGroup { name: name.into(), table: adapter_table().table_ref(), selector }
}

fn family(bytes: &[u8]) -> rtdb_value::place::Selector { rtdb_value::place::Selector::Family(bytes.to_vec()) }

fn places(places: &[&[u8]]) -> rtdb_value::place::Selector {
    rtdb_value::place::Selector::Places(places.iter().map(|place| place.to_vec()).collect())
}

/// The fork filter entry of the adapter rows `selector` admits, with ids in `ids` when given.
fn adapter_entry(selector: rtdb_value::place::Selector, ids: Option<(&[u8], Option<&[u8]>)>) -> rtdb_history::fork_filter::ForkFilterEntry {
    let ids = ids.map(|(start, end)| rtdb_history::fork_filter::ForkIdRange::new(start.to_vec(), end.map(<[u8]>::to_vec)).unwrap());
    rtdb_history::fork_filter::ForkFilterEntry::new(adapter_table().table_ref(), selector, ids).unwrap()
}

fn assert_filtered_genesis(
    log: &rtdb_log::segment_log::SegmentLog, at: logkeeper_contract::Lsn, opened: &[u8],
    fork: &rtdb_fold_persisted::durable_roots::ForkRoot, filter: rtdb_history::fork_filter::ForkFilter,
) {
    use rtdb_value::schema::Schema;
    use rtdb_history::{Entry, lineage::{ForkCatalog, ForkFilterOpening}};
    use rtdb_tx::log_entry::RecordLog;

    let entry = log.decode(at, opened).unwrap();
    assert_eq!(entry.record, rtdb_shard_proof::record::PlacedRecord::Beacon);
    let genesis = entry.fork.unwrap();
    assert_eq!(genesis.parent(), rtdb_value::coord::DatabaseId::from(DATABASE));
    assert_eq!(genesis.catalog(), ForkCatalog {
        through: rtdb_value::coord::Lsn(fork.at), root: fork.root, cap_time: fork.as_of().map(|cap| cap.0),
    });
    let framed = rtdb_log::segment_log::unframe(opened).unwrap();
    let body = Entry::try_decode(&framed.record).unwrap();
    let opening: ForkFilterOpening = body.section(ForkFilterOpening::NAME).unwrap().decode().unwrap();
    assert_eq!(opening.filter, filter);
    assert!(opening.verifies(genesis.filter().unwrap()).unwrap());
}

/// At N = 2 home's writer runs adapter submissions and granted serving writes: a receipt-only submission is answered
/// when home's writer gives it, an exact retry replays it, an epoch other than home's writer epoch is fenced, and a
/// grant is checked against home's writer epoch and its expiry as today's writer checks it.
#[tokio::test]
async fn a_database_of_two_shards_runs_adapter_submissions_and_granted_writes_on_home_s_writer() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, _) = writer_with_history(&cell).await;
    let first = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"one")]);
    let second = submission(&cell, &writer, 2, vec![], vec![put_value(b"l", b"two")]);
    let granted = rtdb_tx::transact::GuardedWrite::adapter(PRINCIPAL, submission(&cell, &writer, 3, vec![], vec![put_value(b"m", b"three")]));
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    let epoch = writer.sharded().unwrap().home().home_epoch().0;
    let pipeline = rtdb_writer::WriterHandle::fixture(writer);

    let (receipt, seal) = pipeline.adapter_submit(epoch, PRINCIPAL, first.clone(), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "{receipt:?}");
    assert!(seal.is_none());
    let (retried, _) = pipeline.adapter_submit(epoch, PRINCIPAL, first, adapter::SubmitSeal::Exact, None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(retried.replayed);
    assert_eq!(retried.basis, receipt.basis);

    let fenced = pipeline.adapter_submit(epoch + 1, PRINCIPAL, second.clone(), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap_err();
    assert_eq!(fenced.code.name, ADAPTER_FENCED);
    let (written, _) = pipeline.adapter_submit(epoch, PRINCIPAL, second, adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(written.basis.position() > receipt.basis.position());

    let expired = pipeline.transact_at_epoch(granted.clone(), epoch, Timestamp::MIN).await.unwrap_err();
    assert_eq!(expired.code.name, "rtdb.auth/workload-grant");
    let committed = pipeline.transact_at_epoch(granted.clone(), epoch, Timestamp::MAX).await.unwrap();
    assert!(!committed.replayed);
    let replayed = pipeline.transact_at_epoch(granted, epoch, Timestamp::MAX).await.unwrap();
    assert!(replayed.replayed);
    assert_eq!(replayed.basis, committed.basis);
}

#[tokio::test]
async fn a_receipt_decided_before_the_first_place_retries_at_its_recorded_anchor() {
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};
    use rtdb_typed::model::PlaceBy;
    use rtdb_value::id::Place;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let mut definition = adapter_definition();
    definition.place_by = Some(PlaceBy::place());
    let definition = submission(&cell, &writer, 1, vec![], vec![adapter::Mutation::Define(definition)]);
    assert!(matches!(submit(&mut writer, epoch, definition).await.adapter, Some(Evidence::Applied { .. })));

    let write = submission(&cell, &writer, 2, vec![], vec![put_value(b"k", b"one")]);
    let first = submit(&mut writer, epoch, write.clone()).await;
    assert!(matches!(first.adapter, Some(Evidence::Applied { .. })));
    assert_eq!(writer.writes().tx_status(&first.key).await.unwrap().basis, first.basis);

    let head = writer.head();
    let reach = rtdb_tx::typed::spread::reach(head.snapshot(), &write);
    let Some(Place::At(prefix)) = reach.anchor(head.meta.placed_decide()) else {
        panic!("a new decision would choose the typed place");
    };
    let end = u32::from_be_bytes(prefix).checked_add(1).map(u32::to_be_bytes);
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), vec![PlaceRange::Prefixes { start: prefix, end }], None).await.unwrap();
    let epoch = writer.sharded().unwrap().home().home_epoch().0;
    let pipeline = rtdb_writer::WriterHandle::fixture(writer);
    let (retry, _) = pipeline.adapter_submit(epoch, PRINCIPAL, write, adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(retry.replayed);
    assert_eq!(retry.basis, first.basis);
    assert_eq!(retry.key, first.key);
}

#[tokio::test]
async fn a_placed_receipt_replays_after_its_anchor_range_splits_away() {
    use crate::multi::sharded::submission::{AdapterOrder, shard_adapter};
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};
    use rtdb_typed::model::PlaceBy;
    use rtdb_tx::transact::GuardedWrite;
    use rtdb_value::id::Place;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let mut definition = adapter_definition();
    definition.place_by = Some(PlaceBy::place());
    let definition = submission(&cell, &writer, 1, vec![], vec![adapter::Mutation::Define(definition)]);
    assert!(matches!(submit(&mut writer, epoch, definition).await.adapter, Some(Evidence::Applied { .. })));

    let write = submission(&cell, &writer, 2, vec![], vec![put_value(b"k", b"one")]);
    let head = writer.head();
    let reach = rtdb_tx::typed::spread::reach(head.snapshot(), &write);
    let Some(Place::At(prefix)) = reach.anchor(head.meta.placed_decide()) else { panic!("a placed row has an anchor"); };
    let other = u32::from_be_bytes(prefix) ^ 1;
    let range = |start: u32| PlaceRange::Prefixes { start: start.to_be_bytes(), end: start.checked_add(1).map(u32::to_be_bytes) };
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(4).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), vec![range(other)], None).await.unwrap();
    let epoch = writer.sharded().unwrap().home().home_epoch().0;
    let request = GuardedWrite::adapter_admitted(PRINCIPAL, write.clone(), DecisionVisibility::unrestricted());
    let AdapterOrder::Fresh(decision) = shard_adapter(writer.sharded().unwrap(), &writer, epoch, request, None).await.unwrap() else {
        panic!("this retry key has no prior use");
    };
    assert_eq!(decision.transact().anchor, Place::At(prefix));
    let first = writer.sharded_or_refuse().unwrap().transact(decision.transact()).await.unwrap();
    assert!(matches!(first.adapter, Some(Evidence::Applied { .. })));
    assert!(!first.replayed);

    writer.split_shard(ShardId::HOME, ShardId(2), vec![range(u32::from_be_bytes(prefix))], None).await.unwrap();
    assert_eq!(writer.sharded().unwrap().placement().owner(Place::At(prefix).anchor_cell()).shard, ShardId(2));
    let pipeline = rtdb_writer::WriterHandle::fixture(writer);
    let (retry, _) = pipeline.adapter_submit(epoch, PRINCIPAL, write, adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(retry.replayed);
    assert_eq!(retry.basis, first.basis);
    assert_eq!(retry.key, first.key);
}

/// At N = 2 a granted write's expiry is judged on the keepers' witnessed upper bound, never on a wall clock. A grant
/// whose expiry the witnessed interval may already have reached is refused, even while the wall clock stands before it.
/// A grant is never honoured at or past its expiry.
#[tokio::test]
async fn a_database_of_two_shards_refuses_a_grant_the_keepers_may_have_seen_expire_whatever_the_wall_clock() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, _) = writer_with_history(&cell).await;
    let submit = submission(&cell, &writer, 1, vec![], vec![put_value(b"g", b"granted")]);
    let granted = rtdb_tx::transact::GuardedWrite::adapter(PRINCIPAL, submit);
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    let epoch = writer.sharded().unwrap().home().home_epoch().0;
    let pipeline = rtdb_writer::WriterHandle::fixture(writer);

    // The wall clock stays at `wall` while the keepers witness [wall, wall + 1_000].
    let wall = cell.time.load(std::sync::atomic::Ordering::SeqCst);
    cell.set_keeper_interval(wall, wall + 1_000);
    let straddled = pipeline.transact_at_epoch(granted.clone(), epoch, Timestamp(wall + 500)).await.unwrap_err();
    assert_eq!(straddled.code.name, "rtdb.auth/workload-grant", "the wall clock says the grant is live; the keepers may not");
    let at_upper = pipeline.transact_at_epoch(granted.clone(), epoch, Timestamp(wall + 1_000)).await.unwrap_err();
    assert_eq!(at_upper.code.name, "rtdb.auth/workload-grant", "a grant is never honoured at its expiry");
    let committed = pipeline.transact_at_epoch(granted, epoch, Timestamp(wall + 1_001)).await.unwrap();
    assert!(!committed.replayed);
}

/// At N = 2 an adapter submission asking for an Exact seal gets the seal of an append home made of its frame alone,
/// read through the database's merged view of home's log at the position home appended it, as today's submit is its
/// own append; its exact retry answers the same seal.
#[tokio::test]
async fn a_database_of_two_shards_answers_an_exact_submit_with_the_seal_of_its_own_append() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, _) = writer_with_history(&cell).await;
    let writes = [(1, b"a"), (2, b"b"), (3, b"c")].map(|(retry, id)| submission(&cell, &writer, retry, vec![], vec![put_value(id, b"v")]));
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    let epoch = writer.sharded().unwrap().home().home_epoch().0;
    let pipeline = rtdb_writer::WriterHandle::fixture(writer);

    for write in writes {
        let (receipt, exact) = pipeline.adapter_submit(epoch, PRINCIPAL, write.clone(), adapter::SubmitSeal::Exact, None, DecisionVisibility::unrestricted()).await.unwrap();
        assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "{receipt:?}");
        let exact = exact.expect("the seal of the append holding the submission");
        let seal = exact.witness.seal.clone().expect("an exact seal");
        assert!(seal.verifies_batch(&exact.witness.genesis.header()), "signed by the segment's writer key");
        assert_eq!(seal.last.0, seal.previous_last.0 + 1, "home appended the submission's frame alone");
        let (retried, again) = pipeline.adapter_submit(epoch, PRINCIPAL, write, adapter::SubmitSeal::Exact, None, DecisionVisibility::unrestricted()).await.unwrap();
        assert!(retried.replayed);
        assert_eq!(again.and_then(|again| again.witness.seal).map(|again| again.last), Some(seal.last), "a retry answers the same seal");
    }
}

/// At N = 2 concurrent Exact submits no longer reach the shard lane one at a time: the actor queues each and returns, and
/// the seal is made off the loop once the answer, which follows durability, arrived. Each submit still gets its own
/// Exact seal, the original seal of the batch holding its frame (`previous_last < position <= last`), the submits that
/// shared a batch share its seal, and a refused submit does not fail its batch-mates.
#[tokio::test]
async fn concurrent_exact_submits_at_n_above_one_group_and_each_gets_its_own_seal() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, _) = writer_with_history(&cell).await;
    let writes: Vec<_> = (1..=6u8).map(|n| submission(&cell, &writer, n, vec![], vec![put_value(&[b'a' + n], b"v")])).collect();
    let refused = submission(&cell, &writer, 7, vec![Guard::Unchanged { predicate: ids_between(b"a", b"z"), since: 0 }], vec![put_value(b"never", b"v")]);
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    let epoch = writer.sharded().unwrap().home().home_epoch().0;
    let pipeline = Arc::new(rtdb_writer::WriterHandle::fixture(writer));
    let runtime = cell.storage.runtime(pipeline).await.unwrap();
    let submits = writes.iter().cloned().chain(std::iter::once(refused)).map(|submit| {
        runtime.write.submit(runtime::AdmittedWrite::Adapter(Box::new(runtime::AdmittedAdapterWrite {
            epoch, principal: PRINCIPAL, submit, seal: adapter::SubmitSeal::Exact,
            grant: None, visibility: DecisionVisibility::unrestricted(), turn: Default::default(), work: None,
            speculation: Default::default(), fences: Default::default(), custody_edep: None, descendant_reader: None,
        })))
    });
    let answers = futures::future::join_all(submits).await;
    let mut lasts = std::collections::BTreeSet::new();
    for answer in &answers[..writes.len()] {
        let runtime::AppliedWrite { receipt, frame: exact } = answer.as_ref().expect("a submit beside a refused one commits");
        assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "{receipt:?}");
        let seal = exact.as_ref().expect("its own Exact seal").witness.seal.clone().expect("an exact seal");
        let position = receipt.basis.position();
        assert!(seal.previous_last.0 < position && position <= seal.last.0, "the seal is of the batch holding its own frame");
        lasts.insert(seal.last.0);
    }
    assert!(lasts.len() < writes.len(), "concurrent Exact submits shared batches: {lasts:?}");
    if let Ok(runtime::AppliedWrite { receipt, .. }) = &answers[writes.len()] {
        assert!(!matches!(receipt.adapter, Some(Evidence::Applied { .. })), "the refused submit is not applied: {receipt:?}");
    }
}

/// `exact`, checked: signed under its genesis, and of the batch that holds `position`; its seal.
fn seals_exactly(exact: Option<rtdb_log::writer_seal::WriterSeal>, position: u64) -> logkeeper_contract::BatchSeal {
    let exact = exact.expect("the seal of the batch holding the cut");
    let seal = exact.seal.expect("an exact seal");
    assert!(seal.verifies_batch(&exact.genesis.header()), "signed by the segment's writer key");
    assert!(seal.span_valid(exact.genesis.base), "a batch of its segment");
    assert!(seal.holds(logkeeper_contract::Lsn(position)), "the batch holds the cut");
    seal
}

/// The seal of a submit's Exact evidence, after checking that its frame proof opens the submit's own frame, at
/// `position`, under that seal.
fn frame_sealed_exactly(exact: Option<rtdb_log::sealed_frame::SealedFrame>, position: u64) -> logkeeper_contract::BatchSeal {
    let exact = exact.expect("the submit's own frame under the seal of the batch holding it");
    let opened = rtdb_shard_proof::admit_retained_frame(&exact).unwrap().expect("the submit opens a continuing frame under its batch's seal");
    assert_eq!(opened.version().0, position, "the submit's own frame");
    seals_exactly(Some(exact.witness), position)
}

/// A plain put of the docs row `id` whose `_units` cell carries `units`.
fn put_carrying(key: u8, id: i64, units: &[&[u8]]) -> GuardedWrite {
    let mut transact = put(key, id, "carried");
    let RowEffect::Put { rows, .. } = &mut transact.then.rows[0] else { unreachable!() };
    let units = rtdb_value::list_value::ListValue::try_from_cells(units.iter().map(|unit| Ok(Value::Binary(unit.to_vec())))).unwrap();
    rows[0].cells.insert(rtdb_typed::model::UNITS.into(), rtdb_tx::transact::Cell::Value(Value::List(units)));
    transact
}

fn refused_erased(receipt: &Receipt) -> Option<Vec<u8>> {
    match &receipt.adapter {
        Some(Evidence::Unrecorded(Refusal::Erased { mutation: 0, unit })) => Some(unit.clone()),
        _ => None,
    }
}

/// A writer of `child`, a fork of `parent` taken from `from` and born now, with its adapter epoch.
async fn forked_writer(cell: &Cell, parent: &mut WriterCore, child: Uuid, from: rtdb_fold_persisted::persisted::history::ForkFrom) -> (WriterCore, u64) {
    use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, durable_roots::put_birth_root};
    let origin = parent.forks().fork_root(child, from).await.unwrap();
    let birth = parent.forks().shared_birth(child, &origin, DEFAULT_HISTORY_WINDOW, None).await.unwrap();
    put_birth_root(cell.store.as_ref(), child, &birth, None).await.unwrap();
    cell.logs.observer(child).adopt_fork(birth.root, birth.basis).await.unwrap();
    let mut writer = cell.writer(child, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    (writer, epoch)
}

/// Whether a typed put of a row carrying `unit` on `writer` is refused `Erased` naming it; a put that applies answers
/// false.
async fn put_refused(cell: &Cell, writer: &mut WriterCore, epoch: u64, retry: u8, id: &[u8], unit: &[u8]) -> bool {
    let put = submission(cell, writer, retry, vec![], vec![put_unit(id, b"late", unit)]);
    let receipt = submit(writer, epoch, put).await;
    match refused_erased(&receipt) {
        Some(refused) => { assert_eq!(refused, unit); true }
        None => { assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "{receipt:?}"); false }
    }
}

/// The position of the newest entry of `database`'s erase ledger.
async fn newest_erase(writer: &WriterCore, database: Uuid) -> u64 {
    *rtdb_fold_persisted::ledger::erase_ledger::listed(writer.unit_store().as_ref(), &writer.options().domain, database).await.unwrap().last().unwrap()
}

/// The position of `member`'s entry resolving the erase `issuer` issued at `position`, where it holds one.
async fn resolution_of(writer: &WriterCore, member: Uuid, issuer: Uuid, position: u64) -> Option<u64> {
    rtdb_fold_persisted::ledger::erase_ledger::resolution(writer.unit_store().as_ref(), &writer.options().domain, member, issuer, position).await.unwrap()
}

/// R5c on shards (SHARD-v2 §5): a member of more than one shard resolves a family erase the root acknowledged after its
/// shards started before a shard flush freezes any rows, and before a park merges its shards, as the unsharded cut does.
/// Nothing is owed afterwards, and the park, which hands the merged head to one stream, is not refused for a
/// resolution that stream could not run while the database is configured for shards.
#[tokio::test]
async fn a_database_of_shards_resolves_a_family_erase_before_its_flush_and_before_its_park() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    for park in [false, true] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let (mut root, root_epoch) = writer_with_history(&cell).await;
        let (mut member, member_epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
        assert!(!put_refused(&cell, &mut member, member_epoch, 1, b"own", UNIT).await);
        ShardPlane::default().start_fixture(&mut member, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();

        let erase = submission(&cell, &root, 1, vec![], vec![erase_unit(UNIT)]);
        assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
        let position = newest_erase(&root, DATABASE).await;
        assert_eq!(resolution_of(&member, CHILD, DATABASE, position).await, None);

        if park {
            member.flush_writer().park().await.unwrap();
        } else {
            member.shard_flush().await.unwrap();
        }
        assert!(resolution_of(&member, CHILD, DATABASE, position).await.is_some(), "the flush or park resolved the erase (park: {park})");
        assert!(member.erasure_reader().current().unresolved().is_empty(), "nothing is owed (park: {park})");
    }
}

#[tokio::test]
async fn a_scoped_legal_hold_captures_the_issuer_owner_and_its_fork() {
    use rtdb_fold_persisted::persisted::{ReadKey, history::ForkFrom, read_with_limit};
    use rtdb_format::{event::StoredOperation, log_record::shard::{PlaceRange, ShardId}};
    use rtdb_typed::model::PlaceBy;
    use rtdb_value::id::{Place, PlacementClass};
    use rtdb_writer::writer::Origin;
    use tokio::sync::{mpsc, oneshot};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut root = cell.writer(DATABASE, 1).await;
    let epoch = root.writes().adapter_writer().await.unwrap().epoch;
    let mut definition = adapter_definition();
    definition.place_by = Some(PlaceBy::place());
    let define = submission(&cell, &root, 1, vec![], vec![adapter::Mutation::Define(definition)]);
    assert!(matches!(submit(&mut root, epoch, define).await.adapter, Some(Evidence::Applied { .. })));
    let (mut child, child_epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    assert!(!put_refused(&cell, &mut child, child_epoch, 1, b"fork", UNIT).await);

    let plane = ShardPlane::default();
    plane.start_fixture(&mut root, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    root.split_shard(ShardId::HOME, ShardId(1), vec![PlaceRange::Prefixes {
        start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]),
    }], None).await.unwrap();
    let epoch = root.sharded().unwrap().home().home_epoch().0;
    let class = PlacementClass::PlaceBy { column: rtdb_value::id::KEY_PLACE_COLUMN.to_owned() };
    let keys = root.head().snapshot().lineage_keys().clone();
    let place = (0u32..).map(|number| format!("place-{number}").into_bytes())
        .find(|name| matches!(rtdb_tx::typed::placer::place_in(&keys, &class, name), Place::At(prefix)
            if (0x40..0x80).contains(&prefix[0])))
        .unwrap();
    let adapter::Mutation::Put { table, mut row } = put_unit(b"owner", b"value", UNIT) else { unreachable!() };
    row.place = place;
    let put = submission(&cell, &root, 2, vec![], vec![adapter::Mutation::Put { table, row }]);
    let erase = submission(&cell, &root, 3, vec![], vec![adapter::Mutation::Erase(adapter::EraseUnits {
        units: BTreeSet::from([UNIT.to_vec()]),
        permit: [1; 32],
        hold: Some(adapter::Hold { id: b"legal-hold".to_vec(), at: adapter::HoldAt::Source }),
    })]);
    let (seals, _) = mpsc::unbounded_channel();
    let mut first_erase = None;
    for (index, request) in [put, erase.clone(), erase].into_iter().enumerate() {
        let (reply, result) = oneshot::channel();
        plane.write(&mut root, &seals, GuardedWrite::adapter(PRINCIPAL, request), Origin::Typed {
            epoch, grant: None, seal: adapter::SubmitSeal::ReceiptOnly, speculation: Default::default(), reply,
        }).await;
        let (receipt, _) = result.await.unwrap().unwrap();
        assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "{receipt:?}");
        if index == 1 {
            assert_eq!(newest_erase(&root, DATABASE).await, receipt.basis.position());
            first_erase = Some(receipt.basis);
        } else if index == 2 {
            assert!(receipt.replayed);
            assert_eq!(Some(receipt.basis), first_erase);
        }
    }

    let mut held = BTreeSet::new();
    let mut copies = 0;
    let table = rtdb_typed::model::legal_hold_definition().table.table_ref();
    let range = ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() };
    let readers = root.sharded().unwrap().reads().readers;
    for reader in readers.into_values() {
        reader.fresh(None).await.unwrap();
        let head = reader.head().unwrap();
        let rows = read_with_limit(&head, &root.buffers(), &BTreeSet::from([range.clone()]), head.cut(), 1 << 20).await.unwrap();
        for (_, events) in rows.range(&table, &[], &[]).unwrap() {
            if let Some(StoredOperation::Put(cells)) = events.first().map(|event| &event.operation)
                && let Some(Value::Binary(id)) = cells.get("source_id")
            {
                copies += 1;
                held.insert(id.clone());
            }
        }
    }
    assert_eq!(copies, 2);
    assert_eq!(held, BTreeSet::from([b"fork".to_vec(), b"owner".to_vec()]));
    // §2.10-H.19.0: the slot stays, with no instance left once the hold erase published and closed.
    let slot = rtdb_unit_store::crypt::lineage::hold_fence::SlotRecord::current(root.unit_store(), DATABASE).await.unwrap();
    assert!(slot.instances.is_empty());
}

#[tokio::test]
async fn a_coordinated_hold_expires_an_abandoned_head_on_the_injected_clock() {
    use rtdb_format::log_record::shard::{FreezeAttempt, SLOT_WINDOW_MAX, ShardId, TURN_CAP};
    use rtdb_unit_store::crypt::lineage::hold_fence::{HoldFence, HoldOpen};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let root = cell.writer(DATABASE, 1).await;
    let capture = root.family_capture();
    let port: &dyn crate::HoldCapturePort = &capture;
    let slot = port.hold_slot();
    let coordinator = (ShardId::HOME, 1);
    let ticket = (1, 1);
    let attempt = FreezeAttempt { coordinator: coordinator.0, epoch: coordinator.1, h: 0 };
    let standing = HoldFence::hold(slot.family, slot.issuer, [1; 32], attempt, BTreeSet::new());
    let abandoned = HoldFence::hold(slot.family, CHILD, [2; 32], attempt, BTreeSet::new());
    let next = HoldFence::hold(slot.family, slot.issuer, [3; 32], attempt, BTreeSet::new());

    assert!(matches!(port.open_coordinated_hold(&standing, coordinator, ticket).await.unwrap(), HoldOpen::Opened(_)));
    assert_eq!(
        abandoned.open_hold(&slot.store, Vec::new(), Some(coordinator), Some(ticket), || 0).await.unwrap(),
        HoldOpen::Busy { issuer: slot.issuer, foreign: true },
    );
    standing.close_ungranted(&slot.store).await.unwrap();

    let observed = 1_000_000;
    let deadline = observed + (TURN_CAP + SLOT_WINDOW_MAX).as_micros() as i64;
    let blocked = HoldOpen::Busy { issuer: CHILD, foreign: true };
    cell.at(observed);
    assert_eq!(port.open_coordinated_hold(&next, coordinator, ticket).await.unwrap(), blocked);
    cell.at(deadline - 1);
    cell.set_keeper_interval(observed, observed);
    assert_eq!(port.open_coordinated_hold(&next, coordinator, ticket).await.unwrap(), blocked);
    cell.at(deadline);
    cell.set_keeper_interval(observed, observed);
    assert!(matches!(port.open_coordinated_hold(&next, coordinator, ticket).await.unwrap(), HoldOpen::Opened(_)));
}

/// §2.10-H.2.5, H.19 G3 (unrun; GUESSED fixtures: the split `0x40..0x80`, and that `close_hold_fences` is reached on the writer
/// as a `ShardedCore` method): Home's due removes the hold instance this issuer left whose ticket holds no live turn here, and
/// never touches an instance another issuer of the family added.
#[tokio::test]
async fn home_due_closes_only_its_own_dead_hold_instances() {
    use crate::multi::sharded::ShardedCore as _;
    use rtdb_format::log_record::shard::{FreezeAttempt, PlaceRange, ShardId};
    use rtdb_unit_store::crypt::lineage::hold_fence::{HoldFence, HoldOpen, SlotRecord};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut root = cell.writer(DATABASE, 1).await;
    let plane = ShardPlane::default();
    plane.start_fixture(&mut root, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    root.split_shard(ShardId::HOME, ShardId(1), vec![PlaceRange::Prefixes {
        start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]),
    }], None).await.unwrap();
    let store = std::sync::Arc::clone(root.unit_store());
    let attempt = FreezeAttempt { coordinator: ShardId(1), epoch: 1, h: 0 };
    let dead = HoldFence::hold(DATABASE, DATABASE, [1; 32], attempt, BTreeSet::new());
    let HoldOpen::Opened(_) = dead.open_hold(&store, Vec::new(), Some((ShardId(1), 1)), Some((1, 99)), || 0).await.unwrap() else {
        panic!("the slot is empty");
    };
    let mut foreign = HoldFence::publication(DATABASE, CHILD, 7);
    let foreign = foreign.open_publication(&store, Vec::new()).await.unwrap();
    let standing = root.close_hold_fences().await.unwrap();
    assert!(!standing, "no instance of this issuer stands");
    let slot = SlotRecord::current(&store, DATABASE).await.unwrap();
    assert!(slot.instance(&dead.identity()).is_none(), "a dead ticket's instance below Granted is removed (H.2.5)");
    assert!(slot.instance(&foreign.identity).is_some(), "another issuer's instance is never judged here (H.19 G3, HC7)");
}

/// §2.10-H.15.8, H.19.0 (unrun; GUESSED fixtures: the split `0x40..0x80`, and that `split_shard` answers the refusal before it
/// arms any drain): the first split waits, retryably, while an instance this database issued stands, and proceeds once it is gone.
#[tokio::test]
async fn the_first_split_waits_for_this_databases_hold_instance() {
    use rtdb_format::log_record::shard::{FreezeAttempt, PlaceRange, ShardId};
    use rtdb_unit_store::crypt::lineage::hold_fence::{HoldFence, HoldOpen};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut root = cell.writer(DATABASE, 1).await;
    let plane = ShardPlane::default();
    plane.start_fixture(&mut root, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    let store = std::sync::Arc::clone(root.unit_store());
    let n1 = HoldFence::hold(DATABASE, DATABASE, [3; 32], FreezeAttempt { coordinator: ShardId::HOME, epoch: 1, h: 0 }, BTreeSet::new());
    let HoldOpen::Opened(_) = n1.open_hold(&store, Vec::new(), None, None, || 0).await.unwrap() else { panic!("the slot is empty") };
    let places = || vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }];
    let refused = root.split_shard(ShardId::HOME, ShardId(1), places(), None).await.unwrap_err();
    assert_eq!(refused.code, crate::errors::PLACE_DRAINING, "never placed with an N = 1 hold open (H.15.8)");
    n1.close(&store).await.unwrap();
    root.split_shard(ShardId::HOME, ShardId(1), places(), None).await.unwrap();
}

/// SHARD-v2 wave 46 I1 (unrun; GUESSED fixtures: the placed table's ordered index, the split `0x40..0x80`, that
/// `merge_shard` leaves the typed frames in home's `Adopted` tail unflushed): a replay of home's log folds an `Adopted`
/// tail that holds a typed write to a placed table with an ordered index (`fold_adopted` prefetches each frame's index
/// reads before it applies, as the leader's own decision did), so the replay derives the entries the writer's head holds.
#[tokio::test]
async fn a_replay_of_an_adopted_tail_holding_a_typed_indexed_write_derives_the_entries_the_writer_holds() {
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};
    use rtdb_tx::{replay::Committed, typed::placer::place_in};
    use rtdb_typed::{index_projection::section_key, model::{ColumnDef, ColumnType, IndexDef, IndexKind, PlaceBy, TableDef, TableName, Value}};
    use rtdb_value::id::{PlacementClass, Place};

    let table = TableName::new("app", "parts").unwrap();
    let definition = TableDef {
        table: table.clone(),
        columns: vec![ColumnDef { name: "part".to_owned(), ty: ColumnType::Binary, nullable: true, backfill: None }],
        indexes: vec![IndexDef { name: "by_part".to_owned(), kind: IndexKind::Ordered { columns: vec!["part".to_owned()] } }],
        valid_time: false,
        expires: false,
        place_by: Some(PlaceBy::place()),
    };
    let put_at = |place: &[u8], part: &[u8]| adapter::Mutation::Put {
        table: table.clone(),
        row: adapter::PutRow {
            bound_debits: Default::default(),
            id: b"r1".to_vec(), place: place.to_vec(), units: Default::default(), valid_from: None, valid_to: None, expires: None,
            columns: [("part".to_owned(), adapter::Term::Value(Value::Binary(part.to_vec())))].into(),
        },
    };

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], None).await.unwrap();
    let epoch = writer.sharded().unwrap().home().home_epoch().0;

    // A logical place name the placer puts in shard 1's quarter.
    let class = PlacementClass::PlaceBy { column: rtdb_value::id::KEY_PLACE_COLUMN.to_owned() };
    let keys = writer.head().snapshot().lineage_keys().clone();
    let near = (0u32..).map(|number| format!("place-{number}").into_bytes())
        .find(|name| matches!(place_in(&keys, &class, name), Place::At(prefix) if (0x40..0x80).contains(&prefix[0])))
        .expect("a quarter of the places holds a name");

    // The row is written, then rewritten: the second version retracts the entry of the first, which only the first's
    // history lets a fold derive.
    let defined = submission(&cell, &writer, 1, vec![], vec![adapter::Mutation::Define(definition.clone())]);
    submit(&mut writer, epoch, defined).await;
    for (retry, part) in [(2u8, &b"a"[..]), (3, &b"b"[..])] {
        let write = submission(&cell, &writer, retry, vec![], vec![put_at(&near, part)]);
        submit(&mut writer, epoch, write).await;
    }
    // The merge takes shard 1's frames back into home's log as one copied `Adopted` tail.
    writer.merge_shard(ShardId(1)).await.unwrap();

    let entries = |head: &rtdb_fold_persisted::head::HeadState| {
        let generation = head.meta.definition_at(&table.table_ref(), head.cut().system_time).map_or(0, |defined| defined.generation);
        let key = section_key(&definition, "by_part", generation).unwrap();
        head.snapshot().live().head_sections(&key).map(rtdb_fold_persisted::index::HeadSection::len).sum::<usize>()
    };
    let held = entries(&writer.head());
    assert!(held > 0, "the writer's head holds the entries it derived");

    let retention = writer.options().adapter_receipt_retention;
    let Ok(reopened) = Committed::read_head(&writer.segment_log(), writer.catalogs(), retention, None, Some(Arc::new(crate::multi::replay::HomeReplay))).await else {
        panic!("home's log replays from scratch");
    };
    assert_eq!(entries(reopened.transactions.head()), held, "the replay prefetched each adopted frame's index reads and derived the same entries");
}

/// SHARD-v2 v2-ix-repair (unrun; GUESSED fixtures: that a shard's flush writes the placed table's index section object into
/// its trie catalog, that `UnitStore::delete` removes it, that the part's head is the flushed one): a pinned cut reads a
/// flushed shard file whose section object was deleted by deriving the section again from the file's rows, so the read
/// answers the entries it answered before the object was lost.
#[tokio::test]
async fn a_pinned_cut_reads_a_flushed_shard_file_whose_section_object_was_deleted_by_repairing_it() {
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};
    use rtdb_tx::typed::placer::place_in;
    use rtdb_typed::{index_projection::section_key, model::{ColumnDef, ColumnType, IndexDef, IndexKind, PlaceBy, TableDef, TableName, Value}, seek::ordered_prefix};
    use rtdb_value::id::{PlacementClass, Place};

    let table = TableName::new("app", "parts").unwrap();
    let definition = TableDef {
        table: table.clone(),
        columns: vec![ColumnDef { name: "part".to_owned(), ty: ColumnType::Binary, nullable: true, backfill: None }],
        indexes: vec![IndexDef { name: "by_part".to_owned(), kind: IndexKind::Ordered { columns: vec!["part".to_owned()] } }],
        valid_time: false,
        expires: false,
        place_by: Some(PlaceBy::place()),
    };
    let put_at = |place: &[u8], part: &[u8]| adapter::Mutation::Put {
        table: table.clone(),
        row: adapter::PutRow {
            bound_debits: Default::default(),
            id: b"r1".to_vec(), place: place.to_vec(), units: Default::default(), valid_from: None, valid_to: None, expires: None,
            columns: [("part".to_owned(), adapter::Term::Value(Value::Binary(part.to_vec())))].into(),
        },
    };

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], None).await.unwrap();
    let epoch = writer.sharded().unwrap().home().home_epoch().0;
    let class = PlacementClass::PlaceBy { column: rtdb_value::id::KEY_PLACE_COLUMN.to_owned() };
    let keys = writer.head().snapshot().lineage_keys().clone();
    let name = (0u32..).map(|number| format!("place-{number}").into_bytes())
        .find(|name| matches!(place_in(&keys, &class, name), Place::At(prefix) if (0x40..0x80).contains(&prefix[0])))
        .expect("a quarter of the places holds a name");
    let place = place_in(&keys, &class, &name);

    let defined = submission(&cell, &writer, 1, vec![], vec![adapter::Mutation::Define(definition.clone())]);
    submit(&mut writer, epoch, defined).await;
    let write = submission(&cell, &writer, 2, vec![], vec![put_at(&name, b"a")]);
    let written = submit(&mut writer, epoch, write).await;
    writer.shard_flush().await.unwrap();

    let at = rtdb_value::coord::Version(written.basis.position());
    let cut = writer.sharded().unwrap().reads().pin_cut_for(&std::collections::BTreeSet::from([place]), at).await.unwrap();
    let part = cut.part(ShardId(1)).expect("shard 1 owns the place");
    let head = part.head();
    let generation = head.meta.definition_at(&table.table_ref(), head.cut().system_time).map_or(0, |defined| defined.generation);
    let key = section_key(&definition, "by_part", generation).unwrap();
    let source = crate::SectionSource::new(writer.buffers(), rtdb_budget::memory::MemoryBudget::new(1 << 24));
    let range = ordered_prefix(&name, &[Value::Binary(b"a".to_vec())]).unwrap();
    let read = || async { part.index(&source, &key, &(Vec::new(), Vec::new())).await.unwrap().read().scan(&range).len() };
    assert_eq!(read().await, 1, "the flushed file's section answers the entry of its row");

    let object = head.snapshot().trie_catalog().current_tries(&table.table_ref()).into_iter()
        .find_map(|trie| trie.index_sections().runs(&key).next().map(|object| object.key.clone()))
        .expect("the shard's flush wrote the section object");
    cell.store.delete(&object).await.unwrap();
    let source = crate::SectionSource::new(writer.buffers(), rtdb_budget::memory::MemoryBudget::new(1 << 24));
    let repaired = part.index(&source, &key, &(Vec::new(), Vec::new())).await.unwrap().read().scan(&range).len();
    assert_eq!(repaired, 1, "the lost section is derived again from the file's rows, never answered empty");
}
