use rtdb_value::coord::HOME_OWNER;
use rtdb_history::commit_proof::CommitRequirement;
use rtdb_value::labels::DecisionVisibility;
use bytes::Bytes;
use logkeeper_contract::{HeadVersion, Heads, Next, SegmentReads, Sealed};
use rtdb_fold_persisted::census::Totals;
use crate::recovery::Won;
use rtdb_value::census::COUNTER_FIELD;
use rtdb_typed::submit::{self as adapter, AddResult, Branch, Evidence, Guard, Key, Refusal, reaction::MemberStart};
use rtdb_index::total::Overflow;
use rtdb_tx::transact::Receipt;
use rtdb_tx::transaction_api::settlement::Outcome;
use rtdb_value::error::{ADAPTER_FENCED, ConflictKind, Kind, OutcomeEffect};

use super::*;
use crate::pipeline::writer::TransactionOrder;

mod erase_gate;
mod erased_everywhere;
mod guard_seeks;

crate::pipeline::test_support::cases::typed_submission_fixture!();

/// The erasure unit the versions an erase reaches carry.
const UNIT: &[u8] = b"unit/subject";
const OTHER_UNIT: &[u8] = b"unit/other";

/// A unit of the row `id` alone. A unit has at least eight bytes.
fn unit_of(id: &[u8]) -> Vec<u8> { [b"unit/", id].concat() }

#[tokio::test]
async fn ordered_binding_survives_retry_and_refuses_the_erased_incarnation() {
    use rtdb_typed::erase::binding::{self, BindingIntent, BindingRef, BoundUnit};
    use rtdb_value::labels::{ReaderScope, Visibility, WriteLabels};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let declare = submission(&cell, &writer, 91, vec![], vec![adapter::Mutation::DefineGoverned {
        def: binding::definition(), visibility: Visibility { column: "_place".into() },
    }]);
    assert!(matches!(submit(&mut writer, epoch, declare).await.adapter, Some(Evidence::Applied { .. })));

    let place = b"singleton".to_vec();
    let subject = [42; 32];
    let key = rtdb_value::place::row_key(&place, &subject);
    let rtdb_value::cell::Cell::At(binding_cell) =
            rtdb_tx::typed::placer::place_row(&writer.head(), &binding::table(), &key).unwrap()
        else { panic!("the binding has a numeric cell"); };
    let old = BoundUnit::new_dated(binding_cell, 0, [1; 10]).unwrap();
    let fresh = BoundUnit::new_dated(binding_cell, 0, [2; 10]).unwrap();
    let binding = BindingRef { place, subject, intent: BindingIntent::Propose(old) };
    let blind = ReaderScope::PublicOnly.for_decision().with_write_labels(WriteLabels::Only([binding.place.clone()].into()));
    let carrier = |id: &[u8], binding: BindingRef| {
        let adapter::Mutation::Put { table, row } = put_value(id, b"carrier") else { unreachable!() };
        adapter::Mutation::PutBound { table, row, bindings: vec![binding] }
    };
    let request = submission(&cell, &writer, 92, vec![], vec![carrier(b"first", binding.clone())]);
    let first = writer.writes().adapter_submit(epoch, PRINCIPAL, request.clone(), blind.clone()).await.unwrap();
    assert!(matches!(first.adapter, Some(Evidence::Applied { .. })));
    let retry = writer.writes().adapter_submit(epoch, PRINCIPAL, request, blind.clone()).await.unwrap();
    assert!(retry.replayed);
    assert_eq!(retry.basis, first.basis);

    let read_unit = |rows: Vec<(Vec<u8>, StructFields<Value>)>| {
        let [(_, stored)] = rows.as_slice() else { panic!("one carrier") };
        let Some(Value::List(units)) = stored.get("_units") else { panic!("carrier units") };
        let [unit] = units.iter().map(|unit| match unit.as_ref() {
            Value::Binary(bytes) => bytes.clone(),
            _ => panic!("a binary unit"),
        }).collect::<Vec<_>>().try_into().unwrap();
        BoundUnit::from_bytes(&unit).unwrap()
    };
    assert_eq!(read_unit(stored_rows(&writer).await), old);
    let different = BindingRef { intent: BindingIntent::Propose(fresh), ..binding.clone() };
    let conflict = submission(&cell, &writer, 96, vec![], vec![carrier(b"conflict", different.clone())]);
    let refused = writer.writes().adapter_submit(epoch, PRINCIPAL, conflict, blind.clone()).await.unwrap();
    assert_eq!(refused.adapter, Some(Evidence::Unrecorded(Refusal::BindingConflict {
        mutation: 0, current: old, binding_ref_index: 0, binding_ref: different.clone(),
    })));
    let erase = submission(&cell, &writer, 93, vec![], vec![erase_unit(&old.bytes())]);
    assert!(matches!(submit(&mut writer, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    let stale = submission(&cell, &writer, 94, vec![], vec![carrier(b"stale", binding.clone())]);
    let refused = writer.writes().adapter_submit(epoch, PRINCIPAL, stale, blind.clone()).await.unwrap();
    assert_eq!(refused.adapter, Some(Evidence::Unrecorded(Refusal::BindingClosed {
        mutation: 0, binding_ref_index: 0, binding_ref: binding,
    })));
    let next = submission(&cell, &writer, 95, vec![], vec![carrier(b"next", different.clone())]);
    assert!(matches!(writer.writes().adapter_submit(epoch, PRINCIPAL, next, blind.clone()).await.unwrap().adapter, Some(Evidence::Applied { .. })));
    assert_eq!(read_unit(stored_rows(&writer).await), fresh);
    let twice = submission(&cell, &writer, 97, vec![], vec![put_unit(b"next", b"replaced", b"unit/plain"), carrier(b"next", different)]);
    assert!(matches!(writer.writes().adapter_submit(epoch, PRINCIPAL, twice, blind).await.unwrap().adapter, Some(Evidence::Applied { .. })));
    assert_eq!(read_unit(stored_rows(&writer).await), fresh);
    assert_eq!(read_unit(stored_rows(&cell.reader(DATABASE).await).await), fresh);
}

/// Every adapter row `database` reads at `cut` with its newest version a put, as (storage key, stored cells).
async fn stored_rows_at(database: &WriterCore, cut: rtdb_value::coord::TimedCut) -> Vec<(Vec<u8>, StructFields<Value>)> {
    stored_table_rows_at(database, adapter_table().table_ref(), cut).await
}

async fn stored_table_rows_at(database: &WriterCore, table: TableRef, cut: rtdb_value::coord::TimedCut) -> Vec<(Vec<u8>, StructFields<Value>)> {
    use rtdb_catalog::{Limits, UnpublishedBudget};
    use rtdb_fold_persisted::persisted::ReadKey;
    use rtdb_format::event::StoredOperation;
    let head = database.head();
    let range = ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() };
    let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: 16 << 20, l0_files_per_table: 64 }).unwrap().admit(0, 0).unwrap();
    let events = rtdb_fold_persisted::persisted::prefetch(&head, &database.buffers, &std::collections::BTreeSet::from([range]), cut, &mut admission).await.unwrap();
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

struct FencePort {
    current: rtdb_typed::fence::LineageStamp,
    calls: std::sync::Mutex<Vec<&'static str>>,
    unavailable: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl crate::FenceRegisters for FencePort {
    async fn enroll(
        &self, _: &rtdb_store::register::Cell, _: rtdb_typed::fence::FenceNamespace, _: rtdb_value::coord::DatabaseId, _: rtdb_value::coord::DatabaseId,
    ) -> rtdb_value::error::Result<()> {
        self.calls.lock().unwrap().push("enroll");
        Ok(())
    }

    async fn current_lineage(&self, _: &rtdb_store::register::Cell, _: rtdb_typed::fence::FenceNamespace) -> rtdb_value::error::Result<rtdb_typed::fence::LineageStamp> {
        self.calls.lock().unwrap().push("read");
        if self.unavailable.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(rtdb_value::error::Anomaly::from_code(rtdb_typed::errors::FENCE_REGISTERS_UNAVAILABLE,
                "The fixture's fence registers are unavailable"));
        }
        Ok(self.current.clone())
    }
}

/// A Cell register with one independent lineage per namespace, recording the namespace of every read.
struct LineagesByNamespace {
    lineages: std::collections::BTreeMap<rtdb_typed::fence::FenceNamespace, rtdb_typed::fence::LineageStamp>,
    reads: std::sync::Mutex<Vec<rtdb_typed::fence::FenceNamespace>>,
}

#[async_trait::async_trait]
impl crate::FenceRegisters for LineagesByNamespace {
    async fn enroll(
        &self, _: &rtdb_store::register::Cell, _: rtdb_typed::fence::FenceNamespace, _: rtdb_value::coord::DatabaseId, _: rtdb_value::coord::DatabaseId,
    ) -> rtdb_value::error::Result<()> {
        Ok(())
    }

    async fn current_lineage(&self, _: &rtdb_store::register::Cell, namespace: rtdb_typed::fence::FenceNamespace) -> rtdb_value::error::Result<rtdb_typed::fence::LineageStamp> {
        self.reads.lock().unwrap().push(namespace);
        self.lineages.get(&namespace).cloned().ok_or_else(|| rtdb_value::error::Anomaly::from_code(
            rtdb_typed::errors::FENCE_REGISTERS_UNAVAILABLE, "The fixture holds no such lineage"))
    }
}

#[tokio::test]
async fn one_principal_fences_under_independent_named_lineages() {
    use std::{collections::BTreeSet, num::NonZeroU64};
    use rtdb_typed::fence::{FenceId, FenceIssuer, FenceKey, FenceLineage, FenceLineageName, FenceNamespace, FenceValue, FenceWrite, LineageStamp};
    use rtdb_value::coord::DatabaseId;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let installation_b = FenceLineageName::new("installation-b").unwrap();
    let (namespace_a, namespace_b) = (fence_namespace(), FenceNamespace::of_lineage(FENCE_ACTOR, &installation_b));
    let (lineage_a, lineage_b) = (FenceLineage::first(DatabaseId::from_uuid(OTHER)), FenceLineage::first(DatabaseId([9; 16])));
    let issuer = |lineage| FenceIssuer { store_epoch: 0, generation: NonZeroU64::MIN, lineage };
    let port = Arc::new(LineagesByNamespace {
        lineages: [
            (namespace_a, LineageStamp::new(issuer(lineage_a), BTreeSet::new(), lineage_a).unwrap()),
            (namespace_b, LineageStamp::new(issuer(lineage_b), BTreeSet::new(), lineage_b).unwrap()),
        ].into(),
        reads: Default::default(),
    });
    writer.options.fence_registers = Some(port.clone());
    let raise = |lineage, value| adapter::Mutation::Fence(FenceWrite::Raise {
        key: FenceKey { lineage, slot: 1 }, value: FenceValue::at(value).unwrap(), issued_under: Some(issuer(lineage)),
    });

    let under_a = submission(&cell, &writer, 1, vec![], vec![raise(lineage_a, 41)]);
    assert!(matches!(submit(&mut writer, epoch, under_a).await.adapter, Some(Evidence::Applied { .. })));
    let under_b = adapter::Submit {
        fence_lineage: Some(installation_b.clone()), ..submission(&cell, &writer, 2, vec![], vec![raise(lineage_b, 7)])
    };
    assert!(matches!(submit(&mut writer, epoch, under_b).await.adapter, Some(Evidence::Applied { .. })));
    let a_issuer_under_b = adapter::Submit {
        fence_lineage: Some(installation_b), ..submission(&cell, &writer, 3, vec![], vec![raise(lineage_a, 42)])
    };
    let before_refusal = writer.state().head;
    let refused = writer.writes().adapter_submit_as(epoch, PRINCIPAL, Some(FENCE_ACTOR), a_issuer_under_b, DecisionVisibility::unrestricted())
        .await.unwrap_err();
    assert_eq!(refused.kind, Kind::Conflict(ConflictKind::FenceLineageSuperseded));
    assert_eq!(writer.state().head, before_refusal);

    assert_eq!(*port.reads.lock().unwrap(), [namespace_a, namespace_b, namespace_b]);
    let floors = writer.head().meta.fence_floors().clone();
    let at = |namespace, lineage| floors.get(FenceId { namespace, key: FenceKey { lineage, slot: 1 } }).map(|state| state.value);
    assert_eq!(at(namespace_a, lineage_a), FenceValue::at(41));
    assert_eq!(at(namespace_b, lineage_b), FenceValue::at(7));
    assert_eq!(at(namespace_b, lineage_a), None);
}

#[tokio::test]
async fn a_fence_write_acts_in_its_bound_stable_actors_lineage_whatever_its_receipt_principal() {
    use std::{collections::BTreeSet, num::NonZeroU64};
    use rtdb_typed::fence::{FenceActor, FenceId, FenceIssuer, FenceKey, FenceLineage, FenceValue, FenceWrite, LineageStamp};
    use rtdb_value::coord::DatabaseId;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let lineage = FenceLineage::first(DatabaseId::from_uuid(OTHER));
    let issuer = FenceIssuer { store_epoch: 0, generation: NonZeroU64::MIN, lineage };
    let port = Arc::new(LineagesByNamespace {
        lineages: [(fence_namespace(), LineageStamp::new(issuer, BTreeSet::new(), lineage).unwrap())].into(),
        reads: Default::default(),
    });
    writer.options.fence_registers = Some(port.clone());
    let raise = |value| vec![adapter::Mutation::Fence(FenceWrite::Raise {
        key: FenceKey { lineage, slot: 1 }, value: FenceValue::at(value).unwrap(), issued_under: Some(issuer),
    })];
    let (ledger_grant, data_grant) = ([21; 32], [22; 32]);
    let visibility = DecisionVisibility::unrestricted;

    let under_ledger_grant = submission(&cell, &writer, 1, vec![], raise(41));
    let applied = writer.writes().adapter_submit_as(epoch, ledger_grant, Some(FENCE_ACTOR), under_ledger_grant, visibility()).await.unwrap();
    assert!(matches!(applied.adapter, Some(Evidence::Applied { .. })));
    let under_data_grant = submission(&cell, &writer, 2, vec![], raise(42));
    let applied = writer.writes().adapter_submit_as(epoch, data_grant, Some(FENCE_ACTOR), under_data_grant, visibility()).await.unwrap();
    assert!(matches!(applied.adapter, Some(Evidence::Applied { .. })), "a second grant of the same actor raises the same fence");
    assert_eq!(*port.reads.lock().unwrap(), [fence_namespace(), fence_namespace()]);
    let fence = FenceId { namespace: fence_namespace(), key: FenceKey { lineage, slot: 1 } };
    assert_eq!(writer.head().meta.fence_floors().get(fence).map(|state| state.value), FenceValue::at(42));

    let before = writer.state().head;
    let unbound = submission(&cell, &writer, 3, vec![], raise(43));
    assert!(writer.writes().adapter_submit_as(epoch, ledger_grant, None, unbound, visibility()).await.is_err(),
        "a fence write without its authenticated actor has no lineage");
    let stranger = submission(&cell, &writer, 4, vec![], raise(43));
    assert!(writer.writes().adapter_submit_as(epoch, ledger_grant, Some(FenceActor::new([6; 32])), stranger, visibility()).await.is_err(),
        "another actor holds no lineage of this name");
    assert_eq!(writer.state().head, before);
    assert_eq!(port.reads.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn a_follower_replays_home_transaction_metadata_with_its_batch() {
    use std::{collections::BTreeSet, num::NonZeroU64, sync::Mutex};
    use rtdb_typed::fence::{FenceId, FenceIssuer, FenceKey, FenceLineage, FenceValue, FenceWrite, LineageStamp};
    use rtdb_typed::generation_floor::GenerationFloor;
    use rtdb_value::{coord::DatabaseId, unit_digest::GenerationUnit};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let key = b"release".to_vec();
    let global = submission(&cell, &writer, 1, vec![], vec![
        adapter::Mutation::SetGlobal { key: key.clone(), value_digest: [8; 32] },
    ]);
    let global = submit(&mut writer, epoch, global).await;
    assert!(matches!(global.adapter, Some(Evidence::Applied { .. })));

    let lineage = FenceLineage::first(DatabaseId::from_uuid(OTHER));
    let issuer = FenceIssuer { store_epoch: 0, generation: NonZeroU64::MIN, lineage };
    writer.options.fence_registers = Some(Arc::new(FencePort {
        current: LineageStamp::new(issuer, BTreeSet::new(), lineage).unwrap(),
        calls: Mutex::new(Vec::new()),
        unavailable: Default::default(),
    }));
    let fence = FenceId { namespace: fence_namespace(), key: FenceKey { lineage, slot: 1 } };
    let value = FenceValue::at(41).unwrap();
    let raise = submission(&cell, &writer, 2, vec![], vec![
        adapter::Mutation::Fence(FenceWrite::Raise { key: fence.key, value, issued_under: Some(issuer) }),
    ]);
    assert!(matches!(submit(&mut writer, epoch, raise).await.adapter, Some(Evidence::Applied { .. })));

    let unit = GenerationUnit { protection: [7; 32], generation: 4 };
    let purge = submission(&cell, &writer, 3, vec![], vec![erase_unit(&unit.to_unit())]);
    assert!(matches!(submit(&mut writer, epoch, purge).await.adapter, Some(Evidence::Applied { .. })));

    let reader = cell.reader(DATABASE).await;
    let head = reader.head();
    assert_eq!(head.meta.named_generation(&key, head.cut().basis.version()), Some(global.basis.version()));
    assert_eq!(head.meta.fence_floors().get(fence).unwrap().value, value);
    assert_eq!(head.meta.generation_floors().get(&unit.protection), GenerationFloor::AtLeast(5));
}

#[tokio::test]
async fn an_owner_counter_add_replays_with_its_batch() {
    use rtdb_typed::owner_counter::{Add, Key, Tenure};
    use rtdb_value::{coord::DatabaseId, timestamp::Timestamp};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let add = submission(&cell, &writer, 1, vec![], vec![adapter::Mutation::AddOwnerCounter(Add {
        key: Key { window_end_micros: 1 << 60, scope: b"meter".to_vec() }, close_at_micros: (1 << 60) + 1, amount: 7,
    })]);
    let visibility = DecisionVisibility::unrestricted;
    let anonymous = submission(&cell, &writer, 2, vec![], add.ops.clone());
    assert!(writer.writes().adapter_submit(epoch, PRINCIPAL, anonymous, visibility()).await.is_err(), "a counter belongs to an actor");
    let applied = writer.writes().adapter_submit_as(epoch, PRINCIPAL, Some(FENCE_ACTOR), add, visibility()).await.unwrap();
    assert!(matches!(applied.adapter, Some(Evidence::Applied { .. })));

    let reader = cell.reader(DATABASE).await;
    let head = reader.head();
    let serving = Tenure { database: DatabaseId::from_uuid(DATABASE), owner: HOME_OWNER, epoch: 1 };
    let end = Timestamp(i64::MAX);
    let page = head.meta.owner_counter_page(serving, head.cut().basis.version(), end, end, None);
    assert_eq!(page.counters.iter().map(|counter| (counter.address.actor, counter.amount)).collect::<Vec<_>>(), [(FENCE_ACTOR, 7)]);
}

/// The receiver got 12 from the lost database before the loss, and gets the same address with 7 after it.
#[tokio::test]
async fn the_successors_of_a_loss_take_over_each_owed_counter_and_a_fork_takes_none() {
    use rtdb_fold_persisted::{durable_roots::put_unflushed_loss_successor, history::DbHead};
    use rtdb_typed::owner_counter::{Add, Key, Outcome as Settled, Settlement, Tenure};
    use rtdb_value::{coord::DatabaseId, timestamp::Timestamp};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut lost, epoch) = writer_with_history(&cell).await;
    let add = |amount| adapter::Mutation::AddOwnerCounter(Add {
        key: Key { window_end_micros: 1 << 60, scope: b"meter".to_vec() }, close_at_micros: (1 << 60) + 1, amount,
    });
    let serving = |database: Uuid| Tenure { database: DatabaseId::from_uuid(database), owner: HOME_OWNER, epoch: 1 };
    let owed = |database: Uuid, meta: &DbHead| {
        let end = Timestamp(i64::MAX);
        meta.owner_counter_page(serving(database), meta.head().basis.version(), end, end, None).counters
    };

    let first = submission(&cell, &lost, 1, vec![], vec![add(7)]);
    assert!(matches!(submit(&mut lost, epoch, first).await.adapter, Some(Evidence::Applied { .. })));
    let before = owed(DATABASE, &lost.head().meta);
    let (at, root) = lost.forks().retained_root(None).await.unwrap();
    cell.loss_successor(DATABASE, at, root).await;
    let fork = Uuid::from_u128(0x3004);
    cell.child_for(fork, DATABASE, at, root).await;
    let above = submission(&cell, &lost, 2, vec![], vec![add(5)]);
    assert!(matches!(submit(&mut lost, epoch, above).await.adapter, Some(Evidence::Applied { .. })));
    assert_eq!(owed(DATABASE, &lost.head().meta)[0].amount, 12, "the lost database can have delivered this");
    cell.logs.declare_loss(DATABASE, CHILD, at).await.unwrap();

    assert!(owed(fork, &cell.reader(fork).await.head().meta).is_empty(), "the parent of a fork delivers its own");

    // A second loss before the first successor wrote a root of its own.
    let next = Uuid::from_u128(0x3002);
    let witnessed = cell.keeper_time(CHILD).witness().await.unwrap();
    let (cold, _) = put_unflushed_loss_successor(cell.store.as_ref(), CHILD, next, witnessed, None).await.unwrap();
    let reopened = rtdb_tx::replay::Committed::from_cold(
        next, lost.catalogs(), lost.options.adapter_receipt_retention, &cold.opened().unwrap(),
    ).await.unwrap();
    assert_eq!(owed(next, &reopened.transactions.head().meta), before, "no hop of the chain drops the counter");

    let mut successor = cell.writer(CHILD, 1).await;
    let holder = crate::cut_evidence::PositionHolder::Ancestor(Some(DatabaseId::from_uuid(DATABASE)));
    assert_eq!(successor.write_view().position_holder(at).await.unwrap(), holder, "an erase at the cut was the lost database's");
    let births = successor.write_view().births_from(DatabaseId::from_uuid(DATABASE)).await.unwrap().unwrap();
    let born = births.iter().map(|birth| birth.forked(successor.db_log.facts()).unwrap().unwrap()).collect::<Vec<_>>();
    assert_eq!(born.iter().map(|birth| birth.child()).collect::<Vec<_>>(), [DatabaseId::from_uuid(CHILD)], "one signed birth leads there");
    assert_eq!(born[0].point().unwrap().cut.basis.database_id(), DATABASE.into_bytes());
    assert!(successor.write_view().births_from(DatabaseId::from_uuid(OTHER)).await.unwrap().is_none(), "no stranger is an ancestor");
    let taken = owed(CHILD, &successor.head().meta);
    assert_eq!(taken, before, "the address, the revision and the amount at the cut");
    assert_eq!(taken[0].address.tenure.database, DatabaseId::from_uuid(DATABASE), "so a receiver sees that it was taken over");
    assert_eq!(successor.head().meta.owner_counter_due(serving(CHILD)), Some(0), "nobody adds to it any more");

    let retire = submission(&cell, &successor, 3, vec![], vec![adapter::Mutation::SettleOwnerCounter(Settlement {
        serving_owner: HOME_OWNER, address: taken[0].address.clone(), revision: taken[0].revision, outcome: Settled::Retire,
    })]);
    let premises = rtdb_tx::transact::FencePremises {
        claims: Vec::new(), expected_incarnation: Some(successor.head().meta.fence_incarnation()),
    };
    let retire = GuardedWrite::adapter(PRINCIPAL, retire).with_fence_actor(Some(FENCE_ACTOR)).with_fence_premises(premises).unwrap();
    assert!(matches!(successor.apply_transaction(&retire).await.unwrap().adapter, Some(Evidence::Applied { .. })));
    assert!(owed(CHILD, &successor.head().meta).is_empty());
}

#[tokio::test]
async fn fence_first_raise_enrolls_before_reading_lineage_and_later_raises_need_no_cell_store() {
    use std::{collections::BTreeSet, num::NonZeroU64, sync::Mutex};
    use rtdb_typed::fence::{FenceClaim, FenceId, FenceIssuer, FenceKey, FenceLineage, FenceRefusal, FenceValue, FenceWrite, LineageStamp};
    use rtdb_value::coord::DatabaseId;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let lineage = FenceLineage::first(DatabaseId::from_uuid(OTHER));
    let issuer = FenceIssuer { store_epoch: 0, generation: NonZeroU64::MIN, lineage };
    let port = Arc::new(FencePort {
        current: LineageStamp::new(issuer, BTreeSet::new(), lineage).unwrap(),
        calls: Mutex::new(Vec::new()),
        unavailable: Default::default(),
    });
    writer.options.fence_registers = Some(port.clone());
    let key = FenceKey { lineage, slot: 1 };
    let raise = |value, issued_under| adapter::Mutation::Fence(FenceWrite::Raise {
        key, value: FenceValue::at(value).unwrap(), issued_under,
    });
    let first = submission(&cell, &writer, 1, vec![], vec![raise(41, Some(issuer))]);
    let receipt = submit(&mut writer, epoch, first).await;
    assert!(matches!(receipt.adapter, Some(Evidence::Applied { fences, .. }) if fences[0].value == FenceValue::at(41).unwrap()));
    assert_eq!(*port.calls.lock().unwrap(), ["enroll", "read"]);

    writer.options.fence_registers = None;
    let next = submission(&cell, &writer, 2, vec![], vec![raise(42, None)]);
    let receipt = submit(&mut writer, epoch, next).await;
    assert!(matches!(receipt.adapter, Some(Evidence::Applied { fences, .. }) if fences[0].value == FenceValue::at(42).unwrap()));
    assert_eq!(*port.calls.lock().unwrap(), ["enroll", "read"]);

    writer.options.fence_registers = Some(port.clone());
    let confirm = submission(&cell, &writer, 3, vec![], vec![
        adapter::Mutation::Fence(FenceWrite::Confirm { lineage, issued_under: issuer }),
    ]);
    assert!(matches!(submit(&mut writer, epoch, confirm).await.adapter, Some(Evidence::Applied { .. })));
    let fence = FenceId { namespace: fence_namespace(), key };
    let claim = FenceClaim { fence, value: NonZeroU64::new(42).unwrap() };
    let stale_claim = FenceClaim { value: NonZeroU64::new(41).unwrap(), ..claim };
    let premises = rtdb_tx::transact::FencePremises {
        claims: vec![stale_claim], expected_incarnation: Some(writer.head().meta.fence_incarnation()),
    };
    let fenced = |writer: &WriterCore, retry, value| GuardedWrite::adapter(
        PRINCIPAL, submission(&cell, writer, retry, vec![], vec![raise(value, None)]),
    ).with_fence_actor(Some(FENCE_ACTOR)).with_fence_premises(premises.clone()).unwrap();
    let original_request = fenced(&writer, 6, 44);
    let original = writer.apply_transaction(&original_request).await.unwrap();
    assert!(matches!(&original.adapter, Some(Evidence::Refused(Refusal::Fence(FenceRefusal::Fenced { .. })))));
    let recover = |request: &GuardedWrite| {
        let (_, submit) = request.adapter_submit().unwrap();
        let fingerprint = rtdb_tx::adapter::submit_fingerprint(submit, &premises, None, None).unwrap();
        rtdb_tx::transact::ReceiptMatch::AdapterFingerprint(fingerprint)
    };
    let anchor = rtdb_value::id::Place::Home;
    let retained = writer.writes().anchored_receipt(&original.key, None, anchor, recover(&original_request)).await.unwrap();
    assert_eq!(retained.basis, original.basis);
    assert_eq!(retained.adapter, original.adapter);
    let changed_request = fenced(&writer, 6, 45);
    let substituted = writer.writes().anchored_receipt(&original.key, None, anchor, recover(&changed_request)).await.unwrap_err();
    assert_eq!(substituted.code, rtdb_tx::errors::IDEMPOTENCY_KEY);
    let read = submission(&cell, &writer, 4, vec![], vec![raise(43, None)]);
    let write = GuardedWrite::adapter(PRINCIPAL, read).with_fence_actor(Some(FENCE_ACTOR))
        .with_fence_premises(rtdb_tx::transact::FencePremises { claims: vec![claim], expected_incarnation: None }).unwrap();
    let read_count = writer.fence_drain_count(fence.namespace);
    let through = writer.state().head;
    let rebuild = Uuid::from_u128(65);
    assert_eq!(writer.drain_fence_lineage(fence.namespace, rebuild).await.unwrap(), through);
    assert_eq!(writer.fence_drain_count(fence.namespace), read_count + 1);
    assert!(writer.require_fence_drain_count(fence.namespace, read_count).is_err());
    let receipt = writer.apply_transaction(&write).await.unwrap();
    assert_eq!(receipt.adapter, Some(Evidence::Unrecorded(Refusal::Fence(FenceRefusal::FencesUnenrolled { fence }))));
    let replay = writer.apply_transaction(&original_request).await.unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.basis, original.basis);
    assert_eq!(replay.adapter, original.adapter);
    let changed = fenced(&writer, 6, 45);
    let conflict = writer.apply_transaction(&changed).await.unwrap();
    assert_eq!(conflict.adapter, Some(Evidence::Unrecorded(Refusal::KeyConflict)));
    let fresh = fenced(&writer, 7, 44);
    let refused = writer.apply_transaction(&fresh).await.unwrap();
    assert_eq!(refused.adapter, Some(Evidence::Unrecorded(Refusal::Fence(FenceRefusal::FencesUnenrolled { fence }))));
    assert_eq!(writer.state().head, through);
    assert_eq!(*port.calls.lock().unwrap(), ["enroll", "read", "read"]);

    writer.resume_fence_lineage(fence.namespace, rebuild).await.unwrap();
    let mut poll = crate::pipeline::fences::FenceEnrollmentPoll::new(writer.monotonic().now());
    let stale = poll.next(&writer).await;
    let rebuild = Uuid::from_u128(66);
    writer.drain_fence_lineage(fence.namespace, rebuild).await.unwrap();
    writer.resume_fence_lineage(fence.namespace, rebuild).await.unwrap();
    writer.order_fence_enrollment(stale).await.unwrap();
    assert_eq!(writer.state().head, through);
    assert_eq!(writer.apply_transaction(&write).await.unwrap().adapter,
        Some(Evidence::Unrecorded(Refusal::Fence(FenceRefusal::FencesUnenrolled { fence }))));

    port.unavailable.store(true, std::sync::atomic::Ordering::SeqCst);
    let mut poll = crate::pipeline::fences::FenceEnrollmentPoll::new(writer.monotonic().now());
    let unavailable = poll.next(&writer).await;
    writer.order_fence_enrollment(unavailable).await.unwrap();
    assert_eq!(writer.writes().adapter_writer().await.unwrap().epoch, epoch);
    assert_eq!(writer.apply_transaction(&write).await.unwrap_err().code, rtdb_typed::errors::FENCE_REGISTERS_UNAVAILABLE);
    assert_eq!(writer.state().head, through);
    port.unavailable.store(false, std::sync::atomic::Ordering::SeqCst);

    let mut poll = crate::pipeline::fences::FenceEnrollmentPoll::new(writer.monotonic().now());
    let observed = poll.next(&writer).await;
    let row_cut = writer.head().cut();
    writer.order_fence_enrollment(observed).await.unwrap();
    assert_eq!(writer.state().head, Lsn(through.0 + 2));
    assert_eq!(writer.head().cut(), row_cut);
    assert_eq!(writer.head().meta.fence_floors().claim_enrollment(fence.namespace, lineage.ledger), Some(issuer));
    assert!(matches!(writer.apply_transaction(&write).await.unwrap().adapter, Some(Evidence::Applied { .. })));

    use rtdb_domain::principal_revocation::{PrincipalRevocations, TerminalPrincipalRevocation};
    let cell_name = writer.db_log.seat().unwrap().log.scope().cell.to_string();
    let mut observation = PrincipalRevocations::empty(cell_name.clone());
    let row = TerminalPrincipalRevocation::new(cell_name.clone(), PRINCIPAL, Uuid::from_u128(73)).unwrap();
    observation.observe(row.clone()).unwrap();
    let authority = writer.authority().unwrap();
    use rtdb_fold_persisted::history::PrincipalRevocationCheckpoint;
    use rtdb_value::schema::Schema;
    let admission = rtdb_history::admission::SchemaAdmitted::from_single(
        PrincipalRevocationCheckpoint::NAME, PrincipalRevocationCheckpoint::ID,
    );
    writer.writes().append_sections(authority, rtdb_history::Entry::single(&admission).unwrap()).await.unwrap();
    writer.ingest_principal_revocations(authority, &observation).await.unwrap();
    let at = writer.head().meta.principal_revocations().receipt(&PRINCIPAL).unwrap().1;
    let before_incomplete = writer.state().head;
    let incomplete = PrincipalRevocations::empty(cell_name);
    assert!(writer.ingest_principal_revocations(authority, &incomplete).await.is_err());
    assert_eq!(writer.state().head, before_incomplete);
    assert_eq!(writer.head().meta.principal_revocations().receipt(&PRINCIPAL), Some((&row, at)));
    let replayed = writer.apply_transaction(&original_request).await.unwrap();
    assert!(replayed.replayed);
    assert_eq!(replayed.adapter, original.adapter);
    let next = fenced(&writer, 8, 46);
    let refused = writer.apply_transaction(&next).await.unwrap();
    assert_eq!(refused.adapter, Some(Evidence::Unrecorded(Refusal::Unauthorized)));

    writer.flush_writer().park().await.unwrap();
    let reopened = cell.reader(DATABASE).await;
    assert_eq!(reopened.head().meta.principal_revocations().receipt(&PRINCIPAL), Some((&row, at)));
}

#[tokio::test]
async fn a_fence_write_needs_write_over_every_label() {
    use std::{num::NonZeroU64, sync::Mutex};
    use rtdb_typed::fence::{FenceIssuer, FenceKey, FenceLineage, FenceSpan, FenceValue, FenceWrite, LineageStamp};
    use rtdb_value::{coord::DatabaseId, labels::{ReaderScope, WriteLabels}};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let lineage = FenceLineage::first(DatabaseId::from_uuid(OTHER));
    let issuer = FenceIssuer { store_epoch: 0, generation: NonZeroU64::MIN, lineage };
    let stamp = LineageStamp::new(issuer, Default::default(), lineage).unwrap();
    let port = Arc::new(FencePort { current: stamp.clone(), calls: Mutex::new(Vec::new()), unavailable: Default::default() });
    writer.options.fence_registers = Some(port.clone());
    let raise = |slot, issued_under| FenceWrite::Raise { key: FenceKey { lineage, slot }, value: FenceValue::at(41).unwrap(), issued_under };
    let seal = || FenceWrite::Seal { span: FenceSpan::lineage(lineage), issued_under: issuer };
    let fences = |writer: &WriterCore, retry, write| submission(&cell, writer, retry, vec![], vec![adapter::Mutation::Fence(write)]);
    // Neither of the two reads a protected row: only the write labels differ.
    let every = || ReaderScope::PublicOnly.for_decision().with_write_labels(WriteLabels::All);
    let team = || DecisionVisibility::unrestricted().with_write_labels(WriteLabels::Only([b"team".to_vec()].into()));

    let first = fences(&writer, 1, raise(1, Some(issuer)));
    let applied = writer.writes().adapter_submit_as(epoch, PRINCIPAL, Some(FENCE_ACTOR), first.clone(), every()).await.unwrap();
    assert!(matches!(applied.adapter, Some(Evidence::Applied { .. })));
    let (head, calls) = (writer.state().head, port.calls.lock().unwrap().clone());

    let held_back = [
        raise(1, Some(issuer)), raise(1, None), raise(2, Some(issuer)), raise(2, None), seal(),
        FenceWrite::Confirm { lineage, issued_under: issuer }, FenceWrite::Stamp { stamp, ledger: false },
    ];
    for (retry, write) in (2..).zip(held_back) {
        let request = fences(&writer, retry, write);
        let refused = writer.writes().adapter_submit_as(epoch, PRINCIPAL, Some(FENCE_ACTOR), request, team()).await.unwrap();
        assert_eq!(refused.adapter, Some(Evidence::Unrecorded(Refusal::Unauthorized)), "a raised fence and an unknown one answer alike");
    }
    let replayed = writer.writes().adapter_submit_as(epoch, PRINCIPAL, Some(FENCE_ACTOR), first, team()).await.unwrap();
    assert!(replayed.replayed, "a retained receipt answers its retry under a narrower grant");
    assert_eq!(replayed.adapter, applied.adapter);
    assert_eq!(writer.state().head, head);
    assert_eq!(*port.calls.lock().unwrap(), calls, "a refusal enrolls nothing and reads no register");

    let sealed = fences(&writer, 20, seal());
    let sealed = writer.writes().adapter_submit_as(epoch, PRINCIPAL, Some(FENCE_ACTOR), sealed, every()).await.unwrap();
    assert!(matches!(sealed.adapter, Some(Evidence::Applied { .. })));
}

#[tokio::test]
async fn a_global_and_a_counter_settlement_need_read_and_write_over_every_label() {
    use rtdb_typed::owner_counter::{Address, Key, Outcome, Settlement, Tenure};
    use rtdb_value::{coord::{DatabaseId, Version}, labels::{ReaderScope, WriteLabels}};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let global = || adapter::Mutation::SetGlobal { key: b"release".to_vec(), value_digest: [8; 32] };
    let settle = || adapter::Mutation::SettleOwnerCounter(Settlement {
        serving_owner: HOME_OWNER,
        address: Address {
            tenure: Tenure { database: DatabaseId::from_uuid(DATABASE), owner: HOME_OWNER, epoch },
            actor: FENCE_ACTOR, key: Key { window_end_micros: 10, scope: b"meter".to_vec() },
        },
        revision: Version(1), outcome: Outcome::Retire,
    });
    let every = DecisionVisibility::unrestricted;
    let reads = || every().with_write_labels(WriteLabels::Only([b"team".to_vec()].into()));
    let writes = || ReaderScope::PublicOnly.for_decision().with_write_labels(WriteLabels::All);

    let first = submission(&cell, &writer, 1, vec![], vec![global()]);
    let applied = writer.writes().adapter_submit(epoch, PRINCIPAL, first.clone(), every()).await.unwrap();
    assert!(matches!(applied.adapter, Some(Evidence::Applied { .. })));
    let head = writer.state().head;

    for (retry, (op, visibility)) in (2..).zip([(global(), reads()), (global(), writes()), (settle(), reads()), (settle(), writes())]) {
        let request = submission(&cell, &writer, retry, vec![], vec![op]);
        let refused = writer.writes().adapter_submit(epoch, PRINCIPAL, request, visibility).await.unwrap();
        assert_eq!(refused.adapter, Some(Evidence::Unrecorded(Refusal::Unauthorized)), "retry {retry}");
    }
    let unnamed = submission(&cell, &writer, 6, vec![], vec![settle()]);
    let unnamed = writer.writes().adapter_submit(epoch, PRINCIPAL, unnamed, every()).await.unwrap();
    assert_eq!(unnamed.adapter, Some(Evidence::Unrecorded(Refusal::InvalidMutation { mutation: 0 })), "a settlement names its incarnation");

    let replayed = writer.writes().adapter_submit(epoch, PRINCIPAL, first, reads()).await.unwrap();
    assert!(replayed.replayed, "a retained receipt answers its retry under a narrower grant");
    assert_eq!(replayed.adapter, applied.adapter);
    assert_eq!(writer.state().head, head);
}

#[tokio::test]
async fn a_recorded_fence_publish_keeps_its_original_refusal_after_abandon() {
    use std::{num::NonZeroU64, sync::Mutex};
    use crate::publication::PublicationAdmission;
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
    use rtdb_typed::fence::{FenceClaim, FenceId, FenceIssuer, FenceKey, FenceLineage, FenceRefusal, FenceValue, FenceWrite, LineageStamp};
    use rtdb_value::coord::DatabaseId;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let lineage = FenceLineage::first(DatabaseId::from_uuid(DATABASE));
    let issuer = FenceIssuer { store_epoch: 0, generation: NonZeroU64::MIN, lineage };
    writer.options.fence_registers = Some(Arc::new(FencePort {
        current: LineageStamp::new(issuer, Default::default(), lineage).unwrap(),
        calls: Mutex::new(Vec::new()),
        unavailable: Default::default(),
    }));
    let binding = writer.writes().adapter_writer().await.unwrap();
    let fence = FenceId {
        namespace: fence_namespace(),
        key: FenceKey { lineage, slot: 1 },
    };
    let raised = submission(&cell, &writer, 1, vec![], vec![adapter::Mutation::Fence(FenceWrite::Raise {
        key: fence.key, value: FenceValue::at(2).unwrap(), issued_under: Some(issuer),
    })]);
    assert!(matches!(submit(&mut writer, binding.epoch, raised).await.adapter, Some(Evidence::Applied { .. })));
    let confirmed = submission(&cell, &writer, 2, vec![], vec![adapter::Mutation::Fence(FenceWrite::Confirm {
        lineage, issued_under: issuer,
    })]);
    assert!(matches!(submit(&mut writer, binding.epoch, confirmed).await.adapter, Some(Evidence::Applied { .. })));

    let admission = PublicationAdmission { writer: binding, grant: None, request: None };
    let id = PublicationId { database: binding.db_log, principal: PRINCIPAL, key: rtdb_value::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap() };
    let key = PartKey { cell: PartCell::HOME, name: b"part".to_vec() };
    let lease = rtdb_tx::publication::StageLease::Requested { until: writer.longest_lease().await };
    let part = Part::new(Vec::new(), Vec::new(), None).unwrap().with_stage_lease(Some(lease));
    let incarnation = writer.head().meta.fence_incarnation();
    writer.options.staging_stock_bytes = 8192;
    let writer = crate::pipeline::WriterHandle::new(writer);
    let staged = writer.stage_publication_part(admission, id.clone(), key.clone(), None, part.clone(), DecisionVisibility::unrestricted()).await.unwrap();
    let held = writer.applied_head().await.unwrap().meta.staging_root().clone();
    let tail = part.clone().with_stage_lease(None).with_fence_claims(vec![FenceClaim { fence, value: NonZeroU64::MIN }])
        .with_expected_incarnation(Some(incarnation)).unwrap();
    let publish = || writer.publish_publication(admission, id.clone(), staged.manifest, Some(tail.clone()), None,
        DecisionVisibility::unrestricted());
    let original = publish().await.unwrap().0;
    assert!(matches!(&original.adapter, Some(Evidence::Refused(Refusal::Fence(FenceRefusal::Fenced { .. })))));
    assert_eq!(writer.applied_head().await.unwrap().meta.staging_root(), &held);
    let error = writer.stage_publication_part(admission, id.clone(), key, Some(staged.part), part, DecisionVisibility::unrestricted()).await.unwrap_err();
    assert_eq!(error.code, rtdb_tx::errors::IDEMPOTENCY_KEY);
    assert_eq!(writer.abandon_publication(admission, id.clone(), staged.manifest).await.unwrap(), held.charged_bytes());

    let replayed = publish().await.unwrap().0;
    assert!(replayed.replayed);
    assert_eq!((replayed.basis, replayed.system_time, replayed.adapter), (original.basis, original.system_time, original.adapter));
    let head = writer.applied_head().await.unwrap();
    assert_eq!(head.cut().basis, original.basis);
    assert_eq!(head.meta.staging_root().charged_bytes(), 0);
}

#[tokio::test]
async fn an_inherited_exact_mask_captures_the_source_deadline_and_every_kept_total() {
    use rtdb_fold_core::erasure::{EraseMark, LineageErasures};
    use rtdb_typed::model::{IndexDef, IndexKind, OnExpire};
    use rtdb_value::timestamp::Timestamp;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    cell.at(1_000);
    let mut definition = adapter_definition();
    definition.expires = true;
    definition.indexes.push(IndexDef { name: "events".into(), kind: IndexKind::Total {
        group_by: vec![], sums: vec![], keeps_erased: true, overflow: Default::default(), on_expire: OnExpire::Fold, bound: None,
    } });
    let write = submission(&cell, &writer, 1, vec![], vec![
        adapter::Mutation::Define(definition.clone()), expiring_put(ADAPTER_PLACE, b"source", 2_000),
    ]);
    assert!(matches!(submit(&mut writer, epoch, write).await.adapter, Some(Evidence::Applied { .. })));
    let mut target = definition.clone();
    target.indexes.push(IndexDef { name: "building".into(), kind: IndexKind::Total {
        group_by: vec![], sums: vec![], keeps_erased: true, overflow: Default::default(), on_expire: OnExpire::Drop, bound: None,
    } });
    let stage = submission(&cell, &writer, 2, vec![], vec![adapter::Mutation::PrepareIndex {
        def: target.clone(), lease: rtdb_index::lifecycle::StageLease { owner: b"builder".to_vec(), expires_at_micros: 5_000 },
    }]);
    assert!(matches!(submit(&mut writer, epoch, stage).await.adapter, Some(Evidence::Applied { .. })));
    let head = writer.head();
    let table = definition.table.table_ref();
    let iid = head.snapshot().row_iid(&table, &EntityId::Binary(adapter_key(b"source")), None).unwrap();
    let looked = head.row_lookup(&writer.buffers(), &table, iid, Timestamp(1_500), &rtdb_tx::typed::cells::StoredGroups).await.unwrap();
    let rtdb_fold_persisted::head::RowEvidence::Held(row) = looked else { panic!("expected the row, got {looked:?}") };
    let mut parent = LineageErasures::default();
    parent.erase_version(&table, iid, row.version, (Timestamp(1_500), 0));
    let mut masks = LineageErasures::default();
    masks.extend_inherited(&parent);
    let evidence = head.capture_masked_rows(&writer.buffers(), &masks, &rtdb_tx::typed::cells::StoredGroups, 1).await.unwrap();
    assert_eq!((evidence.gone, evidence.unread), (0, 0));
    let full = head.capture_masked_rows(&writer.buffers(), &masks, &rtdb_tx::typed::cells::StoredGroups, 0).await.unwrap();
    assert_eq!((full.rows.len(), full.unread), (0, 1));
    let [ended] = evidence.rows.as_slice() else { panic!("expected one ending, got {evidence:?}"); };
    assert_eq!((ended.row, ended.version, ended.deadline), (iid.0, row.version, Some(2_000)));
    let generation = head.meta.table(&table).unwrap().generation;
    let identity = |name| rtdb_typed::index_projection::section_key(&target, name, generation).unwrap().identity;
    assert_eq!(ended.projections, [identity("events"), identity("building")]);
    let late = head.row_lookup(&writer.buffers(), &table, iid, Timestamp(2_000), &rtdb_tx::typed::cells::StoredGroups).await.unwrap();
    let rtdb_fold_persisted::head::RowEvidence::Held(late) = late else { panic!("expected the row, got {late:?}") };
    assert_eq!(late.projections, [identity("events")], "a row that expired before the erase counts only where expired rows do");
}

/// erasure.allium, index.allium: a total that keeps the count of a row gives the same number in the database that erases the
/// row and in a fork that inherited it. The erase reaches a live row, an expired one and one that the fork wrote again. (Unrun.)
#[tokio::test(start_paused = true)]
async fn a_forks_kept_totals_equal_its_parents_after_the_parents_erase() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;
    use rtdb_typed::model::{IndexDef, IndexKind, OnExpire};
    use rtdb_value::timestamp::Timestamp;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    let epoch = parent.writes().adapter_writer().await.unwrap().epoch;
    cell.at(1_000);
    let mut definition = adapter_definition();
    definition.expires = true;
    let total = |name: &str, keeps_erased, on_expire| IndexDef { name: name.into(), kind: IndexKind::Total {
        group_by: vec![], sums: vec![], keeps_erased, overflow: Default::default(), on_expire, bound: None,
    } };
    definition.indexes.extend([
        total("kept", true, OnExpire::Drop), total("folded", false, OnExpire::Fold), total("both", true, OnExpire::Fold),
    ]);
    let row = |id: &[u8], unit: &[u8], expires| {
        let adapter::Mutation::Put { table, mut row } = put_unit(id, b"row", unit) else { unreachable!() };
        row.expires = Some(adapter::Instant::At(expires));
        adapter::Mutation::Put { table, row }
    };
    let write = submission(&cell, &parent, 1, vec![], vec![
        adapter::Mutation::Define(definition.clone()),
        row(b"live", UNIT, 90_000), row(b"expired", UNIT, 1_800), row(b"rewritten", UNIT, 90_000),
    ]);
    assert!(matches!(submit(&mut parent, epoch, write).await.adapter, Some(Evidence::Applied { .. })));
    let (mut child, child_epoch) = forked_writer(&cell, &mut parent, CHILD, ForkFrom::Head).await;
    cell.at(1_500);
    let again = submission(&cell, &child, 2, vec![], vec![row(b"rewritten", b"other", 90_000)]);
    assert!(matches!(submit(&mut child, child_epoch, again).await.adapter, Some(Evidence::Applied { .. })));

    let kept = |head: &rtdb_fold_persisted::head::HeadState| {
        let generation = head.meta.table(&definition.table.table_ref()).unwrap().generation;
        let through = (head.cut().system_time, head.cut().basis.position());
        ["kept", "folded", "both"].map(|name| {
            let key = rtdb_typed::index_projection::section_key(&definition, name, generation).unwrap();
            head.meta.kept_erased_total(&key, ADAPTER_PLACE, through, Timestamp::MAX).unwrap().count
        })
    };
    end_idle_hold(&child).await;
    cell.at(2_000);
    let erase = submission(&cell, &parent, 42, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut parent, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    assert_eq!((kept(&parent.head()), stored_rows(&parent).await.len()), ([2, 1, 3], 0));

    assert_eq!(kept(&child.head()), [0; 3]);
    assert!(child.apply_lineage_masks().await.unwrap());
    assert_eq!((kept(&child.head()), stored_rows(&child).await.len()), ([1, 1, 2], 1), "the row that the fork wrote counts as its own");
    assert!(!child.apply_lineage_masks().await.unwrap());
    assert_eq!(kept(&cell.reader(CHILD).await.head()), [1, 1, 2], "a replay settles the same rows once");
}

/// The rows `b"live"` and `b"expired"` of the unit that the erase names, the second one over at 1 800, with one total that keeps
/// erased rows, one that folds expired rows and one that does both.
async fn kept_total_rows(cell: &Cell, parent: &mut WriterCore, epoch: u64) -> rtdb_typed::model::TableDef {
    use rtdb_typed::model::{IndexDef, IndexKind, OnExpire};

    let mut definition = adapter_definition();
    definition.expires = true;
    definition.indexes.extend([("kept", true, OnExpire::Drop), ("folded", false, OnExpire::Fold), ("both", true, OnExpire::Fold)]
        .map(|(name, keeps_erased, on_expire)| IndexDef { name: name.into(), kind: IndexKind::Total {
            group_by: vec![], sums: vec![], keeps_erased, overflow: Default::default(), on_expire, bound: None,
        } }));
    let mut ops = vec![adapter::Mutation::Define(definition.clone())];
    for (id, expires) in [(&b"live"[..], 90_000), (b"expired", 1_800)] {
        let adapter::Mutation::Put { table, mut row } = put_unit(id, b"row", UNIT) else { unreachable!() };
        row.expires = Some(adapter::Instant::At(expires));
        ops.push(adapter::Mutation::Put { table, row });
    }
    let write = submission(cell, parent, 1, vec![], ops);
    assert!(matches!(submit(parent, epoch, write).await.adapter, Some(Evidence::Applied { .. })));
    definition
}

/// What the totals of [`kept_total_rows`] keep of ended rows.
fn kept_totals(head: &rtdb_fold_persisted::head::HeadState, definition: &rtdb_typed::model::TableDef) -> [i64; 3] {
    let generation = head.meta.table(&definition.table.table_ref()).unwrap().generation;
    let through = (head.cut().system_time, head.cut().basis.position());
    ["kept", "folded", "both"].map(|name| {
        let key = rtdb_typed::index_projection::section_key(definition, name, generation).unwrap();
        head.meta.kept_erased_total(&key, ADAPTER_PLACE, through, rtdb_value::timestamp::Timestamp::MAX).unwrap().count as i64
    })
}

/// index.allium `KeptTotalsOfAFork`. Each cut of the fork stands below or above its parent's erase, and a parked fork has no
/// writer before the erase. (Unrun.)
#[tokio::test(start_paused = true)]
async fn a_fork_counts_the_rows_its_parent_erased_once_wherever_its_cut_stands() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    for (case, cut_above_the_erase, born_after_it) in [
        ("parked at the erase", false, false), ("born after an erase above its cut", false, true), ("cut above the erase", true, true),
    ] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut parent = cell.writer(DATABASE, 1).await;
        let epoch = parent.writes().adapter_writer().await.unwrap().epoch;
        cell.at(1_000);
        let definition = kept_total_rows(&cell, &mut parent, epoch).await;
        let below = parent.head().cut().basis.position();
        cell.at(1_500);
        let later = submission(&cell, &parent, 2, vec![], vec![expiring_put(b"another", b"later", 90_000)]);
        submit(&mut parent, epoch, later).await;
        if !born_after_it { fork_database(&cell, &mut parent, CHILD, ForkFrom::Position(below)).await; }

        cell.at(2_000);
        let erase = submission(&cell, &parent, 42, vec![], vec![erase_unit(UNIT)]);
        assert!(matches!(submit(&mut parent, epoch, erase).await.adapter, Some(Evidence::Applied { .. })), "{case}");
        let erased = parent.head().cut().basis.position();
        assert_eq!(kept_totals(&parent.head(), &definition), [1, 1, 2], "{case}");
        cell.at(2_500);
        let last = submission(&cell, &parent, 3, vec![], vec![expiring_put(b"another", b"last", 90_000)]);
        submit(&mut parent, epoch, last).await;
        if born_after_it {
            let cut = if cut_above_the_erase { erased } else { below };
            fork_database(&cell, &mut parent, CHILD, ForkFrom::Position(cut)).await;
        }

        let mut child = cell.writer(CHILD, 1).await;
        child.writes().adapter_writer().await.unwrap();
        while child.apply_lineage_masks().await.unwrap() {}
        assert_eq!(kept_totals(&child.head(), &definition), [1, 1, 2], "{case}");
        assert_eq!(kept_totals(&cell.reader(CHILD).await.head(), &definition), [1, 1, 2], "{case}: a replay counts the same");
        assert_eq!(cell.incidents.count(crate::incidents::KEPT_COUNT_LOST_TOTAL), 0, "{case}");
    }
}

/// The middle database settles the root's erase in a record behind its row cut. A fork cut there inherits those counts and
/// not the reflection, so it records the mask again. (Unrun.)
#[tokio::test(start_paused = true)]
async fn a_row_that_the_parent_settled_for_its_own_parent_is_never_settled_again_in_the_fork() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut root = cell.writer(DATABASE, 1).await;
    let root_epoch = root.writes().adapter_writer().await.unwrap().epoch;
    cell.at(1_000);
    let definition = kept_total_rows(&cell, &mut root, root_epoch).await;
    let (mut middle, epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    cell.at(1_500);
    let own = submission(&cell, &middle, 2, vec![], vec![expiring_put(b"another", b"own", 90_000)]);
    submit(&mut middle, epoch, own).await;
    end_idle_hold(&middle).await;
    cell.at(2_000);
    let erase = submission(&cell, &root, 42, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    middle.erasure_work().hold_family_closure().await.unwrap();
    let settled_at = middle.head().cut().basis.position();
    assert!(middle.apply_lineage_masks().await.unwrap());
    assert_eq!(kept_totals(&middle.head(), &definition), [1, 1, 2]);
    cell.at(2_500);
    let later = submission(&cell, &middle, 3, vec![], vec![expiring_put(b"another", b"later", 90_000)]);
    submit(&mut middle, epoch, later).await;

    fork_database(&cell, &mut middle, OTHER, ForkFrom::Position(settled_at)).await;
    let mut fork = cell.writer(OTHER, 1).await;
    fork.writes().adapter_writer().await.unwrap();
    while fork.apply_lineage_masks().await.unwrap() {}
    assert_eq!(kept_totals(&fork.head(), &definition), [1, 1, 2]);
}

/// The erase job empties the parent's images while the fork is parked. The fork's totals stay too low, its writer goes on, and an
/// operator is told once. (Unrun.)
#[tokio::test(start_paused = true)]
async fn a_fork_whose_evidence_is_gone_records_the_mask_and_tells_an_operator_once() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    for capped in [false, true] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut parent = cell.writer(DATABASE, 1).await;
        let epoch = parent.writes().adapter_writer().await.unwrap().epoch;
        cell.at(1_000);
        let definition = kept_total_rows(&cell, &mut parent, epoch).await;
        let cut = parent.head().cut().basis.position();
        parent.forks().retained_root(None).await.unwrap();
        cell.at(1_500);
        let later = submission(&cell, &parent, 2, vec![], vec![expiring_put(b"another", b"later", 90_000)]);
        submit(&mut parent, epoch, later).await;
        fork_database(&cell, &mut parent, CHILD, if capped { ForkFrom::Position(cut) } else { ForkFrom::Head }).await;
        cell.at(2_000);
        let erase = submission(&cell, &parent, 42, vec![], vec![erase_unit(UNIT)]);
        assert!(matches!(submit(&mut parent, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
        parent.forks().retained_root(None).await.unwrap();
        let waits = rtdb_erasure::Collector::over(&cell.passes, cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap_err();
        assert_eq!(waits.code, rtdb_erasure::errors::ERASE_MEMBER_UNRESOLVED, "the rows are rewritten, and the postings wait for the fork");

        let mut child = cell.writer(CHILD, 1).await;
        child.writes().adapter_writer().await.unwrap();
        while child.apply_lineage_masks().await.unwrap() {}
        assert_eq!(kept_totals(&child.head(), &definition), [0; 3], "capped: {capped}");
        assert_eq!(cell.incidents.count(crate::incidents::KEPT_COUNT_LOST_TOTAL), 1, "capped: {capped}");
        assert!(!child.apply_lineage_masks().await.unwrap());
        assert_eq!(cell.incidents.count(crate::incidents::KEPT_COUNT_LOST_TOTAL), 1, "capped: {capped}");
    }
}

/// Builds and applies the compactions that the root of `writer` offers, until it offers none, and answers how many applied.
async fn compact_until_done(cell: &Cell, database: Uuid, writer: &mut WriterCore) -> usize {
    use rtdb_maintenance::jobs::{JobBuilder, JobReply};

    let cancellation = tokio_util::sync::CancellationToken::new();
    let mut applied = 0;
    for _ in 0..8 {
        let requests = cell.jobs.compaction_requests(database, writer.flush_read().job_root().unwrap()).await.unwrap();
        if requests.is_empty() { return applied; }
        for request in requests {
            let Some(built) = cell.jobs.build(&request, &cancellation).await.unwrap() else { continue };
            let decision = writer.flush_writer().accept_job(&request, JobReply::Built(built)).await.unwrap();
            applied += usize::from(decision == Some(rtdb_catalog::Decision::Applied));
        }
    }
    panic!("the root offers compactions without end");
}

/// index.allium `KeptTotalsOfAFork`. A compaction of a capped fork rewrites the inherited file and takes the images of the erased
/// rows out. Behind the record of the mask it changes no total. Ahead of it the counts are lost, and an operator is told once.
/// (Unrun.)
#[tokio::test(start_paused = true)]
async fn a_compaction_of_a_fork_loses_the_counts_of_erased_rows_only_ahead_of_the_mask_record() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    for (ahead_of_the_mask, totals, incidents) in [(false, [1, 1, 2], 0), (true, [0; 3], 1)] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut parent = cell.writer(DATABASE, 1).await;
        let epoch = parent.writes().adapter_writer().await.unwrap().epoch;
        cell.at(1_000);
        let definition = kept_total_rows(&cell, &mut parent, epoch).await;
        let cut = parent.head().cut().basis.position();
        cell.at(1_500);
        let later = submission(&cell, &parent, 2, vec![], vec![expiring_put(b"another", b"later", 90_000)]);
        submit(&mut parent, epoch, later).await;
        let (mut child, _) = forked_writer(&cell, &mut parent, CHILD, ForkFrom::Position(cut)).await;
        end_idle_hold(&child).await;
        cell.at(2_000);
        let erase = submission(&cell, &parent, 42, vec![], vec![erase_unit(UNIT)]);
        assert!(matches!(submit(&mut parent, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));

        child.erasure_work().hold_family_closure().await.unwrap();
        if !ahead_of_the_mask { assert!(child.apply_lineage_masks().await.unwrap()); }
        child.forks().retained_root(None).await.unwrap();
        assert!(compact_until_done(&cell, CHILD, &mut child).await > 0, "ahead of the mask: {ahead_of_the_mask}");
        assert_eq!(child.apply_lineage_masks().await.unwrap(), ahead_of_the_mask);
        assert_eq!(kept_totals(&child.head(), &definition), totals, "ahead of the mask: {ahead_of_the_mask}");
        assert_eq!(kept_totals(&cell.reader(CHILD).await.head(), &definition), totals, "ahead of the mask: {ahead_of_the_mask}");
        assert_eq!(cell.incidents.count(crate::incidents::KEPT_COUNT_LOST_TOTAL), incidents, "ahead of the mask: {ahead_of_the_mask}");
    }
}

/// index.allium `KeptTotalsOfAFork`. The root erases, and the middle database has not recorded the mask when its own fork is cut.
/// A fork of the head inherits the census and settles the rows. One of an earlier cut begins with a census that leaves them
/// out, so its totals stay below those of the middle database. (Unrun.)
#[tokio::test(start_paused = true)]
async fn a_capped_fork_of_a_database_that_has_not_settled_its_ancestors_erase_counts_too_low() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    for (capped, totals) in [(false, [1, 1, 2]), (true, [0; 3])] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut root = cell.writer(DATABASE, 1).await;
        let root_epoch = root.writes().adapter_writer().await.unwrap().epoch;
        cell.at(1_000);
        let definition = kept_total_rows(&cell, &mut root, root_epoch).await;
        let (mut middle, epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
        cell.at(1_500);
        let own = submission(&cell, &middle, 2, vec![], vec![expiring_put(b"another", b"own", 90_000)]);
        submit(&mut middle, epoch, own).await;
        let cut = middle.head().cut().basis.position();
        cell.at(1_600);
        let later = submission(&cell, &middle, 3, vec![], vec![expiring_put(b"another", b"later", 90_000)]);
        submit(&mut middle, epoch, later).await;
        end_idle_hold(&middle).await;
        cell.at(2_000);
        let erase = submission(&cell, &root, 42, vec![], vec![erase_unit(UNIT)]);
        assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));

        fork_database(&cell, &mut middle, OTHER, if capped { ForkFrom::Position(cut) } else { ForkFrom::Head }).await;
        assert_eq!(kept_totals(&middle.head(), &definition), [0; 3], "the middle database has not settled the erase");
        let mut fork = cell.writer(OTHER, 1).await;
        fork.writes().adapter_writer().await.unwrap();
        while fork.apply_lineage_masks().await.unwrap() {}
        assert_eq!(kept_totals(&fork.head(), &definition), totals, "capped: {capped}");
        assert!(middle.apply_lineage_masks().await.unwrap());
        assert_eq!(kept_totals(&middle.head(), &definition), [1, 1, 2], "capped: {capped}");
    }
}

#[tokio::test]
async fn row_expiry_deadlines_follow_the_exact_keeper_append() {
    use rtdb_row_deadlines::RowDeadlineIndex;
    use rtdb_log::deadline::RowDeadlineHead;
    use rtdb_store::register::Db;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    cell.at(1_000);
    let mut definition = adapter_definition();
    definition.expires = true;
    let request = submission(&cell, &writer, 1, vec![], vec![
        adapter::Mutation::Define(definition.clone()),
        expiring_put(ADAPTER_PLACE, b"soon", 2_000),
        expiring_put(ADAPTER_PLACE, b"later", 3_000),
    ]);
    assert!(matches!(submit(&mut writer, epoch, request).await.adapter, Some(Evidence::Applied { .. })));

    let log = cell.logs.observer(DATABASE);
    let objects = writer.options.row_deadline_store.clone().unwrap();
    let memory = Arc::clone(&writer.options.memory);
    let index = RowDeadlineIndex::new(&objects, &memory, log.db.cell.as_str(), Db(DATABASE));
    let before = log.head().await.unwrap();
    let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&before).await.unwrap() else { panic!("expected an open head"); };
    assert_eq!(index.next_automatic_expiry(roots).await.unwrap(), Some(2_000));
    assert!(roots.fired.is_none());

    let basis = writer.head().cut().basis.position();
    let entries = vec![adapter::ExpiryEntry {
        table: definition.table, key: adapter_key(b"soon"), expires: 2_000,
    }];
    cell.at(2_000);
    let database = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(DATABASE.into_bytes())).bytes();
    let sweep = adapter::Submit::sweep(database, rtdb_value::retry_identity::RetryIdentity::perpetual([7; 16]).unwrap(), entries.clone());
    let denied = writer.writes().adapter_submit(epoch, adapter::SWEEP_PRINCIPAL, sweep, DecisionVisibility::unrestricted())
        .await.unwrap_err();
    assert!(denied.is(&Kind::Forbidden(rtdb_value::error::ForbiddenKind::PermissionDenied)));
    assert_eq!(writer.head().cut().basis.position(), basis);
    let receipt = writer.order_expiry_sweep(entries).await.unwrap();
    assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })));
    let after = log.head().await.unwrap();
    let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&after).await.unwrap() else { panic!("expected an open head"); };
    assert_eq!(index.next_automatic_expiry(roots).await.unwrap(), Some(3_000));
    assert!(roots.fired.is_none());
}

#[tokio::test]
async fn row_expiry_deadlines_retire_superseded_slices_in_the_replacement_append() {
    use rtdb_row_deadlines::RowDeadlineIndex;
    use rtdb_log::deadline::RowDeadlineHead;
    use rtdb_store::register::Db;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    cell.at(1_000);
    let mut definition = adapter_definition();
    definition.valid_mode = (true).into();
    definition.expires = true;
    let slice = |expires| {
        let adapter::Mutation::Put { table, mut row } = expiring_put(ADAPTER_PLACE, b"k", expires) else { unreachable!() };
        row.valid_from = Some(adapter::Instant::At(0));
        row.valid_to = Some(adapter::Instant::At(100));
        adapter::Mutation::Put { table, row }
    };
    let first = submission(&cell, &writer, 1, vec![], vec![adapter::Mutation::Define(definition), slice(2_000)]);
    submit(&mut writer, epoch, first).await;
    cell.at(1_500);
    let replacement = submission(&cell, &writer, 2, vec![], vec![slice(4_000)]);
    submit(&mut writer, epoch, replacement).await;

    let log = cell.logs.observer(DATABASE);
    let observed = log.head().await.unwrap();
    let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed).await.unwrap() else { panic!("expected an open head"); };
    let index = RowDeadlineIndex::new(writer.options.row_deadline_store.as_ref().unwrap(), &writer.options.memory, log.db.cell.as_str(), Db(DATABASE));
    assert_eq!(index.next_automatic_expiry(roots).await.unwrap(), Some(4_000));
    cell.at(2_000);
    let cut = writer.head().cut();
    assert!(!writer.sweep_row_expiry_page().await.unwrap());
    assert_eq!(writer.head().cut(), cut);
}

#[tokio::test]
async fn row_expiry_sweep_pages_and_arms_the_earliest_remaining_place() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    cell.at(1_000);
    let mut definition = adapter_definition();
    definition.expires = true;
    let mut ops = vec![adapter::Mutation::Define(definition)];
    for id in 0..=adapter::SWEEP_PAGE_SIZE as u16 {
        ops.push(expiring_put(ADAPTER_PLACE, &id.to_be_bytes(), 2_000));
    }
    ops.extend([
        expiring_put(ADAPTER_PLACE, b"extended", 2_000),
        expiring_put(b"another", b"live", 5_000),
    ]);
    let write = submission(&cell, &writer, 1, vec![], ops);
    assert!(matches!(submit(&mut writer, epoch, write).await.adapter, Some(Evidence::Applied { .. })));
    cell.at(1_200);
    let extension = submission(&cell, &writer, 2, vec![], vec![expiring_put(ADAPTER_PLACE, b"extended", 3_250)]);
    assert!(matches!(submit(&mut writer, epoch, extension).await.adapter, Some(Evidence::Applied { .. })));
    let before = writer.head().cut();

    assert_eq!(writer.row_expiry_due(), Some(2_000));
    assert!(!writer.sweep_row_expiry_page().await.unwrap());
    assert_eq!(writer.head().cut(), before);

    cell.at(2_000);
    let mut remaining = Vec::new();
    for _ in 0..10 {
        if writer.row_expiry_due() == Some(3_250) { break; }
        if writer.sweep_row_expiry_page().await.unwrap() {
            remaining.push(stored_rows(&writer).await.len());
        }
    }
    assert_eq!(remaining, [3, 2]);
    assert_eq!(writer.row_expiry_due(), Some(3_250));
    let kept: BTreeSet<_> = stored_rows(&writer).await.into_iter().map(|(key, _)| key).collect();
    assert_eq!(kept, BTreeSet::from([adapter_key(b"extended"), rtdb_value::place::row_key(b"another", b"live")]));
    assert_eq!(stored_rows_at(&writer, before).await.len(), adapter::SWEEP_PAGE_SIZE + 3);
}

/// Each row has terms of its own, and four rows of them are more than a definition leaves for the counts. (Unrun.)
#[tokio::test(start_paused = true)]
async fn a_table_is_told_of_once_before_a_fork_of_it_refuses_writes() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;
    use rtdb_typed::model::{ColumnDef, ColumnType, IndexDef, IndexKind, Value as CellValue};

    const TERMS: usize = 30_000;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    let epoch = parent.writes().adapter_writer().await.unwrap().epoch;
    cell.at(1_000);
    let mut definition = adapter_definition();
    definition.columns.push(ColumnDef { name: "text".into(), ty: ColumnType::Utf8, nullable: true, backfill: None });
    definition.indexes.push(IndexDef {
        name: "text".into(),
        kind: IndexKind::Text { column: "text".into(), analyzer: Default::default(), filter_fields: Vec::new() },
    });
    let define = submission(&cell, &parent, 1, vec![], vec![adapter::Mutation::Define(definition)]);
    assert!(matches!(submit(&mut parent, epoch, define).await.adapter, Some(Evidence::Applied { .. })));
    let document = |id: u8| {
        let adapter::Mutation::Put { table, mut row } = put_unit(&[id], b"row", UNIT) else { unreachable!() };
        let text = (0..TERMS).map(|term| format!("t{:x}", usize::from(id) * TERMS + term)).collect::<Vec<_>>().join(" ");
        row.columns.insert("text".into(), adapter::Term::Value(CellValue::Utf8(text)));
        adapter::Mutation::Put { table, row }
    };
    for (id, told) in [(1, 0), (2, 0), (3, 0), (4, 1), (5, 1)] {
        let write = submission(&cell, &parent, 1 + id, vec![], vec![document(id)]);
        assert!(matches!(submit(&mut parent, epoch, write).await.adapter, Some(Evidence::Applied { .. })), "row {id}");
        assert_eq!(cell.incidents.count(crate::incidents::TEXT_COUNTS_OUTGROWN_TOTAL), told, "row {id}");
    }

    let (mut child, child_epoch) = forked_writer(&cell, &mut parent, CHILD, ForkFrom::Head).await;
    let write = submission(&cell, &child, 7, vec![], vec![document(6)]);
    let refused = child.writes().adapter_submit(child_epoch, PRINCIPAL, write, rtdb_value::labels::DecisionVisibility::unrestricted()).await
        .err().expect("the counts fit no record");
    assert_eq!(refused.code, rtdb_log::errors::RECORD_TOO_LARGE, "{refused}");
}

/// The counts that the fork would have to record with any write to the text table fit no record.
#[tokio::test(start_paused = true)]
async fn an_expired_row_whose_removal_fits_no_record_holds_up_no_other() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;
    use rtdb_typed::model::{ColumnDef, ColumnType, IndexDef, IndexKind, TableName, Value as CellValue};

    const TERMS: usize = 30_000;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    let epoch = parent.writes().adapter_writer().await.unwrap().epoch;
    cell.at(1_000);
    let mut plain = adapter_definition();
    plain.expires = true;
    let mut text = plain.clone();
    text.table = TableName::new(&plain.table.schema, "texts").unwrap();
    text.columns.push(ColumnDef { name: "text".into(), ty: ColumnType::Utf8, nullable: true, backfill: None });
    text.indexes.push(IndexDef {
        name: "text".into(),
        kind: IndexKind::Text { column: "text".into(), analyzer: Default::default(), filter_fields: Vec::new() },
    });
    let texts = text.table.clone();
    let define = submission(&cell, &parent, 1, vec![], vec![
        adapter::Mutation::Define(plain), adapter::Mutation::Define(text),
        expiring_put(ADAPTER_PLACE, b"before", 2_000), expiring_put(ADAPTER_PLACE, b"behind", 2_200),
    ]);
    assert!(matches!(submit(&mut parent, epoch, define).await.adapter, Some(Evidence::Applied { .. })));
    for id in 1..=5u8 {
        let adapter::Mutation::Put { mut row, .. } = put_value(&[id], b"row") else { unreachable!() };
        row.expires = (id == 1).then_some(adapter::Instant::At(2_100));
        let words = (0..TERMS).map(|term| format!("t{:x}", usize::from(id) * TERMS + term)).collect::<Vec<_>>().join(" ");
        row.columns.insert("text".into(), adapter::Term::Value(CellValue::Utf8(words)));
        let write = submission(&cell, &parent, 1 + id, vec![], vec![adapter::Mutation::Put { table: texts.clone(), row }]);
        assert!(matches!(submit(&mut parent, epoch, write).await.adapter, Some(Evidence::Applied { .. })), "row {id}");
    }

    let (mut child, _) = forked_writer(&cell, &mut parent, CHILD, ForkFrom::Head).await;
    cell.at(3_000);
    let mut steps = Vec::new();
    for _ in 0..5 {
        let wrote = child.sweep_row_expiry_page().await.unwrap();
        steps.push((wrote, cell.incidents.count(crate::incidents::ROW_EXPIRY_STUCK_TOTAL)));
    }
    assert_eq!(steps, [(true, 0), (false, 1), (true, 1), (false, 1), (false, 2)]);
    assert_eq!(child.row_expiry_due(), Some(2_100));
}

#[tokio::test(start_paused = true)]
async fn inherited_text_erase_replays_at_the_mask_entry_without_advancing_the_row_cut() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;
    use rtdb_typed::model::{ColumnDef, ColumnType, IndexDef, IndexKind, Value as CellValue};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    let epoch = parent.writes().adapter_writer().await.unwrap().epoch;
    cell.at(1_000);
    let mut definition = adapter_definition();
    definition.columns.push(ColumnDef { name: "text".into(), ty: ColumnType::Utf8, nullable: true, backfill: None });
    definition.indexes.push(IndexDef {
        name: "text".into(),
        kind: IndexKind::Text { column: "text".into(), analyzer: Default::default(), filter_fields: Vec::new() },
    });
    let document = |id: &[u8]| {
        let adapter::Mutation::Put { table, mut row } = put_unit(id, b"row", &unit_of(id)) else { unreachable!() };
        row.columns.insert("text".into(), adapter::Term::Value(CellValue::Utf8("fox".into())));
        adapter::Mutation::Put { table, row }
    };
    let write = submission(&cell, &parent, 1, vec![], vec![
        adapter::Mutation::Define(definition.clone()), document(b"gone"), document(b"kept"),
    ]);
    assert!(matches!(submit(&mut parent, epoch, write).await.adapter, Some(Evidence::Applied { .. })));
    let (mut child, child_epoch) = forked_writer(&cell, &mut parent, CHILD, ForkFrom::Head).await;
    cell.at(1_500);
    let seed = submission(&cell, &child, 2, vec![], vec![document(b"child-only")]);
    assert!(matches!(submit(&mut child, child_epoch, seed).await.adapter, Some(Evidence::Applied { .. })));
    assert_eq!(stored_rows(&child).await.len(), 3);
    let before = child.head();
    let generation = before.meta.table(&definition.table.table_ref()).unwrap().generation;
    let key = rtdb_typed::index_projection::section_key(&definition, "text", generation).unwrap();
    let documents = |head: &rtdb_fold_persisted::head::HeadState| head.meta.text_epochs(&key, ADAPTER_PLACE).unwrap()
        .statistics(head.cut().basis.version(), &[]).unwrap().1.documents;
    assert_eq!(documents(&before), 2);

    end_idle_hold(&child).await;
    cell.at(2_000);
    let erase = submission(&cell, &parent, 42, vec![], vec![erase_unit(&unit_of(b"gone"))]);
    assert!(matches!(submit(&mut parent, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    child.erasure_work().hold_family_closure().await.unwrap();
    let resolved = child.head().cut();
    assert!(child.apply_lineage_masks().await.unwrap());
    assert!(!child.apply_lineage_masks().await.unwrap());
    let reflected = child.head();
    assert_eq!(reflected.cut(), resolved);
    assert_eq!(documents(&reflected), 1);
    let reader = cell.reader(CHILD).await;
    assert_eq!(stored_rows(&reader).await.len(), 2);
    let replayed = reader.head();
    assert_eq!(replayed.cut(), resolved);
    assert_eq!(documents(&replayed), 1);
}

/// A build with another text analyzer writes a fork and records a mask that corrects the statistics it holds. This build
/// opens the same log. In the second log it counted the place under its own name, at the erase of rows that nothing had
/// counted, so the mask corrects numbers that it never saw.
#[tokio::test(start_paused = true)]
async fn a_lineage_mask_of_a_build_with_another_analyzer_replays_to_the_same_rows() {
    use rtdb_fold_persisted::{head::HeadState, persisted::history::ForkFrom};
    use rtdb_typed::model::{ColumnDef, ColumnType, IndexDef, IndexKind, Value as CellValue};

    let mut definition = adapter_definition();
    definition.columns.push(ColumnDef { name: "text".into(), ty: ColumnType::Utf8, nullable: true, backfill: None });
    definition.indexes.push(IndexDef {
        name: "text".into(),
        kind: IndexKind::Text { column: "text".into(), analyzer: Default::default(), filter_fields: Vec::new() },
    });
    let document = |id: &[u8]| {
        let adapter::Mutation::Put { table, mut row } = put_unit(id, b"row", &unit_of(id)) else { unreachable!() };
        row.columns.insert("text".into(), adapter::Term::Value(CellValue::Utf8("fox".into())));
        adapter::Mutation::Put { table, row }
    };
    let counted = |head: &HeadState| {
        let generation = head.meta.table(&definition.table.table_ref()).unwrap().generation;
        let key = rtdb_typed::index_projection::section_key(&definition, "text", generation).unwrap();
        (key.clone(), move |head: &HeadState| head.meta.text_epochs(&key, ADAPTER_PLACE)
            .map(|epochs| epochs.statistics(head.cut().basis.version(), &[]).unwrap().1.documents))
    };
    for (first, unseen) in [(document(b"child-only"), false), (erase_unit(&unit_of(b"kept")), true)] {
        let other_build = rtdb_index::projection::OtherBuild::enter();
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut parent = cell.writer(DATABASE, 1).await;
        let epoch = parent.writes().adapter_writer().await.unwrap().epoch;
        cell.at(1_000);
        let write = submission(&cell, &parent, 1, vec![], vec![
            adapter::Mutation::Define(definition.clone()), document(b"gone"), document(b"kept"), document(b"stays"),
        ]);
        assert!(matches!(submit(&mut parent, epoch, write).await.adapter, Some(Evidence::Applied { .. })));
        let (mut child, child_epoch) = forked_writer(&cell, &mut parent, CHILD, ForkFrom::Head).await;
        cell.at(1_500);
        let write = submission(&cell, &child, 2, vec![], vec![first]);
        assert!(matches!(submit(&mut child, child_epoch, write).await.adapter, Some(Evidence::Applied { .. })));
        end_idle_hold(&child).await;
        cell.at(2_000);
        let erase = submission(&cell, &parent, 42, vec![], vec![erase_unit(&unit_of(b"gone"))]);
        assert!(matches!(submit(&mut parent, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
        while child.apply_lineage_masks().await.unwrap() {}
        let written = child.head();
        let (other, by_other) = counted(&written);
        assert!(by_other(&written).is_some(), "the mask corrects a count that its build holds");
        let rows = stored_rows(&child).await;
        drop(other_build);

        let reader = cell.reader(CHILD).await;
        let replayed = reader.head();
        let (own, by_own) = counted(&replayed);
        assert_ne!(own, other);
        assert_eq!(replayed.cut(), written.cut());
        assert_eq!(stored_rows(&reader).await, rows);
        let ancestor = DATABASE.into_bytes();
        assert_eq!(replayed.meta.applied_erase_mask(ancestor), written.meta.applied_erase_mask(ancestor));
        assert_eq!(by_other(&replayed), if unseen { None } else { by_other(&written) });
        assert_eq!(by_own(&replayed), None, "this build's next writer counts the rows");
    }
}

#[tokio::test]
async fn row_expiry_sweep_preserves_the_text_epoch_inside_the_drift_box() {
    use rtdb_typed::model::{ColumnDef, ColumnType, IndexDef, IndexKind, Value as CellValue};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    cell.at(1_000);
    let mut definition = adapter_definition();
    definition.expires = true;
    definition.columns.push(ColumnDef { name: "text".into(), ty: ColumnType::Utf8, nullable: true, backfill: None });
    definition.indexes.push(IndexDef {
        name: "text".into(),
        kind: IndexKind::Text { column: "text".into(), analyzer: Default::default(), filter_fields: Vec::new() },
    });
    let document = |id: &[u8], expires: Option<i64>| {
        let adapter::Mutation::Put { table, mut row } = put_value(id, b"row") else { unreachable!() };
        row.columns.insert("text".into(), adapter::Term::Value(CellValue::Utf8("fox".into())));
        row.expires = expires.map(adapter::Instant::At);
        adapter::Mutation::Put { table, row }
    };
    let write = submission(&cell, &writer, 1, vec![], vec![
        adapter::Mutation::Define(definition.clone()), document(b"expire", Some(2_000)), document(b"keep", None),
    ]);
    assert!(matches!(submit(&mut writer, epoch, write).await.adapter, Some(Evidence::Applied { .. })));
    let before = writer.head();
    let generation = before.meta.table(&definition.table.table_ref()).unwrap().generation;
    let key = rtdb_typed::index_projection::section_key(&definition, "text", generation).unwrap();
    let at = before.cut().basis.version();
    let epochs = before.meta.text_epochs(&key, ADAPTER_PLACE).unwrap();
    let pinned = epochs.select(at, 1_000, Some([None]), &[], 1).unwrap().unwrap();
    assert_eq!(pinned.statistics.documents, 2);
    assert!(epochs.select(at, 2_000, Some([None]), &[], 1).unwrap().is_none());
    cell.at(2_000);
    let mut swept = false;
    for _ in 0..6 {
        if writer.sweep_row_expiry_page().await.unwrap() {
            swept = true;
            break;
        }
    }
    assert!(swept);
    let after = writer.head();
    let through = after.cut().basis.version();
    let epochs = after.meta.text_epochs(&key, ADAPTER_PLACE).unwrap();
    assert_eq!(epochs.first_change(&pinned.epochs, at, through), None);
    assert_eq!(epochs.select(through, 2_000, Some([None]), &[], 1).unwrap().unwrap().statistics.documents, 2);
}

#[tokio::test]
async fn a_v1_occupancy_file_requires_backfill_before_serving_a_census() {
    use crate::flush_cut::write_sections;
    use rtdb_fold_persisted::index::occupancy_sections_at;
    use rtdb_index::{occupancy, section::{Section, SectionKey}};
    use rtdb_maintenance::jobs::{JobBuilder, JobKind, JobReply};
    use rtdb_value::unit_digest::UnitDigest;
    use sha2::{Digest, Sha256};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let mut def = adapter_definition();
    def.valid_mode = (true).into();
    let adapter::Mutation::Put { table, mut row } = put_unit(b"prior", b"value", UNIT) else { unreachable!() };
    row.valid_from = Some(adapter::Instant::At(17));
    row.valid_to = Some(adapter::Instant::At(25));
    let initial = submission(&cell, &writer, 1, vec![], vec![adapter::Mutation::Define(def), adapter::Mutation::Put { table, row }]);
    let receipt = submit(&mut writer, epoch, initial).await;
    assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "{receipt:?}");

    let table = adapter_table().table_ref();
    let key = occupancy::key(table.clone());
    let old = SectionKey { identity: Sha256::digest(b"rtdb.index/place-occupancy/v1\0").into(), ..key.clone() };
    let head = writer.head();
    let mut entries = head.live().head_sections(&key).flat_map(|section| section.entries().cloned()).collect::<Vec<_>>();
    assert_eq!(entries.len(), 1);
    // V1 stored only the opaque unit digests in the posting payload.
    entries[0].payload = UnitDigest::of(UNIT).0.to_vec();
    let authority = writer.authority().unwrap();
    let upload = writer.flush_writer().begin_cut(authority, super::super::flush::Trigger::Park).await.unwrap().unwrap();
    let mut uploaded = upload.upload().await.unwrap();
    let publication = writer.flush_read().publications().unwrap().publication();
    let mut put = rtdb_fold_persisted::durable_roots::publication::InStore::default();
    let mut legacy = write_sections(vec![(old, Section::new(entries))], &publication.store, &publication.store.object_allocator().unwrap(), &mut put).await.unwrap();
    uploaded.keys.push(publication.keys);
    for (record, objects) in &mut uploaded.publications {
        let mut wire = record.wire().clone();
        for section in wire.outputs.iter_mut().flat_map(|file| &mut file.sections) {
            if section.identity.as_deref() == Some(key.identity.as_slice()) {
                *section = legacy.pop().unwrap();
                objects.join(put.clone());
            }
        }
        *record = rtdb_catalog::PublishRecord::try_from(wire).unwrap();
    }
    assert!(legacy.is_empty());
    writer.flush_writer().finish_cut(authority, uploaded).await.unwrap().unwrap();

    let read = async |owner: &WriterCore| {
        let head = owner.head().make_resident(std::slice::from_ref(&table)).await.unwrap();
        let storage = owner.buffers();
        occupancy_sections_at(head.snapshot(), &storage, &table, &occupancy::after(None),
            head.cut().basis.position(), storage.read_memory()).await
    };
    assert_eq!(read(&writer).await.unwrap_err().code, rtdb_index::errors::STAGED_INDEX_UNCOVERED);
    let root = writer.flush_read().job_root().unwrap();
    let requests = cell.jobs.section_requests(DATABASE, root).await.unwrap().complete().unwrap();
    let [backfill] = requests.as_slice() else { panic!("expected one missing occupancy section: {requests:?}") };
    assert!(matches!(&backfill.job, JobKind::Sections { key: requested, .. } if requested == &key));
    let built = cell.jobs.build(backfill, &tokio_util::sync::CancellationToken::new()).await.unwrap().unwrap();
    assert_eq!(writer.flush_writer().accept_job(backfill, JobReply::Built(built)).await.unwrap(), Some(rtdb_catalog::Decision::Applied));
    let reopened = cell.reader(DATABASE).await;
    let sections = read(&reopened).await.unwrap();
    let range = occupancy::after(None);
    let index = sections.read();
    let postings = index.scan(&range);
    let [posting] = postings.as_slice() else { panic!("expected one rebuilt posting") };
    assert_eq!(occupancy::valid_from(posting).unwrap(), 17);
    assert!(occupancy::closed(posting, |unit| unit == &UnitDigest::of(UNIT).0).unwrap());
    let places = occupancy::extents(&index, &range, 0).map(|extent| extent.unwrap().place).collect::<Vec<_>>();
    assert_eq!(places, [ADAPTER_PLACE.to_vec()]);
}

#[tokio::test]
async fn staged_text_projection_publishes_its_own_current_label_corpus() {
    use rtdb_catalog::Admission;
    use rtdb_fold_persisted::persisted::{ReadKey, prefetch};
    use rtdb_maintenance::jobs::{JobBuilder, JobReply};
    use rtdb_index::lifecycle::StageLease;
    use rtdb_typed::model::{ColumnDef, ColumnType, IndexDef, IndexKind, Value as CellValue};
    use rtdb_value::labels::Visibility;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    cell.at(1_000);
    let mut definition = adapter_definition();
    definition.columns.extend([
        ColumnDef { name: "text".into(), ty: ColumnType::Utf8, nullable: true, backfill: None },
        ColumnDef { name: "label".into(), ty: ColumnType::Binary, nullable: false, backfill: None },
    ]);
    let text_index = |filter_fields| IndexDef {
        name: "text".into(), kind: IndexKind::Text { column: "text".into(), analyzer: Default::default(), filter_fields },
    };
    definition.indexes.push(text_index(Vec::new()));
    let document = |id: &[u8], text: &str, label: u8| {
        let adapter::Mutation::Put { table, mut row } = put_value(id, b"row") else { unreachable!() };
        row.columns.insert("text".into(), adapter::Term::Value(CellValue::Utf8(text.into())));
        row.columns.insert("label".into(), adapter::Term::Value(CellValue::Binary(vec![label])));
        adapter::Mutation::Put { table, row }
    };
    let initial = submission(&cell, &writer, 1, vec![], vec![
        adapter::Mutation::DefineGoverned { def: definition.clone(), visibility: Visibility { column: "label".into() } },
        document(b"flip", "former", 1), document(b"keep", "fox", 1),
    ]);
    assert!(matches!(submit(&mut writer, epoch, initial).await.adapter, Some(Evidence::Applied { .. })));
    cell.at(2_000);
    let changed = submission(&cell, &writer, 2, vec![], vec![document(b"flip", "hidden", 2)]);
    assert!(matches!(submit(&mut writer, epoch, changed).await.adapter, Some(Evidence::Applied { .. })));
    cell.at(3_000);
    let mut replacement = definition.clone();
    replacement.indexes[0] = text_index(vec!["label".into()]);
    let stage = submission(&cell, &writer, 3, vec![], vec![adapter::Mutation::PrepareIndex {
        def: replacement.clone(),
        lease: StageLease { owner: b"writer-test".to_vec(), expires_at_micros: 10_000 },
    }]);
    assert!(matches!(submit(&mut writer, epoch, stage).await.adapter, Some(Evidence::Applied { .. })));
    let held = writer.head();
    let generation = held.meta.table(&definition.table.table_ref()).unwrap().generation;
    let old = rtdb_typed::index_projection::section_key(&definition, "text", generation).unwrap();
    let staged = rtdb_typed::index_projection::section_key(&replacement, "text", generation).unwrap();
    assert_ne!(old, staged);
    assert!(held.meta.text_epochs(&old, ADAPTER_PLACE).is_some());
    assert!(held.meta.text_epochs(&staged, ADAPTER_PLACE).is_none());
    cell.at(4_000);
    let hidden = submission(&cell, &writer, 4, vec![], vec![document(b"new", "owl", 2)]);
    assert!(matches!(submit(&mut writer, epoch, hidden).await.adapter, Some(Evidence::Applied { .. })));
    let held = writer.head();
    let snapshot = held.snapshot();
    let lineage = snapshot.lineage_keys();
    let allowed = [Some(lineage.text_statistics_label(&[1]))];
    let terms = [b"former".as_slice(), b"fox".as_slice()].map(|term| {
        lineage.text_statistics_term(&staged.identity, ADAPTER_PLACE, term)
    });
    let epochs = held.meta.text_epochs(&staged, ADAPTER_PLACE).unwrap();
    let before = epochs.select(held.cut().basis.version(), 4_000, Some(allowed), &terms, 1).unwrap().unwrap();
    assert_eq!(before.statistics.documents, 1);
    assert_eq!(before.rare, vec![rtdb_text_epochs::epochs::RareTerm::Exact; 2]);
    cell.at(5_000);
    let incomplete = submission(&cell, &writer, 5, vec![], vec![adapter::Mutation::Define(replacement.clone())]);
    assert!(matches!(submit(&mut writer, epoch, incomplete).await.adapter, Some(Evidence::Unrecorded(Refusal::IndexBuilding { .. }))));

    let authority = writer.authority().unwrap();
    writer.flush_writer().flush_as(authority, super::super::flush::Trigger::Park).await.unwrap().unwrap();
    let root = writer.flush_read().job_root().unwrap();
    let requests = cell.jobs.section_requests(DATABASE, root).await.unwrap().complete().unwrap();
    let [backfill] = requests.as_slice() else { panic!("expected one table's section backfill") };
    let cancellation = tokio_util::sync::CancellationToken::new();
    let built = cell.jobs.build(backfill, &cancellation).await.unwrap().unwrap();
    let applied = writer.flush_writer().accept_job(backfill, JobReply::Built(built)).await.unwrap();
    assert_eq!(applied, Some(rtdb_catalog::Decision::Applied));

    let head = writer.head();
    let cold = head.snapshot().clone().with_trie_catalog(Arc::default());
    let head = head.with_snapshot(cold);
    assert_eq!(head.unresident([&staged.table]), vec![staged.table.clone()]);
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let mut admission = Admission::read(&memory).unwrap();
    let keys = BTreeSet::from([ReadKey::Coverage {
        table: staged.table.clone(),
        identity: staged.identity,
        generation: staged.generation,
    }]);
    let reads = prefetch(&head, &writer.buffers(), &keys, head.cut(), &mut admission).await.unwrap();
    let coverage = reads.coverage(&staged.table, &staged.identity, staged.generation).unwrap();
    assert!(coverage.complete());
    assert!(coverage.held > 0);

    cell.at(6_000);
    let activate = submission(&cell, &writer, 6, vec![], vec![adapter::Mutation::Define(replacement)]);
    assert!(matches!(submit(&mut writer, epoch, activate).await.adapter, Some(Evidence::Applied { .. })));
    let held = writer.head();
    let epochs = held.meta.text_epochs(&staged, ADAPTER_PLACE).unwrap();
    let after = epochs.select(held.cut().basis.version(), 6_000, Some(allowed), &terms, 1).unwrap().unwrap();
    assert_eq!(after.statistics, before.statistics);
    assert_eq!(after.epochs, before.epochs);
}

/// The archive takes the ended version of a row of an indexed table out of the hot files, by the jobs a node runs. A read of
/// the index before that version ended still finds it, in the sections the archived run carries: nothing is derived again,
/// so an archive that lost a section refuses here.
#[tokio::test]
async fn an_index_finds_an_ended_version_that_the_archive_holds() {
    use rtdb_fold_persisted::index::{Repair, SectionDerivation, repaired_sections_at, section_missing};
    use rtdb_index::section::{Section, SectionKey};
    use rtdb_typed::{model::{IndexDef, IndexKind, Value as CellValue}, seek::ordered_prefix};

    struct Stored;

    impl SectionDerivation for Stored {
        fn derive(
            &self, key: &SectionKey, _: &[rtdb_format::event::StoredEvent],
            _: &std::collections::BTreeMap<rtdb_value::id::Iid, Vec<rtdb_format::event::StoredEvent>>,
        ) -> rtdb_value::error::Result<Section> {
            Err(section_missing(&key.table))
        }
    }

    const DAY: i64 = 86_400_000_000;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.set_history_window(Duration::from_secs(90 * 86_400)).await.unwrap();
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let mut definition = adapter_definition();
    definition.indexes.push(IndexDef { name: "by_value".into(), kind: IndexKind::Ordered { columns: vec!["value".into()] } });
    cell.at(10 * DAY);
    let first = submission(&cell, &writer, 1, vec![], vec![adapter::Mutation::Define(definition.clone()), put_value(b"row", b"old")]);
    assert!(matches!(submit(&mut writer, epoch, first).await.adapter, Some(Evidence::Applied { .. })));
    let before = writer.head().cut().basis.position();
    cell.at(11 * DAY);
    let second = submission(&cell, &writer, 2, vec![], vec![put_value(b"row", b"new")]);
    assert!(matches!(submit(&mut writer, epoch, second).await.adapter, Some(Evidence::Applied { .. })));
    writer.flush_writer().flush().await.unwrap().unwrap();
    cell.at(40 * DAY);
    let fresh = submission(&cell, &writer, 3, vec![], vec![put_value(b"other", b"new")]);
    assert!(matches!(submit(&mut writer, epoch, fresh).await.adapter, Some(Evidence::Applied { .. })));
    cell.at(40 * DAY + 120_000_000);
    writer.flush_writer().flush().await.unwrap().unwrap();

    let table = definition.table.table_ref();
    crate::pipeline::flush::publication_tests::archive_aged_runs_of(&cell, &mut writer, &table).await;
    let generation = writer.head().meta.table(&table).unwrap().generation;
    let key = rtdb_typed::index_projection::section_key(&definition, "by_value", generation).unwrap();
    let archive = writer.head().cold_archive(&table).cloned().expect("the ended version is archived");
    assert!(archive.manifests.iter().all(|manifest| manifest.sections.contains(&(key.identity, key.generation))), "each manifest records its runs' sections");

    let count = async |owner: &WriterCore, value: &[u8], cut: u64| {
        let head = owner.head().make_resident(std::slice::from_ref(&table)).await.unwrap();
        let storage = owner.buffers();
        let range = ordered_prefix(ADAPTER_PLACE, &[CellValue::Binary(value.to_vec())]).unwrap();
        let repair = Repair { memory: storage.read_memory(), derivation: &Stored };
        let sections = repaired_sections_at(head.snapshot(), &storage, &key, &range, cut, repair).await.unwrap();
        let index = sections.read();
        let found = index.scan(&range).len();
        found
    };
    let now = writer.head().cut().basis.position();
    for owner in [writer, cell.reader(DATABASE).await] {
        assert_eq!((count(&owner, b"old", before).await, count(&owner, b"new", before).await), (1, 0));
        assert_eq!((count(&owner, b"old", now).await, count(&owner, b"new", now).await), (0, 2));
    }
}

/// A writer stops after some of a flush group's records. At every such place a total counts each row once, whether the row
/// is live or in the file of its table. The next writer's flush writes no row and no batch time that a file has already, so the
/// totals stay right. (Unrun.)
#[tokio::test]
async fn a_total_counts_each_row_once_after_a_stop_inside_a_flush_group() {
    use rtdb_fold_core::temporal::time_map::batches_table;
    use rtdb_fold_persisted::index::{Repair, SectionDerivation, repaired_sections_at, section_missing};
    use rtdb_index::section::{Section, SectionKey};
    use rtdb_typed::{index_projection::{section_key, total_group_range}, model::{ColumnDef, ColumnType, IndexDef, IndexKind, Value as CellValue}};

    struct Stored;

    impl SectionDerivation for Stored {
        fn derive(
            &self, key: &SectionKey, _: &[rtdb_format::event::StoredEvent],
            _: &std::collections::BTreeMap<rtdb_value::id::Iid, Vec<rtdb_format::event::StoredEvent>>,
        ) -> rtdb_value::error::Result<Section> {
            Err(section_missing(&key.table))
        }
    }

    let mut definition = adapter_definition();
    definition.columns.push(ColumnDef { name: "amount".into(), ty: ColumnType::Int64, nullable: true, backfill: None });
    definition.indexes.push(IndexDef { name: "amounts".into(), kind: IndexKind::Total {
        group_by: vec![], sums: vec!["amount".into()], keeps_erased: false, overflow: Default::default(),
        on_expire: Default::default(), bound: None,
    } });
    let table = definition.table.table_ref();
    let row = |id: &[u8], amount: i64| {
        let adapter::Mutation::Put { table, mut row } = put_value(id, b"row") else { unreachable!() };
        row.columns.insert("amount".into(), adapter::Term::Value(CellValue::Int64(amount)));
        adapter::Mutation::Put { table, row }
    };
    let total = async |owner: &WriterCore| {
        let head = owner.head().make_resident(std::slice::from_ref(&table)).await.unwrap();
        let storage = owner.buffers();
        let key = section_key(&definition, "amounts", head.meta.table(&table).unwrap().generation).unwrap();
        let range = total_group_range(ADAPTER_PLACE, &[]).unwrap();
        let repair = Repair { memory: storage.read_memory(), derivation: &Stored };
        let cut = head.cut().basis.position();
        let sections = repaired_sections_at(head.snapshot(), &storage, &key, &range, cut, repair).await.unwrap();
        let found = sections.read().summary(&range, 1);
        (found.rows, found.sums)
    };
    let filed = async |owner: &WriterCore, table: &rtdb_value::id::TableRef| {
        let head = owner.head();
        let tries = head.catalog().tries(table).await.unwrap();
        tries.files().iter().map(|file| file.descriptor.summary.as_ref().unwrap().metadata.as_ref().unwrap().row_count.unwrap()).sum::<i64>()
    };

    let mut landed = 0;
    let mut undoubled = None;
    loop {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let first = submission(&cell, &writer, 1, vec![], vec![adapter::Mutation::Define(definition.clone()), row(b"a", 10), row(b"b", 20)]);
        assert!(matches!(submit(&mut writer, epoch, first).await.adapter, Some(Evidence::Applied { .. })));
        let before = total(&writer).await;
        assert_eq!(before.0, 2);
        let mut batches: BTreeSet<u64> = writer.head().live().batches().keys().copied().collect();
        let authority = writer.authority().unwrap();
        let upload = writer.flush_writer().begin_cut(authority, crate::pipeline::flush::Trigger::Park).await.unwrap().expect("live rows are due");
        let mut uploaded = upload.upload().await.unwrap();
        let group = uploaded.publications.len();
        assert!(group >= 3, "the batch times, the rows and the receipts");
        uploaded.publications.truncate(landed);
        writer.flush_writer().append_tables(authority, uploaded).await.unwrap().expect("the cut is still pending");
        assert_eq!(total(&writer).await, before, "after {landed} of {group} records");
        assert_eq!(total(&cell.reader(DATABASE).await).await, before, "a replay after {landed} of {group} records");
        drop(writer);

        let mut successor = cell.writer(DATABASE, 2).await;
        assert_eq!(total(&successor).await, before, "a successor after {landed} of {group} records");
        let epoch = successor.writes().adapter_writer().await.unwrap().epoch;
        let later = submission(&cell, &successor, 2, vec![], vec![row(b"c", 5)]);
        assert!(matches!(submit(&mut successor, epoch, later).await.adapter, Some(Evidence::Applied { .. })));
        let after = total(&successor).await;
        assert_eq!(after.0, 3);
        assert_eq!(&after, undoubled.get_or_insert_with(|| after.clone()), "the sum that a head has where no record landed");
        batches.extend(successor.head().live().batches().keys());
        while successor.flush_writer().flush().await.unwrap().is_some() {}
        assert_eq!(successor.head().live().row_count(), 0);
        for owner in [&successor, &cell.reader(DATABASE).await] {
            assert_eq!(total(owner).await, after, "in files alone, after {landed} of {group} records");
        }
        assert_eq!(filed(&successor, &table).await, 3, "the files hold each version once");
        assert_eq!(filed(&successor, &batches_table()).await, batches.len() as i64, "the files hold each batch time once");
        if landed == group { break; }
        landed += 1;
    }
}

/// An index that nothing maintained for a while is maintained again under the same identity: dropped and declared again, or
/// staged again after its lease ended. What was counted of its corpus stopped at the last write that maintained it. Kept,
/// it would miss the row written between, still count the text that row replaced, and refuse that row's next overwrite,
/// whose retraction names a source it never counted.
#[tokio::test]
async fn a_text_index_maintained_again_counts_the_rows_written_while_it_was_not() {
    use rtdb_index::lifecycle::StageLease;
    use rtdb_typed::model::{ColumnDef, ColumnType, IndexDef, IndexKind, Value as CellValue};

    let mut indexed = adapter_definition();
    indexed.columns.push(ColumnDef { name: "text".into(), ty: ColumnType::Utf8, nullable: true, backfill: None });
    let bare = indexed.clone();
    indexed.indexes.push(IndexDef {
        name: "text".into(),
        kind: IndexKind::Text { column: "text".into(), analyzer: Default::default(), filter_fields: Vec::new() },
    });
    let document = |id: &[u8], text: &str| {
        let adapter::Mutation::Put { table, mut row } = put_value(id, b"row") else { unreachable!() };
        row.columns.insert("text".into(), adapter::Term::Value(CellValue::Utf8(text.into())));
        adapter::Mutation::Put { table, row }
    };
    let prepare = |expires_at_micros| adapter::Mutation::PrepareIndex {
        def: indexed.clone(), lease: StageLease { owner: b"writer-test".to_vec(), expires_at_micros },
    };
    // Each case names the define that starts the corpus, and the define, if any, that ends it before the lease does.
    for (born, starts, ends) in [
        (indexed.clone(), None, Some(adapter::Mutation::Define(bare.clone()))),
        (bare.clone(), Some(prepare(4_000)), None),
    ] {
        for restages_with_a_row in [false, true] {
            let cell = Cell::new();
            cell.create(DATABASE).await;
            let mut writer = cell.writer(DATABASE, 1).await;
            let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
            let mut retry = 0;
            let mut apply = async |writer: &mut WriterCore, at: i64, ops: Vec<adapter::Mutation>| {
                cell.at(at);
                retry += 1;
                let write = submission(&cell, writer, retry, vec![], ops);
                let receipt = submit(writer, epoch, write).await;
                assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "{receipt:?}");
            };
            apply(&mut writer, 1_000, vec![adapter::Mutation::Define(born.clone())]).await;
            if let Some(starts) = &starts { apply(&mut writer, 2_000, vec![starts.clone()]).await; }
            apply(&mut writer, 3_000, vec![document(b"kept", "fox"), document(b"changed", "fox")]).await;
            let generation = writer.head().meta.table(&indexed.table.table_ref()).unwrap().generation;
            let key = rtdb_typed::index_projection::section_key(&indexed, "text", generation).unwrap();
            let documents = |head: &rtdb_fold_persisted::head::HeadState| head.meta.text_epochs(&key, ADAPTER_PLACE)
                .map(|epochs| epochs.statistics(head.cut().basis.version(), &[]).unwrap().1.documents);
            assert_eq!(documents(&writer.head()), Some(2));

            if let Some(ends) = &ends { apply(&mut writer, 4_000, vec![ends.clone()]).await; }
            apply(&mut writer, 5_000, vec![document(b"changed", "owl"), document(b"added", "owl")]).await;
            assert_eq!(documents(&writer.head()), Some(2), "nothing maintains the projection");
            if restages_with_a_row {
                apply(&mut writer, 6_000, vec![prepare(60_000), document(b"changed", "elk")]).await;
            } else {
                apply(&mut writer, 6_000, vec![prepare(60_000)]).await;
                assert_eq!(documents(&writer.head()), None, "the corpus of the earlier life is not carried into this one");
                apply(&mut writer, 7_000, vec![document(b"changed", "elk")]).await;
            }
            assert_eq!(documents(&writer.head()), Some(3));
            apply(&mut writer, 8_000, vec![document(b"changed", "yak")]).await;
            assert_eq!(documents(&writer.head()), Some(3));
            assert_eq!(documents(&cell.reader(DATABASE).await.head()), Some(3), "a replay seeds the same corpus");
        }
    }
}

#[tokio::test]
async fn row_expiry_sweep_advances_past_a_page_that_keeps_its_row() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    cell.at(1_000);
    let mut definition = adapter_definition();
    definition.valid_mode = (true).into();
    definition.expires = true;
    let slice = |from, to, expires| {
        let adapter::Mutation::Put { table, mut row } = expiring_put(b"a", b"partly-live", expires) else { unreachable!() };
        row.valid_from = Some(adapter::Instant::At(from));
        row.valid_to = Some(adapter::Instant::At(to));
        adapter::Mutation::Put { table, row }
    };
    let write = submission(&cell, &writer, 1, vec![], vec![
        adapter::Mutation::Define(definition),
        slice(0, 100, 2_000),
        expiring_put(b"z", b"expired", 2_000),
    ]);
    assert!(matches!(submit(&mut writer, epoch, write).await.adapter, Some(Evidence::Applied { .. })));
    let second = submission(&cell, &writer, 2, vec![], vec![slice(100, 200, 3_000)]);
    assert!(matches!(submit(&mut writer, epoch, second).await.adapter, Some(Evidence::Applied { .. })));

    cell.at(2_000);
    assert!(writer.sweep_row_expiry_page().await.unwrap());
    assert!(!writer.sweep_row_expiry_page().await.unwrap());
    assert_eq!(writer.row_expiry_due(), Some(3_000));
    let rows = stored_rows(&writer).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, rtdb_value::place::row_key(b"a", b"partly-live"));
}

#[tokio::test]
async fn row_expiry_sweep_does_not_repeat_a_validated_deadline_after_restart() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    cell.at(1_000);
    let mut definition = adapter_definition();
    definition.valid_mode = (true).into();
    definition.expires = true;
    let slice = |from, to, expires| {
        let adapter::Mutation::Put { table, mut row } = expiring_put(ADAPTER_PLACE, b"both", expires) else { unreachable!() };
        row.valid_from = Some(adapter::Instant::At(from));
        row.valid_to = Some(adapter::Instant::At(to));
        adapter::Mutation::Put { table, row }
    };
    let first = submission(&cell, &writer, 1, vec![], vec![adapter::Mutation::Define(definition), slice(0, 100, 2_000)]);
    submit(&mut writer, epoch, first).await;
    let second = submission(&cell, &writer, 2, vec![], vec![slice(100, 200, 3_000)]);
    submit(&mut writer, epoch, second).await;

    cell.at(2_000);
    let cut = writer.head().cut();
    assert!(!writer.sweep_row_expiry_page().await.unwrap());
    assert_eq!(writer.head().cut(), cut);
    assert_eq!(writer.row_expiry_due(), Some(3_000));
    writer.flush_writer().park().await.unwrap();

    let mut reopened = cell.writer(DATABASE, 2).await;
    assert_eq!(reopened.row_expiry_due(), Some(3_000));
    assert!(!reopened.sweep_row_expiry_page().await.unwrap());
    cell.at(3_000);
    assert!(reopened.sweep_row_expiry_page().await.unwrap());
    assert_eq!(reopened.row_expiry_due(), None);
}

/// The database is decided through its last write, however many sweeps and publications follow, on the writer that swept, on
/// the next one, which replays the sweep, and on one that opens a checkpoint cut after it.
#[tokio::test]
async fn a_row_expiry_sweep_decides_nothing_and_the_next_write_does() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    cell.at(1_000);
    let mut definition = adapter_definition();
    definition.expires = true;
    let first = submission(&cell, &writer, 1, vec![], vec![
        adapter::Mutation::Define(definition), expiring_put(ADAPTER_PLACE, b"soon", 2_000),
    ]);
    let written = Version(submit(&mut writer, epoch, first).await.basis.position());
    assert_eq!(writer.head().meta.decided_through(), Some(written));

    cell.at(2_000);
    assert!(writer.sweep_row_expiry_page().await.unwrap());
    assert!(writer.head().cut().basis.version() > written, "the sweep is a transaction of its own");
    assert_eq!(writer.head().meta.decided_through(), Some(written));
    drop(writer);
    let mut replayed = cell.writer(DATABASE, 2).await;
    assert_eq!(replayed.head().meta.decided_through(), Some(written), "replay reads the sweep from its record");
    replayed.flush_writer().flush().await.unwrap();
    assert_eq!(replayed.head().meta.decided_through(), Some(written), "a publication decides nothing");
    drop(replayed);
    let mut reopened = cell.writer(DATABASE, 3).await;
    assert_eq!(reopened.head().meta.decided_through(), Some(written), "the checkpoint keeps it");

    let epoch = reopened.writes().adapter_writer().await.unwrap().epoch;
    let removal = submission(&cell, &reopened, 2, vec![], vec![expiring_put(ADAPTER_PLACE, b"later", 9_000)]);
    let later = Version(submit(&mut reopened, epoch, removal).await.basis.position());
    assert_eq!(reopened.head().meta.decided_through(), Some(later));
}

/// Between the births of a split's children the parent sweeps its expired rows. The first child holds the closing cut past
/// the window, so the second can fork it, until the parent decides something after it.
#[tokio::test]
async fn a_linked_child_holds_the_closing_cut_until_the_parent_decides_again() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;
    use rtdb_log::restorable_floor::RestorableFloor;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.set_history_window(std::time::Duration::from_micros(1)).await.unwrap();
    let epoch = parent.writes().adapter_writer().await.unwrap().epoch;
    cell.at(1_000);
    let mut definition = adapter_definition();
    definition.expires = true;
    let closing = submission(&cell, &parent, 1, vec![], vec![
        adapter::Mutation::Define(definition), expiring_put(ADAPTER_PLACE, b"soon", 2_000), expiring_put(ADAPTER_PLACE, b"next", 3_000),
    ]);
    let closing = submit(&mut parent, epoch, closing).await.basis.position();
    parent.flush_writer().flush().await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    assert!(at >= closing);
    cell.child(DATABASE, at, root).await;

    let log = cell.logs.observer(DATABASE);
    for now in [2_000, 3_000] {
        cell.at(now);
        assert!(parent.sweep_row_expiry_page().await.unwrap());
        parent.flush_writer().flush().await.unwrap();
        let floor = RestorableFloor::from_head(&log.head().await.unwrap()).unwrap();
        assert!(floor.position <= at, "the child's birth cut holds the automatic floor: {floor:?}");
    }
    parent.forks().fork_root(SIBLING, ForkFrom::Position(closing)).await.unwrap();

    for (key, now) in [(2, 4_000), (3, 5_000)] {
        cell.at(now);
        let write = submission(&cell, &parent, key, vec![], vec![expiring_put(ADAPTER_PLACE, b"moved on", 90_000)]);
        submit(&mut parent, epoch, write).await;
        parent.flush_writer().flush().await.unwrap();
    }
    let through = parent.head().cut().system_time;
    assert_eq!(parent.history_lane(through, std::time::Duration::ZERO).await.unwrap(), None, "a parent that moved on keeps no history for its child");
}

#[tokio::test]
async fn row_expiry_sweep_seeds_a_fork_at_its_capped_prefix() {
    use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, persisted::history::ForkFrom, durable_roots::put_birth_root};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    let epoch = parent.writes().adapter_writer().await.unwrap().epoch;
    cell.at(1_000);
    let mut definition = adapter_definition();
    definition.expires = true;
    let first = submission(&cell, &parent, 1, vec![], vec![
        adapter::Mutation::Define(definition), expiring_put(ADAPTER_PLACE, b"inherited", 4_000),
    ]);
    let cap = submit(&mut parent, epoch, first).await.basis.position();
    cell.at(1_500);
    let later = submission(&cell, &parent, 2, vec![], vec![expiring_put(b"another", b"after-cut", 2_000)]);
    submit(&mut parent, epoch, later).await;
    let origin = parent.forks().fork_root(CHILD, ForkFrom::Position(cap)).await.unwrap();
    let birth = parent.forks().shared_birth(CHILD, &origin, DEFAULT_HISTORY_WINDOW, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
    put_birth_root(cell.store.as_ref(), CHILD, &birth, None).await.unwrap();
    cell.logs.observer(CHILD).adopt_fork(birth.root, birth.basis).await.unwrap();

    let mut child = cell.writer(CHILD, 1).await;
    assert_eq!(child.row_expiry_due(), Some(4_000));
    cell.at(2_000);
    assert!(!child.sweep_row_expiry_page().await.unwrap());
    cell.at(4_000);
    assert!(child.sweep_row_expiry_page().await.unwrap());
    assert_eq!(child.row_expiry_due(), None);
}

#[tokio::test]
async fn row_expiry_sweep_fires_on_an_idle_serving_writer() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    cell.at(1_000);
    let mut definition = adapter_definition();
    definition.expires = true;
    let write = submission(&cell, &writer, 1, vec![], vec![
        adapter::Mutation::Define(definition), expiring_put(ADAPTER_PLACE, b"row", 2_000),
    ]);
    assert!(matches!(submit(&mut writer, epoch, write).await.adapter, Some(Evidence::Applied { .. })));
    let due_position = rtdb_log::segment_log::next(writer.state().head).unwrap();
    let pipeline = crate::WriterHandle::new(writer);
    assert_eq!(pipeline.status().row_expiry_due, Some(2_000));
    let mut applied = pipeline.watch_applied();
    cell.at(2_000);
    tokio::time::timeout(std::time::Duration::from_secs(5), applied.wait_local_at_least(due_position))
        .await.unwrap().unwrap();
    assert!(pipeline.inspect(|writer| writer.head().cut().system_time.0).await >= 2_000);
}

/// The first expiring row arms one due before it is durable, and later rows find it. A due queue that does not answer refuses
/// no write.
#[tokio::test]
async fn the_first_expiring_row_arms_one_due_and_a_failed_arm_refuses_nothing() {
    use crate::due::{DueKey, DuePurpose, DueReporter, DueSet, ReportPosition};

    #[derive(Default)]
    struct Expiries { armed: std::sync::Mutex<Vec<i64>>, silent: bool }
    impl DueReporter for Expiries {
        fn report<'a>(&'a self, _: Uuid, _: ReportPosition, set: &'a DueSet) -> futures::future::BoxFuture<'a, Result<()>> {
            if let Some(DuePurpose::RowExpiry { at_micros }) = set.by_key().get(&DueKey::RowExpiry) {
                self.armed.lock().unwrap().push(*at_micros);
                if self.silent {
                    return Box::pin(async { Err(Anomaly::from_code(crate::errors::ROW_DEADLINE_TIMER, "The due queue does not answer")) });
                }
            }
            Box::pin(async { Ok(()) })
        }
        fn record_fired_row_deadline<'a>(&'a self, _: Uuid, _: &'a crate::due::RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn reconcile_row_deadlines<'a>(&'a self, _: Uuid, _: crate::due::HeadRead<'a, crate::due::HeldDeadlines>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn row_deadlines_ended<'a>(&'a self, _: Uuid, _: &'a [crate::due::RowDeadlineDue], _: crate::due::HeadRead<'a, std::collections::BTreeSet<Uuid>>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn clear_ended_row_deadlines<'a>(
            &'a self, _: &'a str, _: Uuid, _: Option<&'a rtdb_log::DatabaseLog>,
            _: rtdb_log::deadline::CopyBasis<&'a rtdb_row_deadlines::ErasedPlaces>, _: &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
        ) -> futures::future::BoxFuture<'a, Result<rtdb_log::deadline::ReviewedCopies>> {
            Box::pin(async { Ok(rtdb_log::deadline::ReviewedCopies { left: rtdb_log::deadline::EndedCopies::Cleared, damaged: Default::default() }) })
        }
    }

    for silent in [false, true] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let due = Arc::new(Expiries { silent, ..Expiries::default() });
        writer.options.due_reporter = Some(due.clone());
        cell.at(1_000);
        let mut definition = adapter_definition();
        definition.expires = true;
        let plain = submission(&cell, &writer, 1, vec![], vec![adapter::Mutation::Define(definition)]);
        assert!(matches!(submit(&mut writer, epoch, plain).await.adapter, Some(Evidence::Applied { .. })));
        assert!(due.armed.lock().unwrap().is_empty(), "a database without an expiring row arms nothing");
        for (key, id, expires) in [(2, b"one", 9_000), (3, b"two", 9_500), (4, b"six", 8_000)] {
            let write = submission(&cell, &writer, key, vec![], vec![expiring_put(ADAPTER_PLACE, id, expires)]);
            assert!(matches!(submit(&mut writer, epoch, write).await.adapter, Some(Evidence::Applied { .. })));
        }
        assert_eq!(*due.armed.lock().unwrap(), [9_000 + 3_600_000_000]);
        assert_eq!(writer.row_expiry_due(), Some(8_000));
        assert_eq!(writer.row_expiry.invitation().owed(8_000, 1_000), Some(8_000 + 3_600_000_000), "the seat's visit names the earlier one");
    }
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
fn recount_group(rows: &[(Vec<u8>, StructFields<Value>)], group: &rtdb_value::census::CensusGroup) -> Totals {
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
    adapter::Mutation::Delete { table: adapter_table(), place: family_place(name), id: name.to_vec(), units: Default::default() }
}

/// The census group `name` of the adapter rows `selector` admits.
fn adapter_group(name: &str, selector: rtdb_value::place::Selector) -> rtdb_value::census::CensusGroup {
    rtdb_value::census::CensusGroup { name: name.into(), table: adapter_table().table_ref(), selector }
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

/// The census counts only adapter rows in its groups exactly: its ungrouped totals also hold the typed table's
/// definition and index entries, which these tests do not recount.
#[tokio::test]
async fn census_fold_recounts_put_overwrite_delete_and_erase_before_and_after_parking() {
    use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, durable_roots::ColdImage};
    use rtdb_value::census::{CensusGroup, CensusRegister};

    let cell = Cell::new();
    let grouped = adapter_group("rows", family(b"d"));
    let register = CensusRegister::new(1, vec![grouped.clone()]).unwrap();
    let birth = ColdImage::empty_birth(DEFAULT_HISTORY_WINDOW, register, rtdb_history::lineage::DatabaseClass::Data, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
    cell.logs.bear(DATABASE, &birth).await.unwrap();
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = define_rows(&cell, &mut writer).await;
    async fn assert_recount(database: &WriterCore, grouped: &CensusGroup) {
        let rows = stored_rows(database).await;
        let head = database.head();
        let census = head.meta.census_aggregate();
        assert_eq!(census.groups().collect::<Vec<_>>(), vec![("rows", recount_group(&rows, grouped))]);
    }
    for (retry, actions) in [
        (1, vec![
            put_in_family(b"d/one", b"first", &[UNIT]), put_in_family(b"d/two", b"second", &[]),
            put_in_family(b"other", b"ungrouped", &[]),
        ]),
        (2, vec![put_in_family(b"d/one", b"overwritten", &[UNIT])]),
        (3, vec![delete_in_family(b"d/two")]),
        (4, vec![erase_unit(UNIT)]),
    ] {
        let tx = submission(&cell, &writer, retry, vec![], actions);
        let receipt = submit(&mut writer, epoch, tx).await;
        assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "{receipt:?}");
        assert_recount(&writer, &grouped).await;
    }
    let head = writer.head();
    assert_eq!(head.meta.census_aggregate().groups().collect::<Vec<_>>(), vec![("rows", Totals::default())],
        "every version of d/one carried the erased unit, and d/two was deleted");
    assert_eq!(adapter_rows(&writer).await, [(b"other".to_vec(), b"ungrouped".to_vec())]);
    writer.flush_writer().park().await.unwrap();
    assert_recount(&cell.reader(DATABASE).await, &grouped).await;
}

/// history.allium: a commit that drops a table and defines it again leaves no row of the earlier table in the census. (Unrun.)
#[tokio::test]
async fn a_table_dropped_and_defined_again_in_one_commit_starts_with_an_empty_census() {
    use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, durable_roots::ColdImage};
    use rtdb_value::census::CensusRegister;

    let cell = Cell::new();
    let register = CensusRegister::new(1, vec![adapter_group("rows", family(b"d"))]).unwrap();
    let birth = ColdImage::empty_birth(DEFAULT_HISTORY_WINDOW, register, rtdb_history::lineage::DatabaseClass::Data, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
    cell.logs.bear(DATABASE, &birth).await.unwrap();
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = define_rows(&cell, &mut writer).await;
    for (retry, ops, live) in [
        (1, vec![put_in_family(b"d/one", b"first", &[]), put_in_family(b"d/two", b"second", &[])], 2),
        (2, vec![drop_adapter_table(), define()], 0),
        (3, vec![put_in_family(b"d/one", b"again", &[])], 1),
    ] {
        let tx = submission(&cell, &writer, retry, vec![], ops);
        assert!(matches!(submit(&mut writer, epoch, tx).await.adapter, Some(Evidence::Applied { .. })));
        let head = writer.head();
        let (_, totals) = head.meta.census_aggregate().groups().next().unwrap();
        assert_eq!(totals.live_keys, live, "after submission {retry}");
    }
}

/// history.allium: InheritedCensusMaskBindsTheAppliedPredecessor. The log is written by the real path, over the census that a
/// build kept before a redefined table started empty: it counts the rows of the earlier table on. (Unrun.)
#[tokio::test(start_paused = true)]
async fn a_log_whose_mask_signs_the_census_of_an_earlier_build_opens_and_counts_the_present_table() {
    use rtdb_catalog::{Limits, UnpublishedBudget};
    use rtdb_fold_persisted::{census::table_id, persisted::{ReadKey, history::ForkFrom, prefetch}};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    cell.at(1_000);
    let (mut parent, parent_epoch) = writer_with_history(&cell).await;
    let rows = submission(&cell, &parent, 1, vec![], vec![put_unit(b"gone", b"row", UNIT), put_value(b"kept", b"row")]);
    assert!(matches!(submit(&mut parent, parent_epoch, rows).await.adapter, Some(Evidence::Applied { .. })));
    let (mut child, epoch) = forked_writer(&cell, &mut parent, CHILD, ForkFrom::Head).await;

    let table = adapter_table().table_ref();
    let counted = |head: &rtdb_fold_persisted::head::HeadState| {
        head.meta.census_fold().visible_rows_in(table_id(head.snapshot().lineage_keys(), &table), 0).count()
    };
    let before = child.head();
    let earlier = counted(&before);
    let range = ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() };
    let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: 16 << 20, l0_files_per_table: 64 }).unwrap().admit(0, 0).unwrap();
    let stored = prefetch(&before, &child.buffers, &[range].into(), before.cut(), &mut admission).await.unwrap();

    cell.at(2_000);
    let again = submission(&cell, &child, 2, vec![], vec![drop_adapter_table(), define()]);
    assert!(matches!(submit(&mut child, epoch, again).await.adapter, Some(Evidence::Applied { .. })));
    let head = child.head();
    assert_eq!(counted(&head), 0);
    let mut old = head.meta.census_fold().clone();
    let (id, definition) = (table_id(head.snapshot().lineage_keys(), &table), before.meta.table(&table));
    for (_, events) in stored.range(&table, &[], &[]).unwrap() {
        for event in events.iter().rev() {
            old.apply_event(&table, definition, id, head.cut().system_time, event.clone()).unwrap();
        }
    }
    child.seat.phase.ready_mut().unwrap().transactions.rebase(head.clone().with_census(old)).unwrap();
    assert_eq!(counted(&child.head()), earlier);

    cell.at(3_000);
    let row = submission(&cell, &child, 3, vec![], vec![put_value(b"new", b"row")]);
    assert!(matches!(submit(&mut child, epoch, row).await.adapter, Some(Evidence::Applied { .. })));
    end_idle_hold(&child).await;
    cell.at(4_000);
    let erase = submission(&cell, &parent, 4, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut parent, parent_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    assert!(child.apply_lineage_masks().await.unwrap());
    assert!(counted(&child.head()) > 1, "the signed census still counts a row of the earlier table");

    let reader = cell.reader(CHILD).await;
    assert_eq!(counted(&reader.head()), 1);
    assert_eq!(stored_rows(&reader).await.len(), 1);
}

#[tokio::test]
async fn census_counts_the_signed_bounded_add_value_through_park_and_reopen() {
    use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, durable_roots::ColdImage};
    use rtdb_value::census::{CensusCounter, CensusRegister};

    let cell = Cell::new();
    let register = CensusRegister::with_counters(1, Vec::new(), vec![CensusCounter {
        name: "balance".into(), table: adapter_table().table_ref(), key: adapter_key(b"account"), field: COUNTER_FIELD.into(),
    }]).unwrap();
    let birth = ColdImage::empty_birth(DEFAULT_HISTORY_WINDOW, register, rtdb_history::lineage::DatabaseClass::Data, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
    cell.logs.bear(DATABASE, &birth).await.unwrap();
    let mut writer = cell.writer(DATABASE, 1).await;
    cell.logs.set_time(1_000);
    let epoch = define_rows(&cell, &mut writer).await;
    let mut expected = 0i64;
    let mut moment = 0u128;
    for (retry, delta, keeper_ts) in [(1, -3, 10_000_i64), (2, 10, 25_000), (3, -1, 40_000)] {
        cell.logs.set_time(keeper_ts);
        let upper = keeper_ts + i64::try_from(logkeeper_contract::ClockBounds::DEFAULT.max_behind_us).unwrap();
        let marker = submission_with_current_clocks(&writer, retry + 10, vec![], vec![put_value(&[retry], b"clock")]);
        assert_eq!(submit(&mut writer, epoch, marker).await.system_time, Timestamp(upper));
        let request = submission_with_current_clocks(&writer, retry, vec![], vec![add(b"account", delta, -10, 10, Overflow::Refuse)]);
        let receipt = submit(&mut writer, epoch, request).await;
        let Some(Evidence::Applied { adds, .. }) = &receipt.adapter else { panic!("expected an applied receipt: {receipt:?}") };
        assert_eq!(adds.as_slice(), &[AddResult { mutation_ordinal: 0, effective_delta: delta }]);
        assert_eq!(receipt.system_time, Timestamp(upper + 1));
        expected += delta;
        moment = moment.wrapping_add((delta as u128).wrapping_mul(upper as u128));
        assert_eq!(counter_of(&writer, b"account").await, Some(expected), "the typed counter column holds the sum");
        let head = writer.head();
        assert_eq!(head.meta.census_fold().moment_time(), Timestamp(upper));
        let (name, counter) = head.meta.census_aggregate().counters().next().unwrap();
        assert_eq!((name, counter.value, counter.moment.value()), ("balance", expected, moment));
    }
    writer.flush_writer().park().await.unwrap();
    let reader = cell.reader(DATABASE).await;
    let head = reader.head();
    let (name, counter) = head.meta.census_aggregate().counters().next().unwrap();
    assert_eq!((name, counter.value, counter.moment.value()), ("balance", expected, moment));
}

#[tokio::test]
async fn census_moment_equals_brute_force_integral_over_scripted_history_with_restore_and_erase() {
    use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, durable_roots::ColdImage};
    use rtdb_value::census::{CensusCounter, CensusRegister};

    let cell = Cell::new();
    let register = CensusRegister::with_counters(
        1,
        vec![adapter_group("rows", family(b"d"))],
        vec![CensusCounter {
            name: "balance".into(), table: adapter_table().table_ref(), key: adapter_key(b"acct"), field: COUNTER_FIELD.into(),
        }],
    ).unwrap();
    let birth = ColdImage::empty_birth(DEFAULT_HISTORY_WINDOW, register, rtdb_history::lineage::DatabaseClass::Data, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
    cell.logs.bear(DATABASE, &birth).await.unwrap();
    let mut writer = cell.writer(DATABASE, 1).await;

    let snapshot_state = |writer: &WriterCore| {
        let head = writer.head();
        let aggregate = head.meta.census_aggregate();
        let rows = aggregate.groups().next().unwrap().1.values();
        let ungrouped = aggregate.ungrouped().values();
        let counter = aggregate.counters().next().unwrap().1.value;
        (rows, ungrouped, counter)
    };
    let mut history: Vec<(i64, [u64; 4], [u64; 4], i64)> = Vec::new();
    let mut push_state = |t: i64, writer: &WriterCore| {
        let (rows, ungrouped, counter) = snapshot_state(writer);
        history.push((t, rows, ungrouped, counter));
    };

    // The table's definition, and its index tables, enter the ungrouped totals from keeper time 5_000.
    cell.logs.set_time(5_000);
    let epoch = define_rows(&cell, &mut writer).await;
    push_state(5_000, &writer);

    let s1 = submission(&cell, &writer, 1, vec![], vec![
        put_in_family(b"d/one", b"alpha", &[UNIT]),
        put_in_family(b"u/one", b"beta", &[]),
        add(b"acct", 7, -100, 100, Overflow::Refuse),
    ]);
    cell.logs.set_time(10_000);
    let r1 = submit(&mut writer, epoch, s1).await;
    push_state(10_000, &writer);

    let s2 = submission(&cell, &writer, 2, vec![], vec![
        put_in_family(b"d/one", b"alpha-longer", &[]),
        put_in_family(b"d/two", b"gamma", &[]),
        add(b"acct", -4, -100, 100, Overflow::Refuse),
    ]);
    cell.logs.set_time(25_000);
    submit(&mut writer, epoch, s2).await;
    push_state(25_000, &writer);

    let s3 = submission(&cell, &writer, 3, vec![], vec![delete_in_family(b"u/one")]);
    cell.logs.set_time(40_000);
    submit(&mut writer, epoch, s3).await;
    push_state(40_000, &writer);

    cell.logs.set_time(60_000);
    writer.forks().restore_to(r1.system_time).await.unwrap();
    let head = writer.head();
    let marker_time = head.meta.restores().last().unwrap().marker_commit.unwrap().0;
    assert!(marker_time >= 60_000 && marker_time < 85_000);
    push_state(marker_time, &writer);

    // Erase the unit d/one's restored version carries at keeper time 85_000: continuous across erase.
    let s4 = submission(&cell, &writer, 4, vec![], vec![erase_unit(UNIT)]);
    cell.logs.set_time(85_000);
    let erased = submit(&mut writer, epoch, s4).await;
    assert!(matches!(erased.adapter, Some(Evidence::Applied { .. })), "{erased:?}");
    push_state(85_000, &writer);

    let t_end = 100_000_i64;
    let mut brute_rows = [0u128; 4];
    let mut brute_ungrouped = [0u128; 4];
    let mut brute_counter = 0i128;
    for window in history.windows(2) {
        let dt = (window[1].0 - window[0].0) as u128;
        for i in 0..4 {
            brute_rows[i] = brute_rows[i].wrapping_add(u128::from(window[0].1[i]).wrapping_mul(dt));
            brute_ungrouped[i] = brute_ungrouped[i].wrapping_add(u128::from(window[0].2[i]).wrapping_mul(dt));
        }
        brute_counter += i128::from(window[0].3) * i128::from(window[1].0 - window[0].0);
    }
    let last = history.last().unwrap();
    let tail_dt = (t_end - last.0) as u128;
    for i in 0..4 {
        brute_rows[i] = brute_rows[i].wrapping_add(u128::from(last.1[i]).wrapping_mul(tail_dt));
        brute_ungrouped[i] = brute_ungrouped[i].wrapping_add(u128::from(last.2[i]).wrapping_mul(tail_dt));
    }
    brute_counter += i128::from(last.3) * i128::from(t_end - last.0);

    writer.flush_writer().park().await.unwrap();
    let reader = cell.reader(DATABASE).await;
    let head = reader.head();
    let aggregate = head.meta.census_aggregate();
    let rows_group = aggregate.group_moments().next().unwrap().1;
    let ungrouped = aggregate.ungrouped_moments();
    let counter = aggregate.counters().next().unwrap().1;
    let t = t_end as u128;
    for i in 0..4 {
        assert_eq!(u128::from(rows_group.totals.values()[i]).wrapping_mul(t).wrapping_sub(rows_group.moments[i].value()), brute_rows[i]);
        assert_eq!(u128::from(ungrouped.totals.values()[i]).wrapping_mul(t).wrapping_sub(ungrouped.moments[i].value()), brute_ungrouped[i]);
    }
    assert_eq!((counter.value as u128).wrapping_mul(t).wrapping_sub(counter.moment.value()), brute_counter as u128);
}

/// The register's fence is read once, when a writer opens, and holds for every batch of that writer.
#[tokio::test]
async fn a_writer_reads_the_census_fence_when_it_opens_and_never_again() {
    use std::sync::atomic::{AtomicI64, AtomicUsize};
    use rtdb_store::register::{Cell as DirectoryCell, Db};

    #[derive(Default)]
    struct Fence { at: AtomicI64, reads: AtomicUsize }

    #[async_trait::async_trait]
    impl crate::CensusFenceReader for Fence {
        async fn read(&self, cell: &DirectoryCell, db: Db) -> Result<Option<i64>> {
            assert_eq!((cell.as_str(), db), ("cell", Db(DATABASE)));
            self.reads.fetch_add(1, Ordering::SeqCst);
            Ok(Some(self.at.load(Ordering::SeqCst)))
        }
    }

    let cell = Cell::new();
    let fence = Arc::new(Fence::default());
    let shared_logs = cell.logs.with_storage(cell.storage.reattached(|ports| ports.census_fence_reader = Some(Arc::clone(&fence) as Arc<dyn crate::CensusFenceReader>)));
    shared_logs.create(DATABASE).await.unwrap();
    shared_logs.set_time(10_000);
    fence.at.store(75_000, Ordering::SeqCst);
    let mut writer = shared_logs.writer(DATABASE, 1).await.unwrap();
    writer.apply_transaction(&put(1, 1, "first")).await.unwrap();
    assert_eq!(writer.head().meta.census_fold().moment_time(), Timestamp(75_000));
    writer.apply_transaction(&put(2, 2, "second")).await.unwrap();
    assert!(writer.head().meta.census_fold().moment_time() >= Timestamp(75_000));
    assert_eq!(fence.reads.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn no_writer_opens_over_a_census_fence_that_it_cannot_read() {
    use rtdb_store::register::{Cell as DirectoryCell, Db};

    struct Unavailable;

    #[async_trait::async_trait]
    impl crate::CensusFenceReader for Unavailable {
        async fn read(&self, _: &DirectoryCell, _: Db) -> Result<Option<i64>> {
            Err(Anomaly::from_code(rtdb_value::errors::FOLLOWER_UNAVAILABLE, "The register does not answer"))
        }
    }

    let cell = Cell::new();
    let shared_logs = cell.logs.with_storage(cell.storage.reattached(|ports| ports.census_fence_reader = Some(Arc::new(Unavailable))));
    shared_logs.create(DATABASE).await.unwrap();
    let refused = shared_logs.writer(DATABASE, 1).await.err().expect("the fence is unknown");
    assert_eq!(refused.code, rtdb_value::errors::FOLLOWER_UNAVAILABLE);
}

#[tokio::test]
async fn back_to_back_batches_at_constant_keeper_time_advance_system_time_without_regressing_moments() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;

    let first = writer.apply_transaction(&put(1, 1, "first")).await.unwrap();
    let second = writer.apply_transaction(&put(2, 2, "second")).await.unwrap();
    assert_eq!(first.system_time, Timestamp(11));
    assert_eq!(second.system_time, Timestamp(12));
    assert_eq!(writer.head().meta.census_fold().moment_time(), Timestamp(10));
    assert_eq!(writer.head().meta.census_fold().time(), Timestamp(12));

    cell.time.store(5_000, Ordering::SeqCst);
    let third = writer.apply_transaction(&put(3, 3, "ahead")).await.unwrap();
    assert_eq!(third.system_time, Timestamp(13));
    assert_eq!(writer.head().meta.census_fold().moment_time(), Timestamp(10));

    let reader = cell.reader(DATABASE).await;
    assert_eq!(reader.head().meta.census_fold().moment_time(), Timestamp(10));
    assert_eq!(reader.head().meta.census_fold().time(), Timestamp(13));
}

#[tokio::test]
async fn fresh_epochs_use_the_staged_catalog_and_never_a_departed_writers_prefix() {
    use rtdb_tx::adapter::{EpochExpectation, EpochMismatch, FreshPremises};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let catalog = writer.head().meta.index().structural_epochs().catalog;
    let expected = EpochExpectation::new(Some(catalog), None, vec![]).unwrap();
    let premises = FreshPremises { generation: None, epochs: Some(&expected) };
    let declaration = submission(&cell, &writer, 1, vec![], vec![define()]);
    let next = GuardedWrite::adapter(PRINCIPAL, submission(&cell, &writer, 2, vec![], vec![put_value(b"k", b"v")]));
    let first = stage_local(&mut writer, GuardedWrite::adapter(PRINCIPAL, declaration)).await;
    assert_eq!(writer.head().meta.index().structural_epochs().catalog, catalog);
    let claims = rtdb_unit_store::crypt::tokens::VerifiedClaims::default();
    let error = writer.writes().decide_one(&next, TransactionOrder::Bound { epoch }, &claims, None, premises)
        .await.err().unwrap();
    assert_eq!(EpochMismatch::of_anomaly(&error).unwrap().observed.catalog, catalog + 1);
    let authority = writer.authority().unwrap();
    writer.writes().commit_one(authority, first).await.unwrap();
    let error = writer.writes().decide_one(&next, TransactionOrder::Bound { epoch: epoch + 1 }, &claims, None, premises)
        .await.err().unwrap();
    assert!(error.prior_use_unknown());
    assert!(EpochMismatch::of_anomaly(&error).is_none());
    writer.writes().withdraw_writer();
    assert!(writer.require_fresh_premises(premises).unwrap_err().prior_use_unknown());
}

#[tokio::test]
async fn pipelined_decision_clamps_commit_time_to_speculative_head_after_keeper_clock_regression() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    cell.logs.set_time(50_000);
    let mut writer = cell.writer(DATABASE, 1).await;
    let claims = rtdb_unit_store::crypt::tokens::verify_claims_in(
        writer.options.database, writer.tokens.as_ref(), std::iter::empty(), None,
    ).await;

    // Stage the first batch in flight at keeper time 50_000 without acknowledging it yet.
    let first_req = put(1, 1, "staged-one");
    let crate::pipeline::writer::Planned::Append(first) = writer.writes().decide_one(&first_req, TransactionOrder::Local, &claims, None, rtdb_tx::adapter::FreshPremises::NONE).await.unwrap()
        else { panic!("expected append plan") };
    assert_eq!(writer.head().meta.census_fold().moment_time(), Timestamp::MIN);

    // A keeper that lost its media witnesses 20_000 while the first batch is still in flight; the second staged batch
    // must clamp to 50_000.
    cell.logs.replace_keeper(logkeeper_contract::KeeperId(1), 20_000);
    let second_req = put(2, 2, "staged-two");
    let crate::pipeline::writer::Planned::Append(second) = writer.writes().decide_one(&second_req, TransactionOrder::Local, &claims, None, rtdb_tx::adapter::FreshPremises::NONE).await.unwrap()
        else { panic!("expected append plan") };
    let writer_epoch = writer.authority().unwrap();
    writer.writes().commit_group(writer_epoch, vec![first, second]).await.unwrap();
    assert_eq!(writer.head().meta.census_fold().moment_time(), Timestamp(50_000));
}

#[tokio::test]
async fn census_register_edit_recounts_the_same_rows_under_the_new_selectors() {
    use rtdb_value::census::CensusRegister;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = define_rows(&cell, &mut writer).await;
    let tx = submission(&cell, &writer, 1, vec![], vec![put_in_family(b"d/one", b"first", &[]), put_in_family(b"other", b"second", &[])]);
    submit(&mut writer, epoch, tx).await;
    let head_before = writer.head();
    let previous = head_before.meta.census_register().clone();
    let grouped = adapter_group("rows", family(b"d"));
    let edited = CensusRegister::new(previous.version() + 1, vec![grouped.clone()]).unwrap();
    let rows = stored_rows(&writer).await;
    let ungrouped_before = head_before.meta.census_aggregate().ungrouped();
    writer.edit_census_register(edited.clone()).await.unwrap();
    writer.edit_census_register(edited.clone()).await.unwrap();
    assert!(writer.edit_census_register(previous.clone()).await.is_err());
    assert_eq!(head_before.meta.census_register(), &previous);
    let head_after = writer.head();
    let census = head_after.meta.census_aggregate();
    assert_eq!(census.register(), &edited);
    let start = head_after.meta.census_fold().moment_time().0 as u128;
    for (_, group) in census.group_moments().chain(std::iter::once(("", census.ungrouped_moments()))) {
        for (value, moment) in group.totals.values().into_iter().zip(group.moments) {
            assert_eq!(moment.value(), u128::from(value).wrapping_mul(start));
        }
    }
    let rows_group = recount_group(&rows, &grouped);
    assert_eq!(census.groups().collect::<Vec<_>>(), vec![("rows", rows_group)]);
    let regrouped: [u64; 4] = std::array::from_fn(|i| census.ungrouped().values()[i] + rows_group.values()[i]);
    assert_eq!(regrouped, ungrouped_before.values(), "the edit moves exactly the rows of family d out of the ungrouped totals");
    writer.flush_writer().park().await.unwrap();
    assert_eq!(cell.reader(DATABASE).await.head().meta.census_aggregate(), census);
}

fn assert_filtered_genesis(
    log: &rtdb_log::segment_log::SegmentLog, at: logkeeper_contract::Lsn, opened: &[u8],
    fork: &rtdb_fold_persisted::durable_roots::ForkRoot, filter: rtdb_history::fork_filter::ForkFilter,
) {
    use rtdb_value::schema::Schema;
    use rtdb_history::{Entry, lineage::{ForkCatalog, ForkFilterOpening}};
    use rtdb_tx::log_entry::RecordLog;

    let entry = log.decode(at, opened).unwrap();
    assert_eq!(entry.record, rtdb_format::log_record::ContinuingRecord::Beacon);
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

#[tokio::test]
async fn a_filtered_fork_re_roots_and_keeps_its_cut_rows_through_parent_collection_and_child_wake() {
    use rtdb_value::coord::TimedCut as Cut;
    use rtdb_fold_persisted::meta::{DEFAULT_HISTORY_WINDOW};
    use rtdb_fold_persisted::persisted::history::ForkFrom;
    use rtdb_fold_persisted::durable_roots::{ColdImage, ColdRoot, put_birth_root};
    use rtdb_value::census::CensusRegister;
    use rtdb_tx::log_entry::RecordLog;
    use rtdb_history::fork_filter::ForkFilter;

    let cell = Cell::new();
    let left = adapter_group("left", places(&[&family_place(b"left/a")]));
    let right = adapter_group("right", family(b"right"));
    let register = CensusRegister::new(1, vec![left.clone(), right.clone()]).unwrap();
    let parent_birth = ColdImage::empty_birth(DEFAULT_HISTORY_WINDOW, register.clone(), rtdb_history::lineage::DatabaseClass::Data, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
    cell.logs.bear(DATABASE, &parent_birth).await.unwrap();
    let (mut parent, epoch) = writer_with_history(&cell).await;
    assert_eq!(parent.head().meta.census_register(), &register);
    let initial = submission(&cell, &parent, 1, vec![], vec![
        put_in_family(b"left/a", b"at cut", &[]), put_in_family(b"left/free", b"ungrouped", &[]),
        put_in_family(b"right/a", b"sibling", &[]),
    ]);
    let receipt = submit(&mut parent, epoch, initial).await;
    let cut = Cut { basis: receipt.basis, system_time: receipt.system_time };
    let later = submission(&cell, &parent, 2, vec![], vec![put_in_family(b"left/a", b"later", &[]), put_in_family(b"left/b", b"after cut", &[])]);
    submit(&mut parent, epoch, later).await;
    let parked = parent.seat_lifecycle().park_cold().await.unwrap();
    let head = parent.seat_lifecycle().seal_parked(parked).await.unwrap();

    let mut parked = cell.storage.recorded_reader_state_at_head(cell.logs.observer(DATABASE), head).await.unwrap();
    let origin = parked.forks().cold_fork_point(CHILD, ForkFrom::Position(cut.basis.position())).await.unwrap();
    let range = ForkFilter::new(vec![adapter_entry(family(b"left"), None)]).unwrap();
    let birth = parked.forks().filtered_birth(CHILD, &origin, DEFAULT_HISTORY_WINDOW, &range, cut, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
    let ColdRoot::Fork(fork) = birth.decode().unwrap() else { panic!("expected a fork birth"); };
    assert_eq!(fork.catalog_owner(), CHILD);
    let claims = rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref()).claims(CHILD).await.unwrap();
    assert!(!claims.is_empty());
    assert!(claims.values().flatten().all(|claim| matches!(
        claim.claimant, rtdb_unit_store::publication::claims::Claimant::WriterEpoch { epoch: rtdb_value::coord::WriterEpoch(0), projected: rtdb_value::coord::Version(0), .. }
    )));
    assert_eq!(fork.depth, 0);
    assert_eq!(birth.depth().unwrap(), 0);
    let parent_files = table_files(parked.head().catalog(), &adapter_table().table_ref()).await;
    assert!(!parent_files.is_empty());
    put_birth_root(cell.store.as_ref(), CHILD, &birth, None).await.unwrap();
    cell.logs.observer(CHILD).adopt_fork(birth.root, birth.basis).await.unwrap();
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).close_fork_edge(&cell.logs.observer(DATABASE), CHILD).await.unwrap();

    let expected = vec![
        (b"left/a".to_vec(), b"at cut".to_vec()),
        (b"left/free".to_vec(), b"ungrouped".to_vec()),
    ];
    let cold_child = cell.reader(CHILD).await;
    assert_eq!(adapter_rows(&cold_child).await, expected);
    let rows = stored_rows(&cold_child).await;
    let cold_head = cold_child.head();
    assert_eq!(cold_head.meta.census_register(), &register);
    assert_eq!(cold_head.meta.fork_depth(), 0);
    assert_eq!(cold_head.meta.fork_edge(), None);
    let census = cold_head.meta.filtered_birth_census().unwrap();
    let recorded = rtdb_fold_persisted::persisted::surviving_data_time(&cold_head, &cold_child.buffers, cut.basis.version()).await.unwrap();
    // No filtered birth ever lost a batch time: its parent's root has them all in files, and nothing is live beside it.
    assert_eq!(recorded, Some(cut.system_time), "the filter selects rows, and every batch time through the cut is kept");
    assert_eq!(cold_head.meta.census_fold().moment_time(), origin.birth_time);
    let time = origin.birth_time.0 as u128;
    for (_, group) in census.aggregate.group_moments().chain(std::iter::once(("", census.aggregate.ungrouped_moments()))) {
        for (value, moment) in group.totals.values().into_iter().zip(group.moments) {
            assert_eq!(moment.value(), u128::from(value).wrapping_mul(time));
        }
    }
    assert_eq!((census.position, census.time), (cut.basis.position(), cut.system_time));
    let free = adapter_group("free", places(&[&family_place(b"left/free")]));
    assert_eq!(census.aggregate.groups().collect::<Vec<_>>(), vec![
        ("left", recount_group(&rows, &left)), ("right", recount_group(&rows, &right)),
    ]);
    let registry = stored_table_rows_at(&cold_child, rtdb_tx::typed::cells::definitions(), cold_head.cut()).await;
    let [(_, definition)] = registry.as_slice() else { panic!("the selected table has one definition") };
    assert_eq!(rtdb_tx::typed::cells::decode_definition(definition).unwrap().def.table, adapter_table());
    assert_eq!(census.aggregate.ungrouped(), recount(
        rows.iter().filter(|(key, _)| free.admits(&adapter_table().table_ref(), key)).chain(registry.iter()).chain(&all_index_entries(&cold_child).await),
    ), "the filtered image counts its ungrouped rows, their index entries and the selected definition");
    assert_eq!(cold_head.meta.census_aggregate(), &census.aggregate);
    let child_files = table_files(cold_child.head().catalog(), &adapter_table().table_ref()).await;
    assert!(!child_files.is_empty());
    assert!(child_files.iter().all(|file| !parent_files.contains(file)));
    assert!(present(&cell, &parent_files).await);

    Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(DATABASE), cell.end(DATABASE).await).await.unwrap();
    collect_all(&cell).await;
    for file in parent_files {
        assert!(matches!(cell.raw(&file).await, Err(rtdb_blob::error::Error::MissingObject(_))));
    }
    assert!(present(&cell, &child_files).await);
    let writer = cell.writer(CHILD, 1).await;
    assert_eq!(adapter_rows(&writer).await, expected);
    assert_eq!(writer.head().meta.census_register(), &register);
    assert_eq!(writer.head().meta.fork_depth(), 0);
    let seat = writer.db_log.seat().unwrap();
    let segment = seat.segment();
    let at = segment.genesis.base;
    assert_eq!(at.0, fork.at + 1);
    let exact = writer.write_view().exact_seal(at.0).await.unwrap();
    let seal = seals_exactly(exact, at.0);
    assert_eq!(seal.previous_last.0 + 1, at.0);
    assert_eq!(seal.last, at);
    let page = seat.log.segments().read(&segment, at, 1).await.unwrap();
    assert_eq!((page.from, page.records.len()), (at, 1));
    let opened = writer.db_log.open_frame(&page, at, &segment).await.unwrap().unwrap();
    assert_filtered_genesis(&writer.db_log, at, &opened, &fork, range);
    assert_eq!(adapter_rows(&cell.reader(CHILD).await).await, expected);
}

/// The entries that `database`'s head reads in the index tables of the adapter table.
async fn index_entries(database: &WriterCore, index: rtdb_typed::seek::Index) -> Vec<(Vec<u8>, StructFields<Value>)> {
    stored_table_rows_at(database, index.of(&adapter_table()), database.head().cut()).await
}

async fn all_index_entries(database: &WriterCore) -> Vec<(Vec<u8>, StructFields<Value>)> {
    let mut entries = Vec::new();
    for index in rtdb_typed::seek::Index::ALL { entries.extend(index_entries(database, index).await); }
    entries
}

/// Opens a writer over [`CHILD`], born of the parked parent with what `filter` selects at `cut`.
async fn filtered_child(cell: &Cell, cut: rtdb_value::coord::TimedCut, filter: &rtdb_history::fork_filter::ForkFilter) -> WriterCore {
    split_child(cell, CHILD, cut, filter).await
}

/// Opens a writer over `child`, born of the parked parent with what `filter` selects at `cut`.
async fn split_child(
    cell: &Cell, child: Uuid, cut: rtdb_value::coord::TimedCut, filter: &rtdb_history::fork_filter::ForkFilter,
) -> WriterCore {
    use rtdb_fold_persisted::{durable_roots::put_birth_root, meta::DEFAULT_HISTORY_WINDOW, persisted::history::ForkFrom};
    use rtdb_history::lineage::{Audience, AudienceSalt, BirthStatement};

    let mut parked = cell.storage.reader_state(DATABASE).await.unwrap();
    parked.forks().load_newest_root().await.unwrap();
    let origin = parked.forks().cold_fork_point(child, ForkFrom::Position(cut.basis.position())).await.unwrap();
    let terms = BirthStatement::new([0x5a; 32]).unwrap().over(Audience::Closed, AudienceSalt::new([0x5c; 32]));
    let birth = parked.forks().filtered_birth(child, &origin, DEFAULT_HISTORY_WINDOW, filter, cut, None, terms).await.unwrap();
    put_birth_root(cell.store.as_ref(), child, &birth, None).await.unwrap();
    cell.logs.observer(child).adopt_fork(birth.root, birth.basis).await.unwrap();
    cell.writer(child, 1).await
}

/// Unrun. The parent holds rows of both halves in one place, in one file, and one unit has a row in each half. Each child
/// scans, counts, exports and erases its own rows alone, though no reader of it filters.
#[tokio::test]
async fn each_child_of_a_split_scans_counts_exports_and_erases_only_its_own_rows() {
    use rtdb_history::fork_filter::ForkFilter;
    use rtdb_value::coord::TimedCut;

    const UPPER: Uuid = Uuid::from_u128(0x323456789abcdef0123456789abcdef0);
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut parent, epoch) = writer_with_history(&cell).await;
    let written = submission(&cell, &parent, 1, vec![], vec![
        put_value(b"a/kept", b"low"), adapter_put(b"b/subject", b"low", &[UNIT]),
        put_value(b"x/kept", b"high"), adapter_put(b"y/subject", b"high", &[UNIT]),
    ]);
    let written = submit(&mut parent, epoch, written).await;
    parent.flush_writer().park().await.unwrap();
    let table = adapter_table().table_ref();
    let parents = table_files(parent.head().catalog(), &table).await;
    assert!(!parents.is_empty());

    let cut = TimedCut { basis: written.basis, system_time: written.system_time };
    let half = |start: &[u8], end: Option<&[u8]>| {
        ForkFilter::new(vec![adapter_entry(places(&[ADAPTER_PLACE]), Some((start, end)))]).unwrap()
    };
    let mut lower = split_child(&cell, CHILD, cut, &half(b"a", Some(b"m"))).await;
    let mut upper = split_child(&cell, UPPER, cut, &half(b"m", None)).await;
    let row = |id: &[u8], value: &[u8]| (id.to_vec(), value.to_vec());
    let held = [
        [row(b"a/kept", b"low"), row(b"b/subject", b"low")], [row(b"x/kept", b"high"), row(b"y/subject", b"high")],
    ];

    let mut files = Vec::new();
    for (child, held) in [&mut lower, &mut upper].into_iter().zip(&held) {
        assert_eq!(adapter_rows(child).await, held, "the scan");
        let head = child.head();
        let rows = stored_rows(child).await;
        let registry = stored_table_rows_at(child, rtdb_tx::typed::cells::definitions(), head.cut()).await;
        assert_eq!(
            head.meta.census_aggregate().ungrouped(),
            recount(rows.iter().chain(&registry).chain(&all_index_entries(child).await)), "the count",
        );
        child.flush_writer().park().await.unwrap();
        files.push(table_files(child.head().catalog(), &table).await);
    }
    for (at, id) in [CHILD, UPPER].into_iter().enumerate() {
        let log = cell.logs.observer(id);
        let head = log.head().await.unwrap();
        let through = cell.storage.committed_cut(cell.logs.observer(id), head.clone()).await.unwrap();
        let exported = cell.storage.export_image(log, head, through).await.unwrap();
        let named = |file: &rtdb_blob::key::ObjectKey| exported.base.units.iter().any(|unit| unit.name == file.as_str());
        assert!(!files[at].is_empty() && files[at].iter().all(named), "the export has each file of the child");
        assert!(!parents.iter().chain(&files[1 - at]).any(named), "the export has no file of the parent or of the other child");
    }

    let epoch = lower.writes().adapter_writer().await.unwrap().epoch;
    let erase = submission(&cell, &lower, 2, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut lower, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    assert_eq!(adapter_rows(&lower).await, held[0][..1], "the erase takes the row of its own half");
    assert_eq!(adapter_rows(&upper).await, held[1], "the other child keeps its row of the unit");
    let epoch = upper.writes().adapter_writer().await.unwrap().epoch;
    let erase = submission(&cell, &upper, 2, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut upper, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    assert_eq!(adapter_rows(&upper).await, held[1][..1], "and loses it by an erase of its own");
}

/// Unrun. A filter names the data table alone. The child finds its inherited rows by family, by expiry and by unit all the
/// same, and no entry names a row that it lacks.
#[tokio::test]
async fn a_filtered_child_sweeps_erases_and_finds_by_family_the_rows_it_inherits() {
    use rtdb_typed::seek::{Index, ROW_CELL};
    use rtdb_value::coord::TimedCut;

    let expiring = |name: &[u8], units: &[&[u8]], expires| {
        let adapter::Mutation::Put { table, mut row } = put_in_family(name, b"row", units) else { unreachable!() };
        row.expires = Some(adapter::Instant::At(expires));
        adapter::Mutation::Put { table, row }
    };
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    let epoch = parent.writes().adapter_writer().await.unwrap().epoch;
    cell.at(1_000);
    let mut definition = adapter_definition();
    definition.expires = true;
    let written = submission(&cell, &parent, 1, vec![], vec![
        adapter::Mutation::Define(definition), expiring(b"left/soon", &[], 5_000), expiring(b"left/held", &[UNIT], 90_000),
        expiring(b"right/soon", &[UNIT], 4_000),
    ]);
    let written = submit(&mut parent, epoch, written).await;
    parent.flush_writer().park().await.unwrap();
    let filter = rtdb_history::fork_filter::ForkFilter::new(vec![adapter_entry(family(b"left"), None)]).unwrap();
    let mut child = filtered_child(&cell, TimedCut { basis: written.basis, system_time: written.system_time }, &filter).await;

    assert!(child.head().meta.index_rows_whole());
    let left = |key: &[u8]| rtdb_value::place::split_key(key).unwrap().1.starts_with(b"left/");
    for (index, held) in [(Index::Places, 2), (Index::Units, 1), (Index::Expires, 2), (Index::Changes, 2)] {
        let entries = index_entries(&child, index).await;
        assert_eq!(entries.len(), held, "{index:?}");
        assert!(entries.iter().all(|(_, cells)| matches!(cells.get(ROW_CELL), Some(Value::Binary(row)) if left(row))), "{index:?}");
    }

    let epoch = child.writes().adapter_writer().await.unwrap().epoch;
    let absent = |name: &[u8]| Guard::Absent { predicate: rtdb_typed::filter::Predicate {
        table: adapter_table(), places: Default::default(), families: [name.to_vec()].into(),
        valid: rtdb_typed::filter::ValidSelect::All, filter: None,
    } };
    let guarded = submission(&cell, &child, 1, vec![absent(b"left")], vec![put_in_family(b"other/a", b"row", &[])]);
    assert!(matches!(submit(&mut child, epoch, guarded).await.adapter, Some(Evidence::Refused(_))), "the family has inherited rows");
    let guarded = submission(&cell, &child, 2, vec![absent(b"right")], vec![put_in_family(b"other/a", b"row", &[])]);
    assert!(matches!(submit(&mut child, epoch, guarded).await.adapter, Some(Evidence::Applied { .. })), "the filter left this family out");

    assert_eq!(child.row_expiry_due(), Some(5_000));
    cell.at(5_000);
    assert!(child.sweep_row_expiry_page().await.unwrap());
    let ids = |rows: Vec<(Vec<u8>, Vec<u8>)>| rows.into_iter().map(|(id, _)| id).collect::<Vec<_>>();
    assert_eq!(ids(adapter_rows(&child).await), [b"left/held".to_vec(), b"other/a".to_vec()]);

    let erase = submission(&cell, &child, 3, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut child, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    assert_eq!(ids(adapter_rows(&child).await), [b"other/a".to_vec()]);
}

/// Unrun. One place holds a selected and an excluded row, and its entry names the one written last. The child finds the
/// place, under the name of the row it has.
#[tokio::test]
async fn a_filtered_child_of_part_of_a_place_names_no_row_it_lacks() {
    use rtdb_typed::seek::{Index, ROW_CELL};
    use rtdb_value::coord::TimedCut;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut parent, epoch) = writer_with_history(&cell).await;
    let first = submission(&cell, &parent, 1, vec![], vec![put_value(b"a/1", b"selected"), put_value(b"z/1", b"excluded")]);
    submit(&mut parent, epoch, first).await;
    let last = submission(&cell, &parent, 2, vec![], vec![put_value(b"z/2", b"excluded")]);
    let last = submit(&mut parent, epoch, last).await;
    parent.flush_writer().park().await.unwrap();
    let filter = rtdb_history::fork_filter::ForkFilter::new(vec![adapter_entry(places(&[ADAPTER_PLACE]), Some((b"a/", Some(b"b"))))]).unwrap();
    let child = filtered_child(&cell, TimedCut { basis: last.basis, system_time: last.system_time }, &filter).await;

    assert_eq!(adapter_rows(&child).await, [(b"a/1".to_vec(), b"selected".to_vec())]);
    for index in [Index::Places, Index::Changes] {
        let entries = index_entries(&child, index).await;
        let named: Vec<_> = entries.iter().map(|(_, cells)| cells.get(ROW_CELL).cloned()).collect();
        assert_eq!(named, [Some(Value::Binary(adapter_key(b"a/1")))], "{index:?}");
    }
}

/// `labels` as the batches of `database` name them.
fn named_labels<const N: usize>(database: &WriterCore, labels: [Vec<u8>; N]) -> BTreeSet<Vec<u8>> {
    let head = database.head();
    labels.iter().map(|label| rtdb_fold_persisted::persisted::batch_label(head.snapshot().lineage_keys(), label)).collect()
}

/// What each batch of `database` names its labels by, by its position.
async fn batch_labels(database: &WriterCore) -> std::collections::BTreeMap<u64, BTreeSet<Vec<u8>>> {
    use rtdb_fold_core::temporal::time_map::{BATCH_LABELS, batch_pos, batches_table};
    use rtdb_format::event::StoredOperation;

    let (head, memory) = (database.head(), rtdb_budget::memory::MemoryBudget::new(64 << 20));
    let cut = head.cut();
    let rows = rtdb_fold_persisted::persisted::whole_rows_at_cut(
        &head, &database.buffers, &memory, &batches_table(), cut.basis.position(), cut.system_time,
    ).await.unwrap().rows;
    rows.ordered_events().unwrap().into_iter().map(|row| {
        let event = row.source.event().unwrap();
        let StoredOperation::Put(cells) = &event.operation else { panic!("a batch time is a put") };
        let Some(Value::Set(labels)) = cells.get(BATCH_LABELS) else { panic!("a batch time has labels") };
        let labels = labels.iter().map(|label| match label {
            Value::Binary(label) => label.clone(),
            other => panic!("a label is bytes: {other:?}"),
        }).collect();
        (batch_pos(event.iid).unwrap(), labels)
    }).collect()
}

/// transaction.allium: an erase by `_id` removes the row that a dropped table of the name stored there, so that row's label
/// must admit the caller, and the batch names it. (Unrun.)
#[tokio::test]
async fn an_erase_by_id_answers_for_the_labels_of_the_dropped_table_of_its_name() {
    use rtdb_tx::transact::{Declaration, WriteAuthority};
    use rtdb_value::{labels::{LabelScope, ReaderScope, Visibility}, logical::{LogicalType, ScalarType}};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let secret = TableRef::new("public", "secret");
    let (high, low) = (b"high".to_vec(), b"low".to_vec());
    let declare = |key: u8, change| request(key, CatalogEffect::Declare { table: secret.clone(), change });
    let labelled = |key: u8, label: &[u8]| request(key, RowEffect::Put { table: secret.clone(), rows: vec![Row {
        id: EntityId::Integer(1), valid: None,
        cells: StructFields::from([("label".to_owned(), TxCell::Value(Value::Binary(label.to_vec())))]),
    }], if_absent: false });
    let erase = |key: u8| request(key, RowEffect::Erase { table: secret.clone(), ids: vec![EntityId::Integer(1)], permit_digest: None });
    async fn erased_as(writer: &mut WriterCore, request: &GuardedWrite, labels: &[Vec<u8>]) -> Outcome {
        let labels: BTreeSet<_> = labels.iter().cloned().collect();
        let scope = LabelScope { read: labels.clone(), write: labels };
        let visibility = ReaderScope::scoped(scope.clone()).for_decision();
        let order = TransactionOrder::Scoped(WriteAuthority { receipt_namespace: [9; 32], labels: Some(&scope) }, &visibility);
        writer.apply_serial_transaction(request, order, rtdb_tx::adapter::FreshPremises::NONE).await.unwrap().into_receipt().outcome
    }
    let refused = |outcome: Outcome| match outcome {
        Outcome::Refused { error } => assert_eq!(error.code, rtdb_tx::errors::WRITE_SCOPE),
        other => panic!("the erase removes a row that its caller may not write, got {other:?}"),
    };

    for (at, written) in [
        declare(1, Declaration::Visibility(Visibility { column: "label".into() })), labelled(2, &high), declare(3, Declaration::Drop),
    ].iter().enumerate() {
        cell.at(1_000 * (at as i64 + 1));
        assert_eq!(writer.apply_transaction(written).await.unwrap().outcome, Outcome::Then);
    }
    cell.at(4_000);
    refused(erased_as(&mut writer, &erase(4), &[low.clone()]).await);
    let columns = StructFields::from([
        ("_id".to_owned(), LogicalType::Scalar(ScalarType::I64)), ("label".to_owned(), LogicalType::Scalar(ScalarType::Binary)),
    ]);
    for (at, written) in [declare(5, Declaration::Schema(columns)), labelled(6, &low)].iter().enumerate() {
        cell.at(1_000 * (at as i64 + 5));
        assert_eq!(writer.apply_transaction(written).await.unwrap().outcome, Outcome::Then);
    }
    cell.at(7_000);
    refused(erased_as(&mut writer, &erase(7), &[low.clone()]).await);
    cell.at(8_000);
    assert_eq!(erased_as(&mut writer, &erase(8), &[low.clone(), high.clone()]).await, Outcome::Then);
    let (_, named) = batch_labels(&writer).await.pop_last().unwrap();
    assert_eq!(named, named_labels(&writer, [high, low]));
}

/// A batch time names the label of every row its batch wrote, and here the label is the row's place. A filtered child keeps
/// when each batch was and names no place its filter excludes, neither in the batch's row nor in a basis counted from it.
#[tokio::test]
async fn a_filtered_fork_names_no_label_of_a_row_it_leaves_out() {
    use rtdb_fold_persisted::{
        durable_roots::put_birth_root, meta::DEFAULT_HISTORY_WINDOW,
        persisted::{history::ForkFrom, projected_basis},
    };
    use rtdb_history::fork_filter::ForkFilter;
    use rtdb_value::{coord::TimedCut, labels::{LabelScope, Visibility}};
    use std::collections::BTreeSet;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    let epoch = parent.writes().adapter_writer().await.unwrap().epoch;
    cell.at(1_000);
    let both = submission(&cell, &parent, 1, vec![], vec![
        adapter::Mutation::DefineGoverned {
            def: adapter_definition(), visibility: Visibility { column: rtdb_typed::model::PLACE.into() },
        },
        put_in_family(b"left/a", b"kept", &[]), put_in_family(b"right/a", b"excluded", &[]),
    ]);
    let both = submit(&mut parent, epoch, both).await;
    cell.at(2_000);
    let excluded = submission(&cell, &parent, 2, vec![], vec![put_in_family(b"right/b", b"excluded", &[])]);
    let excluded = submit(&mut parent, epoch, excluded).await;
    cell.at(3_000);
    let last = submission(&cell, &parent, 3, vec![], vec![put_in_family(b"left/a", b"kept again", &[])]);
    let last = submit(&mut parent, epoch, last).await;
    cell.at(4_000);
    let table = adapter_table();
    let remove = adapter::Mutation::Delete { table, place: family_place(b"left/a"), id: b"left/a".to_vec(), units: Default::default() };
    let ended = submission(&cell, &parent, 4, vec![], vec![remove, put_in_family(b"right/a", b"excluded again", &[])]);
    let ended = submit(&mut parent, epoch, ended).await;
    let at = |receipt: &Receipt| receipt.basis.position();
    let cut = TimedCut { basis: ended.basis, system_time: ended.system_time };
    let (kept, dropped) = (family_place(b"left/a"), family_place(b"right/a"));
    let held = batch_labels(&parent).await;
    assert_eq!(held[&at(&both)], named_labels(&parent, [kept.clone(), dropped.clone()]));
    assert_eq!(held[&at(&excluded)], named_labels(&parent, [family_place(b"right/b")]));
    assert_eq!(held[&at(&ended)], named_labels(&parent, [kept.clone(), dropped.clone()]), "a delete names the label it ends");
    parent.flush_writer().park().await.unwrap();

    let mut parked = cell.storage.reader_state(DATABASE).await.unwrap();
    parked.forks().load_newest_root().await.unwrap();
    let origin = parked.forks().cold_fork_point(CHILD, ForkFrom::Position(cut.basis.position())).await.unwrap();
    let filter = ForkFilter::new(vec![adapter_entry(family(b"left"), None)]).unwrap();
    let birth = parked.forks().filtered_birth(CHILD, &origin, DEFAULT_HISTORY_WINDOW, &filter, cut, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
    put_birth_root(cell.store.as_ref(), CHILD, &birth, None).await.unwrap();
    cell.logs.observer(CHILD).adopt_fork(birth.root, birth.basis).await.unwrap();

    let child = cell.reader(CHILD).await;
    let named = batch_labels(&child).await;
    assert_eq!(named.keys().collect::<Vec<_>>(), held.keys().collect::<Vec<_>>(), "every batch time is kept");
    assert_eq!(named[&at(&both)], named_labels(&child, [kept.clone()]), "the child names a label as its parent does");
    assert!(named[&at(&excluded)].is_empty());
    assert_eq!(named[&at(&last)], named_labels(&child, [kept.clone()]));
    assert_eq!(named[&at(&ended)], named_labels(&child, [kept.clone()]), "the selected row's delete names its label, and only that");
    let head = child.head();
    let memory = rtdb_budget::memory::MemoryBudget::new(64 << 20);
    for (label, visible) in [(kept, 3), (dropped, 0)] {
        let scope = LabelScope { read: BTreeSet::from([label]), write: BTreeSet::new() };
        assert_eq!(projected_basis(&head, &child.buffers, &memory, head.cut(), &scope).await.unwrap(), visible);
    }
}

#[tokio::test]
async fn a_filtered_bitemporal_fork_materializes_only_the_selected_valid_intervals() {
    use rtdb_catalog::{Limits, UnpublishedBudget};
    use rtdb_fold_persisted::{
        durable_roots::put_birth_root, meta::DEFAULT_HISTORY_WINDOW, persisted::{ReadKey, history::ForkFrom, prefetch},
    };
    use rtdb_history::fork_filter::ForkFilter;
    use rtdb_store::{fork_upload::staging::ForkStaging, register::{Db, RegisterStore}};
    use rtdb_tx::log_entry::RecordLog;
    use rtdb_value::{coord::TimedCut, time::Interval};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    let epoch = parent.writes().adapter_writer().await.unwrap().epoch;
    cell.at(1_000);
    let mut definition = adapter_definition();
    definition.valid_mode = (true).into();
    let slice = |id: &[u8], from| {
        let adapter::Mutation::Put { table, mut row } = put_value(id, b"row") else { unreachable!() };
        row.valid_from = Some(adapter::Instant::At(from));
        row.valid_to = Some(adapter::Instant::At(500));
        adapter::Mutation::Put { table, row }
    };
    let initial = submission(&cell, &parent, 1, vec![], vec![
        adapter::Mutation::Define(definition), slice(b"a", 100), slice(b"b", 201), slice(b"z", 10),
    ]);
    let receipt = submit(&mut parent, epoch, initial).await;
    assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })));
    let cut = TimedCut { basis: receipt.basis, system_time: receipt.system_time };
    parent.flush_writer().park().await.unwrap();
    let mut parked = cell.storage.reader_state(DATABASE).await.unwrap();
    parked.forks().load_newest_root().await.unwrap();
    let from = ForkFrom::Bitemporal {
        position: Some(cut.basis.position()), system_time: None, valid_time: Timestamp(200),
    };
    let origin = parked.forks().cold_fork_point(CHILD, from).await.unwrap();
    let filter = ForkFilter::new(vec![adapter_entry(places(&[ADAPTER_PLACE]), Some((b"a", Some(b"c"))))]).unwrap();
    let shifted = TimedCut { system_time: Timestamp(cut.system_time.0 + 1), ..cut };
    let error = parked.forks().filtered_birth(CHILD, &origin, DEFAULT_HISTORY_WINDOW, &filter, shifted, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap_err();
    assert_eq!(error.code, rtdb_fold_persisted::errors::FORK_POSITION);
    let store = cell.store.as_ref();
    assert!(rtdb_lineage::lineage::descendants(store, DATABASE).await.unwrap().is_empty());
    let registers = RegisterStore::in_memory();
    for db in [DATABASE, CHILD] {
        let stages = ForkStaging::new(&registers, "test", Db(db)).unwrap();
        let attempt = stages.start(stages.prepare(Uuid::from_u128(17), 50).await.unwrap()).await.unwrap();
        if db == CHILD { attempt.clone().abort().await.unwrap(); }
        let refused = parked.forks().filtered_birth(CHILD, &origin, DEFAULT_HISTORY_WINDOW, &filter, cut, Some(&attempt), rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap_err();
        assert_eq!(refused.code, rtdb_store::errors::FORK_STAGING_PENDING);
        assert!(rtdb_lineage::lineage::descendants(store, DATABASE).await.unwrap().is_empty());
    }
    let birth = parked.forks().filtered_birth(CHILD, &origin, DEFAULT_HISTORY_WINDOW, &filter, cut, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
    assert_eq!(rtdb_lineage::lineage::descendants(store, DATABASE).await.unwrap(), [CHILD]);
    assert!(!rtdb_lineage::lineage::has_child(store, DATABASE, CHILD).await.unwrap());
    assert!(rtdb_fold_persisted::durable_roots::birth_object(store, CHILD).await.unwrap().is_none());
    put_birth_root(cell.store.as_ref(), CHILD, &birth, None).await.unwrap();
    cell.logs.observer(CHILD).adopt_fork(birth.root, birth.basis).await.unwrap();

    let child = cell.reader(CHILD).await;
    let head = child.head();
    let table = adapter_table().table_ref();
    let range = ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() };
    let mut budget = UnpublishedBudget::new(Limits { unpublished_bytes: 16 << 20, l0_files_per_table: 64 }).unwrap().admit(0, 0).unwrap();
    let rows = prefetch(&head, &child.buffers, &[range].into(), head.cut(), &mut budget).await.unwrap();
    let intervals = rows.range(&table, &[], &[]).unwrap().iter().map(|(key, versions)| {
        (key.clone(), versions[0].valid_time)
    }).collect::<Vec<_>>();
    assert_eq!(intervals, [(adapter_key(b"a"), Interval::from_micros(100, 201).unwrap())]);

    let late = Uuid::from_u128(0x7011);
    let selected = parked.forks().cold_fork_point(late, from).await.unwrap();
    rtdb_lineage::lineage::fence_forks(store, DATABASE, cut.basis.position() + 1).await.unwrap();
    let refused = parked.forks().filtered_birth(late, &selected, DEFAULT_HISTORY_WINDOW, &filter, cut, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap_err();
    assert_eq!(refused.code.kind, rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::EraseRetired));
    assert_eq!(rtdb_lineage::lineage::descendants(store, DATABASE).await.unwrap(), [CHILD]);
}

#[tokio::test]
async fn a_multi_entry_filtered_fork_holds_exactly_the_union_of_its_entries() {
    use rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW;
    use rtdb_fold_persisted::persisted::history::ForkFrom;
    use rtdb_fold_persisted::durable_roots::{ColdRoot, put_birth_root};
    use rtdb_value::coord::TimedCut as Cut;
    use rtdb_tx::log_entry::RecordLog;
    use rtdb_history::fork_filter::ForkFilter;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut parent, epoch) = writer_with_history(&cell).await;
    let initial = submission(&cell, &parent, 1, vec![], vec![
        put_value(b"a/0", b"below"),
        put_value(b"a/1", b"in-first-start"),
        put_value(b"a/9", b"in-first"),
        put_value(b"b/", b"at-first-end"),
        put_value(b"c/1", b"in-gap"),
        put_value(b"d/0", b"in-second-prefix"),
        put_value(b"d0", b"at-second-end"),
        put_value(b"m/1", b"in-second-gap"),
        put_value(b"z/0", b"in-tail-start"),
        put_value(b"z/9", b"in-tail"),
        put_in_family(b"fam/0", b"in-family", &[]),
        put_in_family(b"famous/0", b"beside-family", &[]),
    ]);
    let receipt = submit(&mut parent, epoch, initial).await;
    let cut = Cut { basis: receipt.basis, system_time: receipt.system_time };
    let later = submission(&cell, &parent, 2, vec![], vec![
        put_value(b"a/1", b"post-cut"),
        put_value(b"d/after", b"post-cut"),
    ]);
    submit(&mut parent, epoch, later).await;
    parent.flush_writer().park().await.unwrap();

    let mut parked = cell.storage.reader_state(DATABASE).await.unwrap();
    parked.forks().load_newest_root().await.unwrap();
    let origin = parked.forks().cold_fork_point(CHILD, ForkFrom::Position(cut.basis.position())).await.unwrap();
    // Entries of one place select disjoint id ranges; the family entry selects its members beside them.
    let home = || places(&[ADAPTER_PLACE]);
    let filter = ForkFilter::new(vec![
        adapter_entry(home(), Some((b"a/1", Some(b"b/")))),
        adapter_entry(home(), Some((b"d/", Some(b"d0")))),
        adapter_entry(home(), Some((b"z/", None))),
        adapter_entry(family(b"fam"), None),
    ]).unwrap();
    let birth = parked.forks().filtered_birth(CHILD, &origin, DEFAULT_HISTORY_WINDOW, &filter, cut, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
    let ColdRoot::Fork(fork) = birth.decode().unwrap() else { panic!("expected a fork birth"); };
    put_birth_root(cell.store.as_ref(), CHILD, &birth, None).await.unwrap();
    cell.logs.observer(CHILD).adopt_fork(birth.root, birth.basis).await.unwrap();
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).close_fork_edge(&cell.logs.observer(DATABASE), CHILD).await.unwrap();

    let expected = vec![
        (b"a/1".to_vec(), b"in-first-start".to_vec()),
        (b"a/9".to_vec(), b"in-first".to_vec()),
        (b"d/0".to_vec(), b"in-second-prefix".to_vec()),
        (b"z/0".to_vec(), b"in-tail-start".to_vec()),
        (b"z/9".to_vec(), b"in-tail".to_vec()),
        (b"fam/0".to_vec(), b"in-family".to_vec()),
    ];
    let child = cell.reader(CHILD).await;
    assert_eq!(adapter_rows(&child).await, expected);
    let rows = stored_rows(&child).await;
    let child_head = child.head();
    let aggregate = &child_head.meta.filtered_birth_census().unwrap().aggregate;
    assert_eq!(aggregate.groups().len(), 0);
    let registry = stored_table_rows_at(&child, rtdb_tx::typed::cells::definitions(), child_head.cut()).await;
    assert_eq!(aggregate.ungrouped(), recount(rows.iter().chain(&registry).chain(&all_index_entries(&child).await)));

    Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(DATABASE), cell.end(DATABASE).await).await.unwrap();
    collect_all(&cell).await;
    let writer = cell.writer(CHILD, 1).await;
    assert_eq!(adapter_rows(&writer).await, expected);

    let seat = writer.db_log.seat().unwrap();
    let segment = seat.segment();
    let at = segment.genesis.base;
    let page = seat.log.segments().read(&segment, at, 1).await.unwrap();
    assert_eq!(page.records.len(), 1);
    let opened = writer.db_log.open_frame(&page, at, &segment).await.unwrap().unwrap();
    assert_filtered_genesis(&writer.db_log, at, &opened, &fork, filter);
    assert_eq!(adapter_rows(&cell.reader(CHILD).await).await, expected);
}

/// Unrun. The birth root of a filtered fork keeps its staged filter for the life of the fork, under the key of the birth
/// record. No keeper is left to read that record from, so the drop of its segment finds the key through the birth root.
#[tokio::test]
async fn the_drop_of_a_lost_birth_segment_takes_the_staged_filter_of_its_fork() {
    use rtdb_fold_persisted::{durable_roots::{ColdRoot, put_birth_root}, meta::DEFAULT_HISTORY_WINDOW, persisted::history::ForkFrom};
    use rtdb_history::{fork_filter::ForkFilter, lineage::{Audience, AudienceSalt, BirthStatement}};
    use rtdb_value::coord::TimedCut as Cut;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut parent, epoch) = writer_with_history(&cell).await;
    let first = submission(&cell, &parent, 1, vec![], vec![put_value(b"a/1", b"selected"), put_value(b"b/1", b"left out")]);
    let receipt = submit(&mut parent, epoch, first).await;
    let cut = Cut { basis: receipt.basis, system_time: receipt.system_time };
    parent.flush_writer().park().await.unwrap();

    let mut parked = cell.storage.reader_state(DATABASE).await.unwrap();
    parked.forks().load_newest_root().await.unwrap();
    let origin = parked.forks().cold_fork_point(CHILD, ForkFrom::Position(cut.basis.position())).await.unwrap();
    let filter = ForkFilter::new(vec![adapter_entry(places(&[ADAPTER_PLACE]), Some((b"a/", Some(b"a0"))))]).unwrap();
    let terms = BirthStatement::new([0x5a; 32]).unwrap().over(Audience::Closed, AudienceSalt::new([0x5c; 32]));
    let birth = parked.forks().filtered_birth(CHILD, &origin, DEFAULT_HISTORY_WINDOW, &filter, cut, None, terms).await.unwrap();
    let ColdRoot::Fork(fork) = birth.decode().unwrap() else { panic!("expected a fork birth"); };
    put_birth_root(cell.store.as_ref(), CHILD, &birth, None).await.unwrap();
    let log = cell.logs.observer(CHILD);
    log.adopt_fork(birth.root, birth.basis).await.unwrap();

    let mut child = cell.writer(CHILD, 1).await;
    let rows = adapter_rows(&child).await;
    assert_eq!(rows, [(b"a/1".to_vec(), b"selected".to_vec())]);
    let born = child.db_log.seat().unwrap().segment();
    let cold = child.seat_lifecycle().park_cold().await.unwrap();
    let cold = child.seat_lifecycle().seal_parked(cold).await.unwrap();
    let keys = cell.storage.record_keys();
    assert_eq!(keys.open_staged_fork_filter(CHILD, &fork).await.unwrap().unwrap().filter, filter);

    cell.logs.keepers().replace_keepers(cell.logs.keepers().interval().1);
    child.options.destroyed_stores = std::sync::Arc::new(super::seated::EveryStoreDestroyed);
    child.write_view().drop_parked_history(&log, &born, cold.value.checkpoint().unwrap()).await.unwrap();

    assert!(log.segment_key_state(&log.db, born.id).await.is_tombstoned());
    assert!(keys.open_staged_fork_filter(CHILD, &fork).await.unwrap().is_none(), "no copy of the selection opens");
    assert_eq!(adapter_rows(&child).await, rows, "the root holds every row");
}

#[tokio::test]
async fn a_submission_applies_reads_back_and_its_retry_returns_the_original_receipt() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;

    let before = writer.head().cut().system_time;
    let first = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"one")]);
    let applied = submit(&mut writer, epoch, first.clone()).await;
    assert!(matches!(applied.adapter, Some(Evidence::Applied { branch: Branch::Primary, .. })), "{applied:?}");
    assert!(applied.system_time > before, "the batch advances history time");

    assert_eq!(adapter_rows(&writer).await, [(b"k".to_vec(), b"one".to_vec())], "the row reads back");
    let read = submission(&cell, &writer, 2, vec![absent(b"k")], vec![put_value(b"other", b"x")]);
    let present = submit(&mut writer, epoch, read).await;
    assert!(matches!(present.adapter, Some(Evidence::Unrecorded(Refusal::AssertFailed { guard: 0, competitor: Some(_) }) | Evidence::Refused(Refusal::AssertFailed { guard: 0, competitor: Some(_) }))),
        "the row reads present: {present:?}");

    let retried = submit(&mut writer, epoch, first).await;
    assert!(retried.replayed);
    assert_eq!((retried.basis, retried.adapter), (applied.basis, applied.adapter), "a retry returns the original receipt");

    let conflicting = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"two")]);
    let refused = submit(&mut writer, epoch, conflicting).await;
    assert_eq!(refused.adapter, Some(Evidence::Unrecorded(Refusal::KeyConflict)), "another submission under the same retry key");
}

#[tokio::test]
async fn a_closing_request_settles_an_unrecorded_refusal_and_never_displaces_a_receipt() {
    use rtdb_typed::submit::{HistoryWindow, WindowSide};
    use rtdb_value::timestamp::Timestamp;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let closing = |writer: &WriterCore, key| {
        let mut request = submission(&cell, writer, key, vec![], vec![delete(b"k")]);
        request.within = Some(HistoryWindow::Before(Timestamp(0)));
        request
    };
    let late = Some(Evidence::Refused(Refusal::OutsideWindow(WindowSide::Late)));

    let block = submission(&cell, &writer, 1, vec![], vec![put_value(b"block", b"v")]);
    submit(&mut writer, epoch, block).await;
    // A successor repeats the request while an earlier send is still in flight.
    let original = submission(&cell, &writer, 2, vec![absent(b"block")], vec![put_value(b"k", b"v")]);
    let refused = submit(&mut writer, epoch, original.clone()).await;
    assert!(matches!(refused.adapter, Some(Evidence::Unrecorded(Refusal::AssertFailed { guard: 0, .. }))), "{refused:?}");
    let close = closing(&writer, 2);
    let closed = submit(&mut writer, epoch, close.clone()).await;
    assert_eq!(closed.adapter, late);
    let again = submit(&mut writer, epoch, close).await;
    assert!(again.replayed);
    assert_eq!((again.basis, again.adapter), (closed.basis, late));

    // The guard would hold now. The delayed send arrives and finds the key closed.
    let unblock = submission(&cell, &writer, 3, vec![], vec![delete(b"block")]);
    submit(&mut writer, epoch, unblock).await;
    let delayed = submit(&mut writer, epoch, original.clone()).await;
    assert_eq!(delayed.adapter, Some(Evidence::Unrecorded(Refusal::KeyConflict)));
    assert!(adapter_rows(&writer).await.is_empty());

    // An original that landed first keeps its receipt against the closing request.
    let mut landed = original;
    landed.retry_key = rtdb_value::retry_identity::RetryIdentity::perpetual([4; 16]).unwrap();
    let applied = submit(&mut writer, epoch, landed.clone()).await;
    assert!(matches!(applied.adapter, Some(Evidence::Applied { .. })), "{applied:?}");
    let close = closing(&writer, 4);
    let held = submit(&mut writer, epoch, close).await;
    assert_eq!(held.adapter, Some(Evidence::Unrecorded(Refusal::KeyConflict)));
    let replayed = submit(&mut writer, epoch, landed).await;
    assert!(replayed.replayed);
    assert_eq!((replayed.basis, replayed.adapter), (applied.basis, applied.adapter));
    assert_eq!(adapter_rows(&writer).await, [(b"k".to_vec(), b"v".to_vec())]);
}

#[tokio::test]
async fn arm_observations_only_read_the_selected_arm_at_the_ordered_cut() {
    use adapter::{Alternative, AssertionGroup, Condition, Mutation};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let alternative = || Alternative {
        condition: Condition::Guards(AssertionGroup::new(vec![absent(b"choose")]).unwrap()),
        on_false: vec![Mutation::Observe(absent(b"other")), put_value(b"false", b"v")],
    };
    let seed = submission(&cell, &writer, 1, vec![], vec![put_value(b"other", b"v")]);
    submit(&mut writer, epoch, seed).await;

    let mut request = submission(&cell, &writer, 2, vec![], vec![
        Mutation::Observe(absent(b"selected")), put_value(b"true", b"v"),
    ]);
    request.alternative = Some(alternative());
    let first = submit(&mut writer, epoch, request.clone()).await;
    assert!(matches!(first.adapter, Some(Evidence::Applied { branch: Branch::Primary, .. })));

    let choose = submission(&cell, &writer, 3, vec![], vec![put_value(b"choose", b"v")]);
    submit(&mut writer, epoch, choose).await;
    request.retry_key = rtdb_value::retry_identity::RetryIdentity::perpetual([4; 16]).unwrap();
    let conflict = submit(&mut writer, epoch, request.clone()).await;
    assert!(matches!(conflict.adapter, Some(Evidence::Unrecorded(Refusal::AssertFailed { guard: 2, competitor: Some(_) }))));
    assert_eq!(conflict.reservation_guard, Some(absent(b"other")));

    request.retry_key = rtdb_value::retry_identity::RetryIdentity::perpetual([5; 16]).unwrap();
    request.ops[0] = Mutation::Observe(adapter::Guard::Witnessed { sealed: vec![0] });
    request.alternative.as_mut().unwrap().on_false[0] = Mutation::Observe(absent(b"free"));
    let fallback = submit(&mut writer, epoch, request).await;
    assert!(matches!(fallback.adapter, Some(Evidence::Applied { branch: Branch::Alternative, .. })));
}

#[tokio::test]
async fn ordered_uniqueness_subtracts_the_holder_ended_at_the_signed_cut() {
    use rtdb_typed::model::{IndexDef, IndexKind, Value as CellValue};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let mut definition = adapter_definition();
    definition.indexes.push(IndexDef { name: "by_value".into(), kind: IndexKind::Ordered { columns: vec!["value".into()] } });
    let condition = adapter::Mutation::RequireUnique(adapter::UniqueCondition {
        table: definition.table.clone(), index: "by_value".into(), place: ADAPTER_PLACE.to_vec(),
        values: vec![CellValue::Binary(b"same".to_vec())],
    });
    cell.at(1_000);
    let first = submission(&cell, &writer, 1, vec![], vec![adapter::Mutation::Define(definition.clone()), put_value(b"first", b"same")]);
    assert!(matches!(submit(&mut writer, epoch, first).await.adapter, Some(Evidence::Applied { .. })));
    cell.at(2_000);
    let duplicate = submission(&cell, &writer, 2, vec![], vec![condition.clone(), put_value(b"second", b"same")]);
    assert!(matches!(submit(&mut writer, epoch, duplicate).await.adapter, Some(Evidence::Unrecorded(Refusal::Duplicate { .. }))));
    assert_eq!(adapter_rows(&writer).await, [(b"first".to_vec(), b"same".to_vec())]);
    cell.at(3_000);
    let remove = adapter::Mutation::Delete { table: definition.table, place: ADAPTER_PLACE.to_vec(), id: b"first".to_vec(), units: Default::default() };
    let replace = submission(&cell, &writer, 3, vec![], vec![condition, put_value(b"second", b"same"), remove]);
    assert!(matches!(submit(&mut writer, epoch, replace).await.adapter, Some(Evidence::Applied { .. })));
    assert_eq!(adapter_rows(&writer).await, [(b"second".to_vec(), b"same".to_vec())]);
}

#[tokio::test]
async fn ordered_mandatory_duplicate_precedes_selectable_uniqueness() {
    use rtdb_typed::model::{IndexDef, IndexKind, Value as CellValue};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let mut definition = adapter_definition();
    definition.indexes.push(IndexDef { name: "by_value".into(), kind: IndexKind::Ordered { columns: vec!["value".into()] } });
    let tuple = |value: &[u8]| adapter::UniqueCondition {
        table: definition.table.clone(), index: "by_value".into(), place: ADAPTER_PLACE.to_vec(),
        values: vec![CellValue::Binary(value.to_vec())],
    };
    cell.at(1_000);
    let initial = submission(&cell, &writer, 1, vec![], vec![adapter::Mutation::Define(definition.clone())]);
    assert!(matches!(submit(&mut writer, epoch, initial).await.adapter, Some(Evidence::Applied { .. })));

    for (key, selected) in [(3, b"shared".as_slice()), (4, b"free".as_slice())] {
        let mut candidate = submission(&cell, &writer, key, vec![], vec![
            put_value(b"candidate-shared", selected),
            adapter::Mutation::RequireUnique(tuple(b"local")),
            put_value(b"candidate-local", b"local"),
        ]);
        candidate.alternative = Some(adapter::Alternative {
            condition: adapter::Condition::RequireUnique(tuple(selected)),
            on_false: vec![adapter::Mutation::Observe(absent(b"winner")), put_value(b"receipt", b"refused")],
        });
        if key == 3 {
            cell.at(2_000);
            let winner = submission(&cell, &writer, 2, vec![], vec![put_value(b"winner", b"local"), put_value(b"other", b"shared")]);
            assert!(matches!(submit(&mut writer, epoch, winner).await.adapter, Some(Evidence::Applied { .. })));
        }
        cell.at(i64::from(key) * 1_000);
        assert_eq!(
            submit(&mut writer, epoch, candidate).await.adapter,
            Some(Evidence::Unrecorded(Refusal::Duplicate {
                table: definition.table.clone(), index: "by_value".into(), mutation: Some(1),
            }.at(adapter::SubmitSite::Primary))),
        );
        let mut rows = adapter_rows(&writer).await;
        rows.sort();
        assert_eq!(rows, [(b"other".to_vec(), b"shared".to_vec()), (b"winner".to_vec(), b"local".to_vec())]);
    }
}

#[tokio::test]
async fn ordered_scoped_uniqueness_revalidates_held_holder_incarnations() {
    use rtdb_typed::model::{IndexDef, IndexKind, Value as CellValue};
    use rtdb_value::labels::Visibility;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let mut definition = adapter_definition();
    definition.table = rtdb_typed::model::TableName::new("sys", "family_claim_registry").unwrap();
    definition.indexes.push(IndexDef { name: "by_value".into(), kind: IndexKind::Ordered { columns: vec!["value".into()] } });
    let holder_put = |id, value| {
        let adapter::Mutation::Put { row, .. } = put_value(id, value) else { unreachable!() };
        adapter::Mutation::Put { table: definition.table.clone(), row }
    };
    let holder = |position| {
        let adapter::Mutation::Put { row, .. } = holder_put(b"holder", b"claimed") else { unreachable!() };
        adapter::ScopedHolder {
            id: row.id, database: *DATABASE.as_bytes(), position, valid_from: i64::MIN, valid_to: None,
            custody: adapter::ScopedHolder::custody_digest(row.units.iter().map(Vec::as_slice)),
        }
    };
    let request = |writer: &WriterCore, key, held: adapter::ScopedHolder| {
        let mut candidate = submission(&cell, writer, key, vec![], vec![holder_put(b"candidate", b"claimed")]);
        candidate.alternative = Some(adapter::Alternative {
            condition: adapter::Condition::ScopedUnique(adapter::ScopedUnique::new(
                definition.table.clone(), "by_value".into(), ADAPTER_PLACE.to_vec(),
                rtdb_value::coord::LogCut {
                    log: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())),
                    through: rtdb_value::coord::Version(writer.head().cut().basis.position()),
                },
                vec![adapter::ScopedTuple {
                    values: vec![CellValue::Binary(b"claimed".to_vec())],
                    final_holders: vec![
                        adapter::ScopedFinalHolder {
                            id: b"candidate".to_vec(), custody: adapter::ScopedHolder::custody_digest([]),
                        },
                        adapter::ScopedFinalHolder { id: held.id.clone(), custody: held.custody },
                    ],
                    holders: vec![held],
                }],
            ).unwrap()),
            on_false: vec![holder_put(b"receipt", b"refused")],
        });
        candidate
    };

    cell.at(1_000);
    let initial = submission(&cell, &writer, 1, vec![], vec![
        adapter::Mutation::DefineGoverned { def: definition.clone(), visibility: Visibility { column: rtdb_typed::model::PLACE.into() } },
        holder_put(b"holder", b"claimed"),
    ]);
    let initial = submit(&mut writer, epoch, initial).await;
    assert!(matches!(initial.adapter, Some(Evidence::Applied { .. })));

    cell.at(2_000);
    let replacement = submission(&cell, &writer, 2, vec![], vec![holder_put(b"holder", b"claimed")]);
    let replacement = submit(&mut writer, epoch, replacement).await;
    assert!(matches!(replacement.adapter, Some(Evidence::Applied { .. })));

    cell.at(3_000);
    let stale = request(&writer, 3, holder(initial.basis.position()));
    assert_eq!(submit(&mut writer, epoch, stale).await.adapter,
        Some(Evidence::Unrecorded(Refusal::ScopedEvidenceMoved.at(adapter::SubmitSite::Condition))));
    cell.at(4_000);
    let current = request(&writer, 4, holder(replacement.basis.position()));
    assert!(matches!(submit(&mut writer, epoch, current).await.adapter, Some(Evidence::Applied { branch: Branch::Alternative, .. })));
}

/// An erase by unit reaches row versions, not rows: a version carrying the unit reads in no cut, while a later version
/// of the same row that carries none stays visible at the head and in history.
#[tokio::test]
async fn erasing_a_unit_hides_only_the_versions_that_carry_it() {
    use rtdb_value::coord::TimedCut as Cut;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let write = submission(&cell, &writer, 1, vec![], vec![put_unit(b"row", b"first", UNIT), put_unit(b"gone", b"only", UNIT)]);
    let first = submit(&mut writer, epoch, write).await;
    let at_first = Cut { basis: first.basis, system_time: first.system_time };
    let write = submission(&cell, &writer, 2, vec![], vec![put_value(b"row", b"second")]);
    let second = submit(&mut writer, epoch, write).await;
    let at_second = Cut { basis: second.basis, system_time: second.system_time };
    assert_eq!(adapter_rows_at(&writer, at_first).await, [(b"gone".to_vec(), b"only".to_vec()), (b"row".to_vec(), b"first".to_vec())]);

    let erase = submission(&cell, &writer, 3, vec![], vec![erase_unit(UNIT)]);
    let erased = submit(&mut writer, epoch, erase).await;
    let Some(Evidence::Applied { erasures, .. }) = &erased.adapter else { panic!("expected an applied erase: {erased:?}") };
    assert_eq!(erasures.as_slice(), &[adapter::erasure_id(rtdb_value::coord::Version(erased.basis.position()), 0)]);

    assert_eq!(adapter_rows(&writer).await, [(b"row".to_vec(), b"second".to_vec())],
        "the version without the unit stays visible, and a row whose every version carried it is gone");
    assert_eq!(adapter_rows_at(&writer, at_second).await, [(b"row".to_vec(), b"second".to_vec())],
        "history keeps the version without the unit at its own cut");
    assert!(adapter_rows_at(&writer, at_first).await.is_empty(), "no cut reads a version that carried the erased unit");

    let retry = submission(&cell, &writer, 3, vec![], vec![erase_unit(UNIT)]);
    let retried = submit(&mut writer, epoch, retry).await;
    assert!(retried.replayed);
    assert_eq!((retried.basis, retried.adapter), (erased.basis, erased.adapter), "a retried erase returns the original receipt");
}

/// The record of such an erase names the model beside the rows of its batch, and the writer and every later open replay it.
#[tokio::test]
async fn an_erase_of_a_unit_that_trained_a_router_commits_and_opens_again() {
    use rtdb_fold_core::erasure::LedgerMark;
    use rtdb_index::generation::RouterScope;
    use rtdb_tx::typed::routers::{RouterChange, RouterCommit, RouterSample, RouterTraining, router_generations_table, router_models_table};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (writer, epoch) = writer_with_history(&cell).await;
    let write = submission(&cell, &writer, 1, vec![], vec![put_unit(b"gone", b"only", UNIT), put_value(b"kept", b"row")]);
    let erase = submission(&cell, &writer, 2, vec![], vec![erase_unit(UNIT)]);
    let after = submission(&cell, &writer, 3, vec![], vec![put_value(b"after", b"row")]);
    let pipeline = crate::WriterHandle::new(writer);
    let submit = |request| pipeline.adapter_submit(epoch, PRINCIPAL, request, None, DecisionVisibility::unrestricted());
    let (written, _) = submit(write).await.unwrap();

    let vectors: Vec<_> = (0..512).map(|row| [1.0, row as f32 - 256.0]).collect();
    let units = std::collections::BTreeSet::from([rtdb_value::unit_digest::UnitDigest::of(UNIT).0]);
    let samples: Vec<_> = vectors.iter().map(|components| RouterSample { components, units: &units }).collect();
    let training = RouterTraining::fit(2, &samples).unwrap().unwrap();
    let scope = RouterScope { table: TableRef::new("app", "items"), projection: [1; 32], table_generation: 0, place: b"alpha".to_vec() };
    let stage = RouterCommit { basis: written.basis, change: RouterChange::Stage { scope, training } };
    pipeline.commit_router(epoch, LedgerMark::empty(), stage).await.unwrap();

    let (last, ..) = pipeline.speculative_head(Some(epoch), None).await.unwrap();
    cell.reach(last.cut().system_time.0 + 1);
    let (erased, _) = submit(erase).await.unwrap();
    assert!(matches!(erased.adapter, Some(Evidence::Applied { .. })), "{erased:?}");
    let (later, _) = submit(after).await.unwrap();
    assert!(matches!(later.adapter, Some(Evidence::Applied { .. })), "the database goes on after the erase: {later:?}");

    let reader = cell.reader(DATABASE).await;
    assert_eq!(adapter_rows(&reader).await, [(b"after".to_vec(), b"row".to_vec()), (b"kept".to_vec(), b"row".to_vec())]);
    let cut = reader.head().cut();
    assert!(stored_table_rows_at(&reader, router_models_table(), cut).await.is_empty(), "the model is gone with the unit");
    let lifecycle = stored_table_rows_at(&reader, router_generations_table(), cut).await;
    assert_eq!(lifecycle.iter().map(|(_, cells)| cells.get("phase").cloned()).collect::<Vec<_>>(), [Some(Value::Utf8("tainted".into()))]);
}

/// C09-1, C09-5 (lane 09, unrun): a kept receipt holds plain digests of its request beside its retry key, so an erase that
/// names an arm, a guard or a row beside its units says its outcome once, in the first reply. Every retry learns only where
/// it committed, and commits nothing. Negative control: an erase by unit alone replays its first answer.
#[tokio::test]
async fn an_erase_that_names_more_than_its_units_withholds_its_receipt_from_every_retry() {
    for (conditional, both_erase, guarded, deletes) in [
        (true, true, false, false), (true, false, false, false), (false, false, true, false), (false, false, false, true),
        (false, false, false, false),
    ] {
        let withheld = conditional || guarded || deletes;
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let (mut writer, epoch) = writer_with_history(&cell).await;
        let write = submission(&cell, &writer, 1, vec![], vec![put_unit(b"row", b"first", UNIT)]);
        submit(&mut writer, epoch, write).await;
        let primary = if conditional && !both_erase { put_value(b"other", b"v") } else { erase_unit(UNIT) };
        let guards = if guarded { vec![absent(b"missing")] } else { vec![] };
        let adapter::Mutation::Put { table, row } = put_value(b"row", b"first") else { unreachable!() };
        let delete = adapter::Mutation::Delete { table, place: row.place, id: row.id, units: Default::default() };
        let ops = deletes.then_some(delete).into_iter().chain([primary]).collect();
        let mut erase = submission(&cell, &writer, 2, guards, ops);
        erase.alternative = conditional.then(|| adapter::Alternative {
            condition: adapter::Condition::Guards(adapter::AssertionGroup::new(vec![absent(b"row")]).unwrap()),
            on_false: vec![erase_unit(UNIT)],
        });
        let first = submit(&mut writer, epoch, erase.clone()).await;
        let expected = if conditional { Branch::Alternative } else { Branch::Primary };
        assert!(matches!(&first.adapter, Some(Evidence::Applied { branch, .. }) if *branch == expected), "{first:?}");
        let head = writer.head().cut();
        let retried = submit(&mut writer, epoch, erase).await;
        if withheld {
            assert_eq!(retried.adapter, Some(Evidence::Unrecorded(Refusal::RetryUnverifiable { position: first.basis.version() })));
            let (_, frame) = writer.write_view().submit_seal(retried, CommitRequirement::Standard).await.unwrap();
            assert!(frame.as_ref().is_some_and(|frame| frame.signs_decision() && frame.shows_commit()));
            frame_sealed_exactly(frame, first.basis.position());
        } else {
            assert_eq!((retried.basis, retried.adapter), (first.basis, first.adapter));
        }
        assert_eq!(writer.head().cut(), head, "no retry commits");
    }
}

type SubmitReply = (Receipt, Option<rtdb_log::sealed_frame::SealedFrame>);

fn queued_submit(
    epoch: u64, submit: adapter::Submit,
) -> ((GuardedWrite, crate::pipeline::writer::Origin), tokio::sync::oneshot::Receiver<Result<SubmitReply>>) {
    let (reply, result) = tokio::sync::oneshot::channel();
    let request = GuardedWrite::adapter(PRINCIPAL, submit);
    let origin = crate::pipeline::writer::Origin::Typed { epoch, grant: None, options: Default::default(), reply };
    ((request, origin), result)
}

#[tokio::test]
async fn an_enqueued_adapter_submit_finishes_after_its_reply_is_dropped() {

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (writer, epoch) = writer_with_history(&cell).await;
    let before = writer.head().cut().system_time;
    let first = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"one")]);

    let pipeline = crate::WriterHandle::new(writer);
    let (queued, reply) = queued_submit(epoch, first.clone());
    pipeline.enqueue_pinned_writes([queued]);
    drop(reply);
    pipeline.inspect(|_| ()).await;

    let (retried, seal) = pipeline.adapter_submit(epoch, PRINCIPAL, first.clone(), None, DecisionVisibility::unrestricted()).await.unwrap();
    frame_sealed_exactly(seal, retried.basis.position());
    assert!(retried.replayed, "the dropped reply did not stop the original append");
    assert!(retried.system_time > before);
    assert!(matches!(retried.adapter, Some(Evidence::Applied { branch: Branch::Primary, .. })));
}

#[tokio::test]
async fn a_basis_from_another_incarnation_takes_no_position_and_emits_no_decided() {
    use rtdb_tx::adapter::AdapterSubmitOptions;
    use rtdb_value::error::{ConflictKind, Kind};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (writer, epoch) = writer_with_history(&cell).await;
    let old = writer.write_view().new_pipeline().unwrap().generation();
    let stale = submission(&cell, &writer, 1, vec![], vec![put_value(b"stale", b"old")]);
    let current = submission(&cell, &writer, 2, vec![], vec![put_value(b"current", b"new")]);
    let writer = crate::WriterHandle::new(writer);
    assert!(writer.speculative_head(Some(0), None).await.is_err());
    assert!(writer.speculative_head(Some(epoch), Some("another-pool")).await.is_err());
    let (_, generation, before) = writer.speculative_head(Some(epoch), None).await.unwrap();
    assert_ne!(old.incarnation, generation.incarnation);
    let old = rtdb_value::coord::SpeculativeGeneration { generation: generation.generation, ..old };
    let (rejected_progress, rejected) = tokio::sync::oneshot::channel();
    let (accepted_progress, accepted) = tokio::sync::oneshot::channel();
    let (refused_mark, applied_mark) = (rtdb_tx::adapter::AppendMark::default(), rtdb_tx::adapter::AppendMark::default());
    let (refusal, receipt) = bijection_effects::join2(
        writer.adapter_submit_ordered(epoch, PRINCIPAL, stale, None,
            DecisionVisibility::unrestricted(), Default::default(), None, AdapterSubmitOptions {
                basis_generation: Some(old), decided: Some(rejected_progress), append: refused_mark.clone(), ..Default::default()
            }),
        writer.adapter_submit_ordered(epoch, PRINCIPAL, current, None,
            DecisionVisibility::unrestricted(), Default::default(), None, AdapterSubmitOptions {
                basis_generation: Some(generation), decided: Some(accepted_progress), append: applied_mark.clone(), ..Default::default()
            }),
    ).await;
    let refusal = refusal.unwrap_err();
    assert!(refusal.is(&Kind::Conflict(ConflictKind::GenerationEnded)));
    assert_eq!(refusal.effect(), OutcomeEffect::MayHaveApplied);
    assert!(!refused_mark.is_decided() && applied_mark.is_decided());
    assert!(rejected.await.is_err());
    let decided = accepted.await.unwrap();
    assert_eq!(decided.position, before + 1);
    assert_eq!(decided.generation, generation);
    assert_eq!(receipt.unwrap().0.basis.position(), before + 1);
}

#[tokio::test]
async fn structural_epochs_advance_with_commits_and_survive_a_writer_reopen() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let defined = writer.head().meta.index().structural_epochs().clone();
    assert!(defined.catalog >= 1, "{defined:?}");
    let subject = submission(&cell, &writer, 3, vec![], vec![put_unit(b"subject", b"erase", UNIT)]);
    submit(&mut writer, epoch, subject).await;
    assert_eq!(writer.head().meta.index().structural_epochs(), &defined);
    let erase = submission(&cell, &writer, 2, vec![], vec![erase_unit(UNIT)]);
    let erased_at = submit(&mut writer, epoch, erase).await.basis.version();
    let erased = writer.head().meta.index().structural_epochs().clone();
    assert_eq!((erased.catalog, erased.erasure), (defined.catalog, defined.erasure + 1));
    drop(writer);

    let reopened = cell.writer(DATABASE, 2).await;
    assert_eq!(reopened.head().meta.index().structural_epochs(), &erased);
    let before_erase = rtdb_value::coord::Version(erased_at.0 - 1);
    assert_eq!(reopened.head().meta.index().structural_epochs_at(before_erase).unwrap(), defined);
}

#[tokio::test]
async fn a_serial_submit_replays_an_applied_receipt_after_its_basis_ends() {
    use rtdb_tx::adapter::AdapterSubmitOptions;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let subject = submission(&cell, &writer, 3, vec![], vec![put_unit(b"subject", b"erase", UNIT)]);
    submit(&mut writer, epoch, subject).await;
    let write = submission(&cell, &writer, 1, vec![], vec![put_value(b"row", b"before")]);
    let erase = submission(&cell, &writer, 2, vec![], vec![erase_unit(UNIT)]);
    let writer = crate::WriterHandle::new(writer);
    let (_, generation, _) = writer.speculative_head(Some(epoch), None).await.unwrap();
    let submit = |write: adapter::Submit, basis_generation, mark: &rtdb_tx::adapter::AppendMark| {
        writer.adapter_submit_ordered(epoch, PRINCIPAL, write, None,
            DecisionVisibility::unrestricted(), Default::default(), None,
            AdapterSubmitOptions { basis_generation, append: mark.clone(), ..Default::default() })
    };
    let (sent, erasing, resent) = (rtdb_tx::adapter::AppendMark::default(), rtdb_tx::adapter::AppendMark::default(), rtdb_tx::adapter::AppendMark::default());

    let (applied, _) = submit(write.clone(), Some(generation), &sent).await.unwrap();
    assert!(matches!(applied.adapter, Some(Evidence::Applied { .. })));
    cell.reach(applied.system_time.0 + 1);
    let (erased, _) = submit(erase, None, &erasing).await.unwrap();
    assert!(sent.is_decided() && erasing.is_decided());
    let (_, current, _) = writer.speculative_head(Some(epoch), None).await.unwrap();
    assert_ne!(generation, current);
    let (replayed, _) = submit(write, Some(generation), &resent).await.unwrap();
    assert!(!resent.is_decided(), "a replay appends nothing");

    assert_eq!(replayed, Receipt { replayed: true, ..applied });
    assert_eq!(writer.speculative_head(Some(epoch), None).await.unwrap().2, erased.basis.position());
}

#[tokio::test]
async fn local_reservation_defers_a_candidate_until_the_holder_settles_and_replays_its_receipt() {
    use std::num::{NonZeroU32, NonZeroU64};
    use rtdb_typed::reservation::{AfterConflict, ChargingLimits, DecidingConflict, Footprint, StockLimit, Turn};
    use rtdb_tx::transact::GuardedWrite;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    writer.options.reservation_policy = crate::ReservationPolicy::Fixed(Some(ChargingLimits {
        attempt_lease_micros: NonZeroU64::new(10_000_000).unwrap(),
        stock: StockLimit { count: NonZeroU32::new(1).unwrap(), lease_micros: NonZeroU64::new(10_000_000).unwrap() },
    }));
    let earlier_predecessor = writer.head().cut().basis.position();
    writer.apply_transaction(&put(9, 9, "different predecessor")).await.unwrap();
    let head = writer.head();
    let basis = head.cut().basis;
    let incarnation = head.meta.incarnation_at(basis.position());
    let conflict_at = |attempt| AfterConflict::admitted(DecidingConflict {
        database: basis.database_id(), principal: PRINCIPAL, scope: [1; 32],
        incarnation, position: basis.position(), attempt: [attempt; 32], guard: 0,
    }, vec![Footprint::Predicate(absent(b"k").predicate().unwrap().clone())]);
    let deadline = Timestamp(head.cut().system_time.0 + 5_000_000);
    let issued = writer.redeem_local_conflict(epoch, conflict_at(4), deadline).await.unwrap();
    let repeated = writer.redeem_local_conflict(epoch, conflict_at(4), deadline).await.unwrap();
    assert_eq!(issued.ticket, repeated.ticket);
    assert_eq!((issued.count, issued.lease_micros), (repeated.count, repeated.lease_micros));
    let foreign = |attempt| AfterConflict::admitted(DecidingConflict {
        database: basis.database_id(), principal: [7; 32], scope: [1; 32],
        incarnation, position: basis.position(), attempt: [attempt; 32], guard: 0,
    }, vec![Footprint::Predicate(absent(b"k").predicate().unwrap().clone())]);
    let refused = writer.redeem_local_conflict(epoch, foreign(4), deadline).await.unwrap_err();
    assert_eq!(refused.code, rtdb_tx::errors::RESERVATION_REDEEMED, "another caller of the identity is refused, as at home");
    let new_attempt = writer.redeem_local_conflict(epoch, conflict_at(5), deadline).await.unwrap_err();
    assert_eq!(new_attempt.code, rtdb_tx::errors::RESERVATION_REDEEMED, "the same caller with a different attempt is refused, as at home");
    let before = writer.head().cut();
    let earlier = AfterConflict::admitted(DecidingConflict {
        database: basis.database_id(), principal: PRINCIPAL, scope: [1; 32],
        incarnation, position: earlier_predecessor, attempt: [6; 32], guard: 0,
    }, vec![Footprint::Predicate(absent(b"k").predicate().unwrap().clone())]);
    let full = writer.redeem_local_conflict(epoch, earlier, deadline).await.unwrap_err();
    assert_eq!(full.kind, Kind::Conflict(ConflictKind::ReservationStockExhausted(rtdb_value::error::ReservationStockExhaustion {
        stock: rtdb_value::error::ReservationStock::Count,
    })));
    assert_eq!(writer.head().cut(), before);
    let competing = GuardedWrite::adapter(
        [7; 32], submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"second")]),
    ).with_turn(Turn { attempt: None });
    let refusal = writer.apply_transaction(&competing).await.unwrap_err();
    assert_eq!(refusal.code, rtdb_tx::errors::RESERVATION_DEFERRED);
    assert_eq!(writer.head().cut(), before);

    let own = GuardedWrite::adapter(
        PRINCIPAL, submission(&cell, &writer, 2, vec![], vec![put_value(b"k", b"first")]),
    ).with_turn(Turn { attempt: Some(issued.ticket.clone()) });
    let settled = writer.apply_transaction(&own).await.unwrap();
    assert_eq!(writer.head().meta.reservation_register().reservations().count(), 0);
    cell.reach(settled.system_time.0 + 1);
    let later = writer.apply_transaction(&competing).await.unwrap();
    assert!(later.basis.position() > settled.basis.position());
    cell.reach(issued.lapse.0);
    let replayed = writer.apply_transaction(&own).await.unwrap();
    assert!(replayed.replayed);
    assert_eq!(replayed.basis, settled.basis);
    // A lost reply after the turn settled and lapsed replays the original grant, never a fresh turn (as at home).
    let again = writer.redeem_local_conflict(epoch, conflict_at(4), deadline).await.unwrap();
    assert_eq!(again.ticket, issued.ticket);
    assert_eq!(writer.head().meta.reservation_register().reservations().count(), 0, "the replay reopens no turn");
}

#[tokio::test]
async fn a_table_drop_yields_to_the_turn_of_another_caller() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    writer.options.reservation_policy = long_turns();
    let deadline = Timestamp(writer.head().cut().system_time.0 + 5_000_000);
    let conflict = conflict_over(&writer, b"k");
    writer.redeem_local_conflict(epoch, conflict, deadline).await.unwrap();
    let before = writer.head().cut();
    let drop = rtdb_tx::transact::GuardedWrite::adapter([7; 32], submission(&cell, &writer, 1, vec![], vec![drop_adapter_table()]));
    assert_eq!(writer.apply_transaction(&drop).await.unwrap_err().code, rtdb_tx::errors::RESERVATION_DEFERRED);
    assert_eq!(writer.head().cut(), before);
}

/// A conflict of [`PRINCIPAL`] at the head of `writer` over the adapter row `id`.
fn conflict_over(writer: &WriterCore, id: &[u8]) -> rtdb_typed::reservation::AfterConflict {
    use rtdb_typed::reservation::{AfterConflict, DecidingConflict, Footprint};

    let head = writer.head();
    let basis = head.cut().basis;
    AfterConflict::admitted(DecidingConflict {
        database: basis.database_id(), principal: PRINCIPAL, scope: [1; 32],
        incarnation: head.meta.incarnation_at(basis.position()), position: basis.position(), attempt: [4; 32], guard: 0,
    }, vec![Footprint::Predicate(absent(id).predicate().unwrap().clone())])
}

/// Longer than a write may be timed ahead of the clock.
fn short_turns() -> crate::ReservationPolicy { turns_of(10_000_000) }

fn long_turns() -> crate::ReservationPolicy { turns_of(3_600_000_000) }

fn turns_of(lease_micros: u64) -> crate::ReservationPolicy { stock_of(4, lease_micros) }

/// At most `turns` turns at once, each for `lease_micros` at most.
fn stock_of(turns: u32, lease_micros: u64) -> crate::ReservationPolicy {
    use std::num::{NonZeroU32, NonZeroU64};
    use rtdb_typed::reservation::{ChargingLimits, StockLimit};

    crate::ReservationPolicy::Fixed(Some(ChargingLimits {
        attempt_lease_micros: NonZeroU64::new(lease_micros).unwrap(),
        stock: StockLimit {
            count: NonZeroU32::new(turns).unwrap(), lease_micros: NonZeroU64::new(u64::from(turns) * lease_micros).unwrap(),
        },
    }))
}

/// A writer of node 2 with groups of `burst` records, whose clock has just passed the lapse of `turns` turns that no record
/// ends. Those turns take the whole stock. Answers also the clock before them.
async fn after_unrecorded_lapses(cell: &Cell, turns: u32, burst: usize) -> (WriterCore, i64) {
    use std::sync::atomic::Ordering;

    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(cell).await;
    writer.options.reservation_policy = stock_of(turns, 10_000_000);
    let mut last = 0;
    for turn in 0..turns {
        let conflict = conflict_over(&writer, &turn.to_be_bytes());
        let deadline = Timestamp(writer.head().cut().system_time.0 + 5_000_000);
        last = last.max(writer.redeem_local_conflict(epoch, conflict, deadline).await.unwrap().lapse.0);
        writer.apply_transaction(&put(97 + turn as u8, 97 + i64::from(turn), "moves the head")).await.unwrap();
    }
    drop(writer);
    let mut writer = cell.logs.writer_in_groups_of(DATABASE, 2, std::num::NonZeroUsize::new(burst).unwrap()).await.unwrap();
    writer.options.reservation_policy = stock_of(turns, 10_000_000);
    assert_eq!(writer.head().meta.reservation_register().reservations().count(), turns as usize);
    // Only the clock of this writer: the keepers have witnessed none of that time.
    let before = cell.time.swap(last, Ordering::SeqCst);
    assert!(before < last);
    (writer, before)
}

/// A grant follows the recorded end of every turn it does not count, however few records one group has: a successor whose
/// clock stands before those lapses finds the new turn alone.
#[tokio::test]
async fn a_successor_with_an_earlier_clock_counts_no_turn_that_a_grant_replaced() {
    for (burst, turns) in [(1, 1), (2, 2), (3, 2)] {
        let cell = Cell::new();
        let (mut writer, before) = after_unrecorded_lapses(&cell, turns, burst).await;
        let epoch = writer.authority().unwrap().epoch.0;
        let conflict = conflict_over(&writer, b"next");
        let deadline = Timestamp(cell.time.load(std::sync::atomic::Ordering::SeqCst) + 5_000_000);
        let grant = writer.redeem_local_conflict(epoch, conflict, deadline).await.unwrap();
        drop(writer);

        cell.time.store(before, std::sync::atomic::Ordering::SeqCst);
        let successor = cell.writer(DATABASE, 3).await;
        let head = successor.head();
        let register = head.meta.reservation_register();
        let held: Vec<_> = register.reservations().map(|(sequence, _)| sequence).collect();
        assert_eq!(held, [grant.ticket.sequence()], "{turns} ended turns before a grant, {burst} records in a group");
        assert_eq!(register.reservation_charges(Timestamp(before)).count(), 1);
    }
}

/// More ended turns than one redemption records: it records a part of them, answers busy and grants nothing. The next one
/// goes on.
#[tokio::test]
async fn a_grant_waits_until_the_end_of_every_turn_is_recorded() {
    let cell = Cell::new();
    let (mut writer, _) = after_unrecorded_lapses(&cell, 5, 1).await;
    let epoch = writer.authority().unwrap().epoch.0;
    let conflict = conflict_over(&writer, b"next");
    let deadline = Timestamp(cell.time.load(std::sync::atomic::Ordering::SeqCst) + 5_000_000);
    let busy = writer.redeem_local_conflict(epoch, conflict.clone(), deadline).await.unwrap_err();
    assert_eq!(busy.code, rtdb_tx::errors::RESERVATION_LAPSES);
    assert_eq!(writer.head().meta.reservation_register().reservations().count(), 1);
    let grant = writer.redeem_local_conflict(epoch, conflict, deadline).await.unwrap();
    let head = writer.head();
    let held: Vec<_> = head.meta.reservation_register().reservations().map(|(sequence, _)| sequence).collect();
    assert_eq!(held, [grant.ticket.sequence()]);
}

/// A turn that lapsed leaves the head before a root is cut, and its holder learns the same from a writer that opened from
/// that root: a late commit is refused, and a repeated redemption answers the original grant.
#[tokio::test]
async fn a_root_holds_no_lapsed_turn_and_a_writer_opened_from_it_still_refuses_and_replays() {
    use rtdb_typed::reservation::Turn;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    writer.options.reservation_policy = short_turns();
    let mut grants = Vec::new();
    for id in [b"a", b"b"] {
        let conflict = conflict_over(&writer, id);
        let deadline = Timestamp(writer.head().cut().system_time.0 + 5_000_000);
        grants.push((conflict.clone(), writer.redeem_local_conflict(epoch, conflict, deadline).await.unwrap()));
        writer.apply_transaction(&put(id[0], i64::from(id[0]), "moves the head")).await.unwrap();
    }
    writer.forks().retained_root(None).await.unwrap();
    assert_eq!(writer.head().meta.reservation_register().reservations().count(), 2, "a live turn keeps its footprint");
    assert_eq!(writer.flush_writer().flush().await.unwrap(), None, "a live turn owes no root");

    cell.reach(grants.iter().map(|(_, grant)| grant.lapse.0).max().unwrap());
    writer.flush_writer().flush().await.unwrap().expect("a quiet writer replaces the root that holds the lapsed turns");
    assert_eq!(writer.head().meta.reservation_register().reservations().count(), 0, "every lapsed turn left, not one");
    assert!(!writer.root_holds_lapsed_turn().unwrap());
    assert_eq!(writer.flush_writer().flush().await.unwrap(), None, "one root suffices");
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    drop(writer);

    let mut writer = cell.writer(DATABASE, 2).await;
    writer.options.reservation_policy = short_turns();
    let epoch = writer.authority().unwrap().epoch.0;
    for (retry, (conflict, grant)) in (1..).zip(grants) {
        let before = writer.head().cut();
        let late = rtdb_tx::transact::GuardedWrite::adapter(
            PRINCIPAL, submission(&cell, &writer, retry, vec![], vec![put_value(b"k", b"late")]),
        ).with_turn(Turn { attempt: Some(grant.ticket.clone()) });
        assert_eq!(writer.apply_transaction(&late).await.unwrap_err().code, rtdb_tx::errors::RESERVATION_EXPIRED);
        let again = writer.redeem_local_conflict(epoch, conflict, grant.lapse).await.unwrap();
        assert_eq!((again.ticket, again.lapse, again.lease_micros), (grant.ticket, grant.lapse, grant.lease_micros));
        assert_eq!(writer.head().cut(), before, "neither answer writes");
    }
}

/// Three collections, each after the claims of the uploads before it have lapsed. A replaced file goes only then, since its
/// writer lives.
async fn collect_past_uploads(cell: &Cell, log: &rtdb_log::DatabaseLog) {
    let lapse = i64::try_from(crate::pipeline::flush::WRITER_UPLOAD_LEASE.as_micros()).unwrap() + CLOCK_BOUND;
    for _ in 0..3 {
        cell.at(cell.time.load(std::sync::atomic::Ordering::SeqCst) + lapse);
        Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(log).await.unwrap();
    }
}

/// A quiet database: the root cut after the erase holds a turn from before it, and nothing is ever written again. The erase
/// is not reported complete until the member published a root past the lapse and collection deleted the older one.
#[tokio::test]
async fn an_erase_waits_for_a_root_without_a_turn_from_before_it_on_a_quiet_database() {
    use rtdb_erasure::{ImageStanding, ImagesHeld};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    writer.options.reservation_policy = short_turns();
    let subject = submission(&cell, &writer, 1, vec![], vec![put_unit(b"subject", b"erase", UNIT)]);
    submit(&mut writer, epoch, subject).await;
    let conflict = conflict_over(&writer, b"other");
    let deadline = Timestamp(writer.head().cut().system_time.0 + 5_000_000);
    let grant = writer.redeem_local_conflict(epoch, conflict, deadline).await.unwrap();
    let erase = submission(&cell, &writer, 2, vec![], vec![erase_unit(UNIT)]);
    submit(&mut writer, epoch, erase).await;
    writer.forks().retained_root(None).await.unwrap();
    let collector = || rtdb_erasure::Collector::over(&cell.passes, cell.keeper_time(DATABASE));
    let (position, _) = collector().run_erasures(DATABASE).await.unwrap().into_iter().next().unwrap();
    assert!(writer.head().meta.reservation_register().holds_turn_from(position));
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    drop(writer);

    let log = cell.logs.observer(DATABASE);
    let collect = async || collect_past_uploads(&cell, &log).await;
    collect().await;
    assert!(cell.time.load(std::sync::atomic::Ordering::SeqCst) > grant.lapse.0);
    let standing = collector().review_images(&log, DATABASE, position).await.unwrap();
    assert!(matches!(standing, ImageStanding::Owed { held: ImagesHeld::Turns { current: true }, .. }), "{standing:?}");

    // What the review's driver does: a wake, a park, and collection.
    let mut woken = cell.writer(DATABASE, 2).await;
    let parked = woken.seat_lifecycle().park_cold().await.unwrap();
    woken.seat_lifecycle().seal_parked(parked).await.unwrap();
    assert_eq!(woken.head().meta.reservation_register().reservations().count(), 0, "a park records the lapse too");
    collect().await;
    assert_eq!(collector().review_images(&log, DATABASE, position).await.unwrap(), ImageStanding::Settled);
}

fn suspended_at(writer_epoch: u64, position: u64) -> crate::SeatGrant {
    crate::SeatGrant::from_admission(crate::WriterAdmission::Suspended {
        scope: crate::ScopeRef { database_id: rtdb_store::register::Db(DATABASE), writer_epoch },
        fence: Some(rtdb_value::coord::SuspensionFence { at: rtdb_value::coord::Lsn(position), version: rtdb_value::coord::Version(position), time_micros: None }),
        retired_through: 0,
    })
}

/// An older server takes the lapse of a turn for more than erasure, and its park would block the resume for good. So a
/// suspended writer records none. It still flushes and parks, tells the operator, and the first flush after the resume
/// records the lapse.
#[tokio::test]
async fn a_suspended_database_leaves_a_lapsed_turn_for_the_first_flush_after_its_resume() {
    use rtdb_format::log_record::{ContinuingRecord, reservation::{ReservationEvent, ReservationRecord}};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    writer.options.reservation_policy = short_turns();
    let conflict = conflict_over(&writer, b"other");
    let deadline = Timestamp(writer.head().cut().system_time.0 + 5_000_000);
    let grant = writer.redeem_local_conflict(epoch, conflict, deadline).await.unwrap();
    writer.forks().retained_root(None).await.unwrap();
    let fence = writer.head().cut().basis.position();
    drop(writer);

    cell.reach(grant.lapse.0);
    let left = || cell.incidents.count(crate::incidents::SUSPENSION_LAPSE_LEFT_TOTAL);
    let before = left();
    let mut suspended = cell.writer_with_grant(DATABASE, 2, suspended_at(epoch, fence)).await;
    suspended.flush_writer().flush().await.unwrap();
    assert_eq!(suspended.head().meta.reservation_register().reservations().count(), 1, "the turn stays");
    assert!(left() > before, "an operator learns that a purge can wait for the resume");
    let authority = suspended.authority().unwrap();
    let lapse = ContinuingRecord::Reservation(ReservationRecord { sequence: grant.ticket.sequence(), event: ReservationEvent::Lapsed });
    let refused = suspended.writes().append_control(authority, lapse).await.unwrap_err();
    assert_eq!(refused.code.name, rtdb_value::error::SUSPENDED, "no other path records it either");
    let parked = suspended.seat_lifecycle().park_cold().await.unwrap();
    assert_eq!(parked.non_erase_at, None);
    suspended.seat_lifecycle().seal_parked(parked).await.unwrap();
    drop(suspended);

    let mut resumed = cell.writer(DATABASE, 3).await;
    resumed.flush_writer().flush().await.unwrap().expect("a root replaces the one that holds the lapsed turn");
    assert_eq!(resumed.head().meta.reservation_register().reservations().count(), 0);
    assert!(!resumed.root_holds_lapsed_turn().unwrap());
}

/// A suspension never blocks an erase, one that its client ordered under a dedicated turn included. The record is the plain
/// erase, and the turn stays until it lapses.
#[tokio::test]
async fn an_erase_under_a_dedicated_turn_passes_a_suspension_and_leaves_the_turn_to_lapse() {
    use rtdb_typed::reservation::Turn;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    writer.options.reservation_policy = long_turns();
    let first = submission(&cell, &writer, 1, vec![], vec![put_unit(b"subject", b"erase", UNIT)]);
    submit(&mut writer, epoch, first).await;
    let conflict = conflict_over(&writer, b"other");
    let deadline = Timestamp(writer.head().cut().system_time.0 + 60_000_000);
    let grant = writer.redeem_local_conflict(epoch, conflict, deadline).await.unwrap();
    writer.forks().retained_root(None).await.unwrap();
    let fence = writer.head().cut().basis.position();
    drop(writer);

    let mut suspended = cell.writer_with_grant(DATABASE, 2, suspended_at(epoch, fence)).await;
    suspended.options.reservation_policy = long_turns();
    let ticketed = |write| rtdb_tx::transact::GuardedWrite::adapter(PRINCIPAL, write)
        .with_turn(Turn { attempt: Some(grant.ticket.clone()) });
    let erase = ticketed(submission(&cell, &suspended, 2, vec![], vec![erase_unit(UNIT)]));
    let erased = cell.erase(&mut suspended, &erase).await.unwrap();
    assert!(matches!(erased.adapter, Some(Evidence::Applied { .. })) && !erased.replayed, "{erased:?}");
    assert!(cell.erase(&mut suspended, &erase).await.unwrap().replayed, "a retry reads its receipt");
    assert_eq!(suspended.head().meta.reservation_register().reservations().count(), 1);
    let write = ticketed(submission(&cell, &suspended, 3, vec![], vec![put_value(b"k", b"v")]));
    assert_eq!(suspended.apply_transaction(&write).await.unwrap_err().code.name, rtdb_value::error::SUSPENDED);
    let head = suspended.require_prefix().unwrap().head;
    assert_eq!(suspended.write_view().non_erase_through(head).await.unwrap(), None);
    let parked = suspended.seat_lifecycle().park_cold().await.unwrap();
    suspended.seat_lifecycle().seal_parked(parked).await.unwrap();
    drop(suspended);

    let mut resumed = cell.writer(DATABASE, 3).await;
    resumed.options.reservation_policy = long_turns();
    let turns = |writer: &WriterCore| writer.head().meta.reservation_register().reservations().count();
    let before = resumed.require_prefix().unwrap().head;
    assert!(cell.erase(&mut resumed, &erase).await.unwrap().replayed, "the erase is not applied again after the resume");
    assert_eq!((resumed.require_prefix().unwrap().head, turns(&resumed)), (before, 1), "a retry writes nothing and ends no turn");
    let write = ticketed(submission(&cell, &resumed, 4, vec![], vec![put_value(b"k", b"v")]));
    assert!(!resumed.apply_transaction(&write).await.unwrap().replayed);
    assert_eq!(turns(&resumed), 0, "the next commit under the ticket ends the turn");
    let late = ticketed(submission(&cell, &resumed, 5, vec![], vec![put_value(b"k", b"w")]));
    assert_eq!(resumed.apply_transaction(&late).await.unwrap_err().code.name, rtdb_tx::errors::RESERVATION_INVALID.name);
    assert!(cell.erase(&mut resumed, &erase).await.unwrap().replayed, "an ended turn does not hide the receipt");
}

/// A live history pin from before an erase holds no erase: the member parks, collection runs, and the review settles while
/// the pin still stands. So no alert may send an operator to release one.
#[tokio::test]
async fn a_live_pin_from_before_an_erase_does_not_hold_its_review() {
    use rtdb_erasure::ImageStanding;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let subject = submission(&cell, &writer, 1, vec![], vec![put_unit(b"subject", b"erase", UNIT)]);
    submit(&mut writer, epoch, subject).await;
    writer.forks().retained_root(None).await.unwrap();
    let before = writer.head().cut().system_time;
    writer.forks().pin_time("audit", before, Timestamp(before.0 + 3_600_000_000)).await.unwrap();
    cell.reach(before.0 + 1_000);
    let erase = submission(&cell, &writer, 2, vec![], vec![erase_unit(UNIT)]);
    submit(&mut writer, epoch, erase).await;
    writer.forks().retained_root(None).await.unwrap();
    let collector = || rtdb_erasure::Collector::over(&cell.passes, cell.keeper_time(DATABASE));
    let (position, _) = collector().run_erasures(DATABASE).await.unwrap().into_iter().next().unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let log = cell.logs.observer(DATABASE);
    collect_past_uploads(&cell, &log).await;

    let now = Timestamp(cell.time.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(writer.head().meta.live_pins(Some(rtdb_value::lapse::WitnessedLower::from_persisted_widened(now))).count(), 1, "the pin still stands");
    assert_eq!(collector().root_holders(DATABASE, DATABASE, position).await.unwrap(), Default::default());
    assert_eq!(collector().review_images(&log, DATABASE, position).await.unwrap(), ImageStanding::Settled);
}

/// A census group spells the place of an erased row. The erase waits while no live row is there, and settles once a row is
/// put there again: the place then belongs to live data.
#[tokio::test]
async fn a_census_group_that_spells_an_erased_place_holds_the_erase_until_a_live_row_is_there() {
    use rtdb_erasure::{ImageStanding, ImagesHeld};
    use rtdb_value::census::CensusRegister;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    writer.edit_census_register(CensusRegister::new(2, vec![adapter_group("vip", places(&[b"ada"]))]).unwrap()).await.unwrap();
    let subject = submission(&cell, &writer, 1, vec![], vec![put_in_family(b"ada", b"erase", &[UNIT])]);
    submit(&mut writer, epoch, subject).await;
    let erase = submission(&cell, &writer, 2, vec![], vec![erase_unit(UNIT)]);
    submit(&mut writer, epoch, erase).await;
    writer.forks().retained_root(None).await.unwrap();
    let collector = || rtdb_erasure::Collector::over(&cell.passes, cell.keeper_time(DATABASE));
    let (position, _) = collector().run_erasures(DATABASE).await.unwrap().into_iter().next().unwrap();
    let log = cell.logs.observer(DATABASE);
    let collect = async || collect_past_uploads(&cell, &log).await;
    collect().await;
    let ImageStanding::Owed { held, .. } = collector().review_images(&log, DATABASE, position).await.unwrap() else {
        panic!("the group spells the place of the erased row");
    };
    assert_eq!(held, ImagesHeld::CensusKey { entries: [rtdb_erasure::CensusEntry::Group("vip".into())].into() });

    let again = submission(&cell, &writer, 3, vec![], vec![put_in_family(b"ada", b"again", &[])]);
    submit(&mut writer, epoch, again).await;
    writer.forks().retained_root(None).await.unwrap();
    collect().await;
    assert_eq!(collector().review_images(&log, DATABASE, position).await.unwrap(), ImageStanding::Settled);
}

/// Two census counters name the keys of rows an erase by unit reached. One row lost its every version, and holds the erase
/// until a live row has its key again. The other keeps a version the erase did not name, from before it, and holds nothing.
#[tokio::test]
async fn a_counter_on_a_row_that_an_erase_by_unit_emptied_holds_the_erase_until_a_live_row_has_the_key() {
    use rtdb_erasure::{ImageStanding, ImagesHeld};
    use rtdb_value::census::{CensusCounter, CensusRegister};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let counter = |name: &str, key: &[u8]| CensusCounter {
        name: name.into(), table: adapter_table().table_ref(), key: adapter_key(key), field: COUNTER_FIELD.into(),
    };
    let register = CensusRegister::with_counters(2, Vec::new(), vec![counter("emptied", b"gone"), counter("reduced", b"kept")]).unwrap();
    writer.edit_census_register(register).await.unwrap();
    let rows = submission(&cell, &writer, 1, vec![], vec![put_unit(b"gone", b"erase", UNIT), put_unit(b"kept", b"erase", UNIT)]);
    submit(&mut writer, epoch, rows).await;
    let released = submission(&cell, &writer, 2, vec![], vec![put_value(b"kept", b"free")]);
    submit(&mut writer, epoch, released).await;
    let erase = submission(&cell, &writer, 3, vec![], vec![erase_unit(UNIT)]);
    submit(&mut writer, epoch, erase).await;
    assert_eq!(adapter_rows(&writer).await, [(b"kept".to_vec(), b"free".to_vec())]);
    writer.forks().retained_root(None).await.unwrap();
    let collector = || rtdb_erasure::Collector::over(&cell.passes, cell.keeper_time(DATABASE));
    let (position, _) = collector().run_erasures(DATABASE).await.unwrap().into_iter().next().unwrap();
    let log = cell.logs.observer(DATABASE);
    let collect = async || collect_past_uploads(&cell, &log).await;
    collect().await;
    let ImageStanding::Owed { held, erase_by, .. } = collector().review_images(&log, DATABASE, position).await.unwrap() else {
        panic!("a counter names the key of a row that has no version left");
    };
    assert_eq!(held, ImagesHeld::CensusKey { entries: [rtdb_erasure::CensusEntry::Counter("emptied".into())].into() });
    let alert = collector().raise_images_held(DATABASE, position, DATABASE, erase_by, held, None).await.to_string();
    assert!(alert.contains("emptied") && !alert.contains("reduced"), "the late alert names the counter to drop: {alert}");

    let again = submission(&cell, &writer, 4, vec![], vec![put_value(b"gone", b"again")]);
    submit(&mut writer, epoch, again).await;
    writer.forks().retained_root(None).await.unwrap();
    collect().await;
    assert_eq!(collector().review_images(&log, DATABASE, position).await.unwrap(), ImageStanding::Settled);
}

/// An operator drops a counter on an erased row between the erase and its purge, with one register edit. The erase waits
/// while a cut below the edit is readable, and settles once the history floor passed it. No second edit is made.
#[tokio::test]
async fn one_register_edit_ends_the_wait_of_an_erase_once_the_history_floor_passed_it() {
    use rtdb_erasure::{ImageStanding, ImagesHeld};
    use rtdb_value::census::{CensusCounter, CensusRegister};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let counter = CensusCounter {
        name: "gone".into(), table: adapter_table().table_ref(), key: adapter_key(b"gone"), field: COUNTER_FIELD.into(),
    };
    writer.edit_census_register(CensusRegister::with_counters(2, Vec::new(), vec![counter]).unwrap()).await.unwrap();
    let row = submission(&cell, &writer, 1, vec![], vec![put_unit(b"gone", b"erase", UNIT)]);
    submit(&mut writer, epoch, row).await;
    let erase = submission(&cell, &writer, 2, vec![], vec![erase_unit(UNIT)]);
    submit(&mut writer, epoch, erase).await;
    writer.forks().retained_root(None).await.unwrap();
    let collector = || rtdb_erasure::Collector::over(&cell.passes, cell.keeper_time(DATABASE));
    let (position, _) = collector().run_erasures(DATABASE).await.unwrap().into_iter().next().unwrap();
    let log = cell.logs.observer(DATABASE);
    let collect = async || collect_past_uploads(&cell, &log).await;

    writer.edit_census_register(CensusRegister::with_counters(3, Vec::new(), Vec::new()).unwrap()).await.unwrap();
    writer.forks().retained_root(None).await.unwrap();
    collect().await;
    let ImageStanding::Owed { held, .. } = collector().review_images(&log, DATABASE, position).await.unwrap() else {
        panic!("a cut below the edit still reads the replaced declaration");
    };
    assert_eq!(held, ImagesHeld::CensusKey { entries: [rtdb_erasure::CensusEntry::Counter("gone".into())].into() });

    let later = submission(&cell, &writer, 3, vec![], vec![put_value(b"other", b"free")]);
    submit(&mut writer, epoch, later).await;
    let passed = writer.head().cut().basis.position();
    writer.raise_floor(passed).await.unwrap();
    assert!(writer.head().meta.census_declarations().all(|declaration| declaration.counters().is_empty()));
    collect().await;
    assert_eq!(collector().review_images(&log, DATABASE, position).await.unwrap(), ImageStanding::Settled);
}

/// Two conflicts over an erased row, one decided just below the erase and one at it. The first is redeemed after the erase
/// for a turn that names tables only: the erased place is in no root and no later footprint, the review settles while the
/// turn lives, its holder commits, and another writer of the table waits. The second keeps its own footprint.
#[tokio::test]
async fn a_conflict_from_before_an_erase_redeems_for_a_turn_that_names_no_key() {
    use rtdb_erasure::ImageStanding;
    use rtdb_typed::reservation::Turn;
    use rtdb_tx::transact::GuardedWrite;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    // The turn outlives the collections below.
    writer.options.reservation_policy = long_turns();
    let subject = submission(&cell, &writer, 1, vec![], vec![put_unit(b"subject", b"erase", UNIT)]);
    submit(&mut writer, epoch, subject).await;
    let before = conflict_over(&writer, b"subject");
    let erase = submission(&cell, &writer, 2, vec![], vec![erase_unit(UNIT)]);
    submit(&mut writer, epoch, erase).await;
    let erased = writer.head().cut().basis.position();
    let at = conflict_over(&writer, b"subject");
    assert!(before.deciding().unwrap().predecessor < erased);
    assert_eq!(at.deciding().unwrap().predecessor, erased);

    let deadline = Timestamp(i64::MAX);
    let grant = writer.redeem_local_conflict(epoch, before.clone(), deadline).await.unwrap();
    let spells = |writer: &WriterCore, sequence| writer.head().meta.reservation_register().reservations()
        .find(|(held, _)| *held == sequence).unwrap().1.footprint.windows(7).any(|window| window == b"subject");
    assert!(!spells(&writer, grant.ticket.sequence()));
    let again = writer.redeem_local_conflict(epoch, before, deadline).await.unwrap();
    assert_eq!(again.ticket, grant.ticket);

    let other = GuardedWrite::adapter([7; 32], submission(&cell, &writer, 3, vec![], vec![put_value(b"other", b"waits")]))
        .with_turn(Turn { attempt: None });
    assert_eq!(writer.apply_transaction(&other).await.unwrap_err().code, rtdb_tx::errors::RESERVATION_DEFERRED);
    let own = GuardedWrite::adapter(PRINCIPAL, submission(&cell, &writer, 4, vec![], vec![put_value(b"mine", b"commits")]))
        .with_turn(Turn { attempt: Some(grant.ticket.clone()) });

    writer.forks().retained_root(None).await.unwrap();
    let log = cell.logs.observer(DATABASE);
    let collector = || rtdb_erasure::Collector::over(&cell.passes, cell.keeper_time(DATABASE));
    let (position, _) = collector().run_erasures(DATABASE).await.unwrap().into_iter().next().unwrap();
    assert_eq!(position, erased);
    collect_past_uploads(&cell, &log).await;
    assert!(cell.time.load(std::sync::atomic::Ordering::SeqCst) < grant.lapse.0);
    assert!(!writer.head().meta.reservation_register().holds_turn_from(position));
    assert_eq!(collector().review_images(&log, DATABASE, position).await.unwrap(), ImageStanding::Settled);

    writer.apply_transaction(&own).await.unwrap();
    let exact = writer.redeem_local_conflict(epoch, at, deadline).await.unwrap();
    assert!(spells(&writer, exact.ticket.sequence()), "a conflict decided at the erase already read past it");
}

/// An issuer's erase reaches a fork as a mask in the fork's log, which moves no row cut. A conflict the fork decided before
/// the mask is redeemed after it for a turn that names no key and still holds the table. One decided after a later write
/// keeps its own footprint.
#[tokio::test(start_paused = true)]
async fn a_conflict_from_before_an_inherited_erase_redeems_for_a_turn_that_names_no_key() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;
    use rtdb_tx::transact::GuardedWrite;
    use rtdb_typed::reservation::Turn;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut parent, parent_epoch) = writer_with_history(&cell).await;
    let subject = submission(&cell, &parent, 1, vec![], vec![put_unit(b"subject", b"erase", UNIT)]);
    submit(&mut parent, parent_epoch, subject).await;
    let (mut child, epoch) = forked_writer(&cell, &mut parent, CHILD, ForkFrom::Head).await;
    child.options.reservation_policy = long_turns();
    let own = submission(&cell, &child, 2, vec![], vec![put_value(b"own", b"value")]);
    submit(&mut child, epoch, own).await;
    end_idle_hold(&child).await;
    let erase = submission(&cell, &parent, 3, vec![], vec![erase_unit(UNIT)]);
    submit(&mut parent, parent_epoch, erase).await;
    child.erasure_work().hold_family_closure().await.unwrap();

    let before = conflict_over(&child, b"subject");
    let predecessor = before.deciding().unwrap().predecessor;
    assert!(!child.head().reflects_erase_above(predecessor), "the fork resolved the erase and has not recorded its mask");
    assert!(child.apply_lineage_masks().await.unwrap());
    assert!(!child.head().has_erase_above(predecessor), "the fork erased nothing itself");
    assert!(child.head().reflects_erase_above(predecessor));

    let deadline = Timestamp(i64::MAX);
    let spells = |writer: &WriterCore, sequence| writer.head().meta.reservation_register().reservations()
        .find(|(held, _)| *held == sequence).unwrap().1.footprint.windows(7).any(|window| window == b"subject");
    let grant = child.redeem_local_conflict(epoch, before, deadline).await.unwrap();
    assert!(!spells(&child, grant.ticket.sequence()));
    let other = GuardedWrite::adapter([7; 32], submission(&cell, &child, 4, vec![], vec![put_value(b"other", b"waits")]))
        .with_turn(Turn { attempt: None });
    assert_eq!(child.apply_transaction(&other).await.unwrap_err().code, rtdb_tx::errors::RESERVATION_DEFERRED);
    let held = GuardedWrite::adapter(PRINCIPAL, submission(&cell, &child, 5, vec![], vec![put_value(b"mine", b"commits")]))
        .with_turn(Turn { attempt: Some(grant.ticket.clone()) });
    child.apply_transaction(&held).await.unwrap();

    let after = conflict_over(&child, b"subject");
    let exact = child.redeem_local_conflict(epoch, after, deadline).await.unwrap();
    assert!(spells(&child, exact.ticket.sequence()), "a conflict decided above the mask already read past it");
}

#[tokio::test]
async fn fenced_submit_replays_in_the_current_incarnation_or_leaves_prior_use_unknown() {
    use rtdb_tx::transact::FencePremises;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let incarnation = writer.head().meta.fence_incarnation();
    let fenced = |submit| GuardedWrite::adapter(PRINCIPAL, submit)
        .with_fence_premises(FencePremises { claims: Vec::new(), expected_incarnation: Some(incarnation) }).unwrap();
    let request = fenced(submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"kept")]));
    let original = writer.apply_transaction(&request).await.unwrap();
    assert!(matches!(&original.adapter, Some(Evidence::Applied { .. })));

    let undone = submission(&cell, &writer, 2, vec![], vec![put_value(b"k", b"undone")]);
    submit(&mut writer, epoch, undone).await;
    cell.reach(original.system_time.0 + 1_000);
    writer.forks().restore_to(original.system_time).await.unwrap();
    let before = writer.head().cut();
    assert_ne!(writer.head().meta.fence_incarnation(), incarnation);

    let replay = writer.apply_transaction(&request).await.unwrap();
    assert!(replay.replayed);
    assert_eq!((replay.basis, replay.system_time, replay.adapter), (original.basis, original.system_time, original.adapter));
    assert_eq!(writer.head().cut(), before);

    let vacant = fenced(submission(&cell, &writer, 3, vec![], vec![put_value(b"k", b"vacant")]));
    let refusal = writer.apply_transaction(&vacant).await.unwrap().adapter.unwrap();
    assert_eq!(refusal, Evidence::Unrecorded(Refusal::IncarnationChanged));
    assert!(refusal.prior_use_unknown());
    assert_eq!(writer.head().cut(), before);
}

/// H1 to H3 and H5 (Phase 5 lane 08, unrun): a key whose receipt any of two nested restores undid is never applied again,
/// before and after every capped file is rewritten and after a reopen, and its answer names its recorded position. Control: a
/// key at the last cap replays, and a key never used applies.
#[tokio::test]
async fn an_undone_key_stays_used_through_nested_restores_and_compaction() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let mut requests = Vec::new();
    let mut receipts = Vec::new();
    for retry in 2..=4 {
        let request = submission(&cell, &writer, retry, vec![], vec![put_value(&[retry], b"first line")]);
        receipts.push(submit(&mut writer, epoch, request.clone()).await);
        requests.push(request);
    }
    // To the second write: the third is undone.
    cell.reach(receipts[2].system_time.0 + 1_000);
    writer.forks().restore_to(receipts[1].system_time).await.unwrap();
    let between = submission(&cell, &writer, 5, vec![], vec![put_value(&[5], b"second line")]);
    receipts.push(submit(&mut writer, epoch, between.clone()).await);
    requests.push(between);
    // To the first write: the second, and the one between the two restores, are undone as well.
    cell.reach(receipts[3].system_time.0 + 1_000);
    writer.forks().restore_to(receipts[0].system_time).await.unwrap();

    for rewritten in [false, true] {
        if rewritten {
            materialize(&cell, DATABASE, &mut writer, 200).await;
            assert!(writer.head().meta.fork_caps().is_empty());
            drop(writer);
            writer = cell.writer(DATABASE, 1).await;
        }
        let before = writer.head().cut();
        for (request, recorded) in requests.iter().zip(&receipts).skip(1) {
            let wanted = rtdb_tx::transact::ReceiptMatch::AdapterFingerprint(
                rtdb_tx::adapter::submit_fingerprint(request, &Default::default(), None, None).unwrap(),
            );
            let masked = writer.writes().anchored_receipt(
                &recorded.key, None, rtdb_value::id::Place::Home, wanted,
            ).await.unwrap_err();
            assert_eq!(masked.code, rtdb_tx::ledger::retry_unverifiable(recorded.basis.position()).code);
            let answer = submit(&mut writer, epoch, request.clone()).await;
            assert_eq!(answer.adapter, Some(Evidence::Unrecorded(Refusal::RetryUnverifiable { position: recorded.basis.version() })),
                "rewritten: {rewritten}");
            let (_, frame) = writer.write_view().submit_seal(answer, CommitRequirement::Standard).await.unwrap();
            frame_sealed_exactly(frame, recorded.basis.position());
        }
        let kept = submit(&mut writer, epoch, requests[0].clone()).await;
        assert!(kept.replayed);
        assert_eq!((kept.basis, &kept.adapter), (receipts[0].basis, &receipts[0].adapter));
        assert_eq!(writer.head().cut(), before, "no retry decided anything");
    }
    let fresh = submission(&cell, &writer, 6, vec![], vec![put_value(&[6], b"never used")]);
    assert!(matches!(submit(&mut writer, epoch, fresh).await.adapter, Some(Evidence::Applied { .. })));
}

#[tokio::test]
async fn a_restored_ticket_replays_its_surviving_receipt_without_spending_a_turn() {
    use std::num::{NonZeroU32, NonZeroU64};
    use rtdb_typed::reservation::{AfterConflict, ChargingLimits, DecidingConflict, Footprint, StockLimit, Turn};
    use rtdb_value::error::OutcomeEffect;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let stock = StockLimit { count: NonZeroU32::new(1).unwrap(), lease_micros: NonZeroU64::new(10_000_000).unwrap() };
    writer.options.reservation_policy = crate::ReservationPolicy::Fixed(Some(ChargingLimits { attempt_lease_micros: stock.lease_micros, stock }));
    let head = writer.head().cut();
    let conflict = AfterConflict::admitted(DecidingConflict {
        database: head.basis.database_id(), principal: PRINCIPAL, scope: [1; 32],
        incarnation: writer.head().meta.incarnation_at(head.basis.position()), position: head.basis.position(),
        attempt: [4; 32], guard: 0,
    }, vec![Footprint::Predicate(absent(b"k").predicate().unwrap().clone())]);
    let grant = writer.redeem_local_conflict(epoch, conflict.clone(), Timestamp(head.system_time.0 + 10_000_000)).await.unwrap();
    let ticketed = |write| GuardedWrite::adapter(PRINCIPAL, write).with_turn(Turn { attempt: Some(grant.ticket.clone()) });
    let request = ticketed(submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"kept")]));
    let kept = writer.apply_transaction(&request).await.unwrap();
    assert!(matches!(&kept.adapter, Some(Evidence::Applied { .. })));

    let undone = submission(&cell, &writer, 2, vec![], vec![put_value(b"k", b"undone")]);
    submit(&mut writer, epoch, undone).await;
    cell.reach(kept.system_time.0 + 2_000);
    writer.forks().restore_to(kept.system_time).await.unwrap();
    let restored = writer.head();
    let before = restored.cut();
    let book = restored.meta.reservation_register().clone();
    let marker = restored.incarnation();
    assert_eq!(Some(Version(marker)), restored.meta.last_restore_marker());
    assert!(restored.ordering_position() >= marker);
    assert!(before.basis.position() < marker);
    assert!(grant.ticket.sequence() <= marker);
    assert!(before.system_time < grant.lapse);

    let replay = writer.apply_transaction(&request).await.unwrap();
    assert!(replay.replayed);
    assert_eq!((replay.basis, replay.system_time, replay.adapter), (kept.basis, kept.system_time, kept.adapter));
    let vacant = ticketed(submission(&cell, &writer, 3, vec![], vec![put_value(b"k", b"vacant")]));
    let refused = writer.apply_transaction(&vacant).await.unwrap_err();
    assert_eq!(refused.code, rtdb_tx::errors::RESERVATION_RESTORED);
    assert_eq!(refused.effect(), OutcomeEffect::MayHaveApplied);
    assert_eq!(refused.context.get("restored-marker").and_then(|at| at.as_u64()), Some(marker));
    assert_eq!(writer.head().cut(), before);
    assert_eq!(writer.head().meta.reservation_register(), &book);

    let redemption = writer.redeem_local_conflict(epoch, conflict, Timestamp(before.system_time.0 + 10_000_000)).await.unwrap_err();
    assert_eq!(redemption.code, rtdb_tx::errors::RESERVATION_RESTORED);
    assert_eq!(redemption.effect(), OutcomeEffect::NotApplied);
    assert_eq!(redemption.context.get("restored-marker").and_then(|at| at.as_u64()), Some(marker));
    let renewed = AfterConflict::admitted(DecidingConflict {
        database: before.basis.database_id(), principal: PRINCIPAL, scope: [1; 32],
        incarnation: marker, position: restored.ordering_position(), attempt: [6; 32], guard: 0,
    }, vec![Footprint::Predicate(absent(b"k").predicate().unwrap().clone())]);
    let fresh = writer.redeem_local_conflict(epoch, renewed, Timestamp(before.system_time.0 + 10_000_000)).await.unwrap();
    assert!(fresh.ticket.sequence() > marker);
}

#[tokio::test]
async fn publish_judges_generations_at_decision_and_replays_without_a_lease() {
    use crate::publication::PublicationAdmission;
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
    use rtdb_typed::generation_floor::GenerationLease;
    use rtdb_value::unit_digest::GenerationUnit;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, _epoch) = writer_with_history(&cell).await;
    let binding = writer.writes().adapter_writer().await.unwrap();
    let admission = PublicationAdmission { writer: binding, grant: None, request: None };
    let id = PublicationId { database: binding.db_log, principal: PRINCIPAL, key: rtdb_value::retry_identity::RetryIdentity::perpetual([81; 16]).unwrap() };
    let key = PartKey { cell: PartCell::HOME, name: b"wrapped".to_vec() };
    let unit = GenerationUnit { protection: [8; 32], generation: 1 };
    let part = Part::new(vec![], vec![put_unit(b"id", b"sealed", &unit.to_unit())], None).unwrap();
    let staged = writer.stage_publication_part(admission, &id, key, None, part, 8192).await.unwrap();
    let publish = async |writer: &mut WriterCore, lease| {
        writer.publish_publication_ordered(admission, &id, staged.manifest, None, None,
            DecisionVisibility::unrestricted(), Default::default(), false, None, None, lease, Default::default(), None).await
    };
    let lease = |until| Some(GenerationLease::new([1; 16], 4, Timestamp(until), [unit]).unwrap());
    let expired = publish(&mut writer, lease(0)).await.unwrap();
    assert!(matches!(expired.adapter, Some(Evidence::Unrecorded(_))));
    assert!(adapter_rows(&writer).await.is_empty());
    let applied = publish(&mut writer, lease(i64::MAX - 1)).await.unwrap();
    assert!(matches!(applied.adapter, Some(Evidence::Applied { .. })));
    let replay = publish(&mut writer, None).await.unwrap();
    assert!(replay.replayed);
    assert_eq!(applied.basis, replay.basis);
    assert_eq!(applied.adapter, replay.adapter);
}

/// Erasing the unit of a part still staged releases the part in the same record, which changes the erase's evidence after
/// its decision was staged. The frame header commits the decision the body records, so the record opens again.
#[tokio::test]
async fn an_erase_that_releases_a_staged_part_signs_the_evidence_it_records() {
    use crate::publication::PublicationAdmission;
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, _epoch) = writer_with_history(&cell).await;
    let binding = writer.writes().adapter_writer().await.unwrap();
    let admission = PublicationAdmission { writer: binding, grant: None, request: None };
    let id = PublicationId { database: binding.db_log, principal: PRINCIPAL, key: rtdb_value::retry_identity::RetryIdentity::perpetual([81; 16]).unwrap() };
    let key = PartKey { cell: PartCell::HOME, name: b"part".to_vec() };
    let part = Part::new(vec![], vec![put_unit(b"id", b"sealed", UNIT)], None).unwrap();
    writer.stage_publication_part(admission, &id, key, None, part, 8192).await.unwrap();
    assert!(writer.head().meta.staging_root().charged_bytes() > 0);

    let erase = GuardedWrite::adapter(PRINCIPAL, submission(&cell, &writer, 2, vec![], vec![erase_unit(UNIT)]))
        .with_decision(Some(rtdb_typed::submit::decision::Binding { salt: [7; 32], request: [9; 32] }));
    let erased = cell.erase(&mut writer, &erase).await.unwrap();
    assert!(matches!(&erased.adapter, Some(Evidence::Applied { .. })), "{erased:?}");
    assert_eq!(writer.head().meta.staging_root().charged_bytes(), 0);

    let reopened = cell.reader(DATABASE).await;
    assert_eq!(reopened.head().cut(), writer.head().cut());
    assert_eq!(reopened.head().meta.staging_root().charged_bytes(), 0);
    let replayed = cell.erase(&mut writer, &erase).await.unwrap();
    assert!(replayed.replayed);
    assert_eq!(replayed.adapter, erased.adapter);
}

#[tokio::test]
async fn publish_replays_a_retained_ticketed_decision_after_restore_and_grant_expiry() {
    use std::num::NonZeroU64;
    use crate::publication::PublicationAdmission;
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
    use rtdb_typed::{
        reservation::{AfterConflict, ChargingLimits, DecidingConflict, Footprint, StockLimit, Turn},
        submit::SubmitGrant,
    };
    use rtdb_value::error::OutcomeEffect;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let stock = StockLimit { count: std::num::NonZeroU32::MIN, lease_micros: NonZeroU64::new(10_000_000).unwrap() };
    writer.options.reservation_policy = crate::ReservationPolicy::Fixed(Some(ChargingLimits { attempt_lease_micros: stock.lease_micros, stock }));
    let head = writer.head();
    let cut = head.cut();
    let expiry = Timestamp(cut.system_time.0 + 10_000_000);
    let conflict = AfterConflict::admitted(DecidingConflict {
        database: cut.basis.database_id(), principal: PRINCIPAL, scope: [1; 32],
        incarnation: head.meta.incarnation_at(cut.basis.position()), position: cut.basis.position(),
        attempt: [5; 32], guard: 0,
    }, vec![Footprint::Predicate(absent(b"k").predicate().unwrap().clone())]);
    let ticket = writer.redeem_local_conflict(epoch, conflict, expiry).await.unwrap().ticket;
    let turn = Turn { attempt: Some(ticket.clone()) };
    let binding = writer.writes().adapter_writer().await.unwrap();
    let admission = PublicationAdmission { writer: binding, grant: Some(SubmitGrant { expiry, erases: false }), request: None };
    let publication = |key: u8| PublicationId { database: binding.db_log, principal: PRINCIPAL, key: rtdb_value::retry_identity::RetryIdentity::perpetual([(key).max(1); 16]).unwrap() };
    let id = publication(81);
    let key = PartKey { cell: PartCell::HOME, name: b"global".to_vec() };
    let register = b"publish-once";
    let part = Part::new(vec![], vec![adapter::Mutation::SetGlobal { key: register.to_vec(), value_digest: [8; 32] }], None).unwrap();
    let staged = writer.stage_publication_part(admission, &id, key, None, part, 8192).await.unwrap();
    let publish = async |writer: &mut WriterCore, id: &PublicationId, turn: Turn| {
        writer.publish_publication_ordered(admission, id, staged.manifest, None, None,
            DecisionVisibility::unrestricted(), turn, true, None, None, None, Default::default(), None).await
    };
    let original = publish(&mut writer, &id, turn.clone()).await.unwrap();
    assert!(matches!(&original.adapter, Some(Evidence::Applied { .. })));
    let undone = submission(&cell, &writer, 82, vec![], vec![put_value(b"k", b"undone")]);
    submit(&mut writer, epoch, undone).await;
    cell.reach(original.system_time.0 + 2_000);
    writer.forks().restore_to(original.system_time).await.unwrap();

    let head = writer.head();
    let restored = head.cut();
    let marker = head.incarnation();
    let book = head.meta.reservation_register().clone();
    assert_eq!(Some(Version(marker)), head.meta.last_restore_marker());
    assert!(ticket.sequence() <= marker);
    assert!(restored.system_time < expiry);
    assert_eq!(head.meta.staging_root().charged_bytes(), 0);

    let replayed = publish(&mut writer, &id, turn.clone()).await.unwrap();
    assert!(replayed.replayed);
    assert_eq!((replayed.basis, replayed.system_time, replayed.adapter.as_ref()),
        (original.basis, original.system_time, original.adapter.as_ref()));
    let vacant = publication(83);
    let refused = publish(&mut writer, &vacant, turn.clone()).await.unwrap_err();
    assert_eq!(refused.code, rtdb_tx::errors::RESERVATION_RESTORED);
    assert_eq!(refused.effect(), OutcomeEffect::MayHaveApplied);
    assert_eq!(refused.context.get("restored-marker").and_then(|at| at.as_u64()), Some(marker));

    cell.reach(expiry.0 + CLOCK_BOUND);
    let replayed = publish(&mut writer, &id, turn).await.unwrap();
    assert!(replayed.replayed);
    assert_eq!((replayed.basis, replayed.system_time, replayed.adapter.as_ref()),
        (original.basis, original.system_time, original.adapter.as_ref()));
    let refused = publish(&mut writer, &vacant, Turn::default()).await.unwrap_err();
    assert_eq!(refused.code, crate::errors::WORKLOAD_GRANT);
    assert_eq!(refused.effect(), OutcomeEffect::MayHaveApplied);
    let head = writer.head();
    assert_eq!(head.cut(), restored);
    assert_eq!(head.meta.reservation_register(), &book);
    assert_eq!(head.meta.staging_root().charged_bytes(), 0);
    assert_eq!(head.meta.named_generation(register, restored.basis.version()), Some(original.basis.version()));
}

#[tokio::test(start_paused = true)]
async fn a_fork_refuses_the_ticket_and_the_conflict_of_its_parent_by_name() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;
    use rtdb_typed::reservation::{AfterConflict, DecidingConflict, Ticket, Turn};
    use rtdb_value::error::OutcomeEffect;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, _) = writer_with_history(&cell).await;
    let (mut writer, epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    let stock = rtdb_typed::reservation::StockLimit {
        count: std::num::NonZeroU32::MIN, lease_micros: std::num::NonZeroU64::MIN,
    };
    writer.options.reservation_policy = crate::ReservationPolicy::Fixed(Some(rtdb_typed::reservation::ChargingLimits {
        attempt_lease_micros: stock.lease_micros, stock,
    }));
    let (parent, before) = (*DATABASE.as_bytes(), writer.head().cut());
    let cut = writer.head().meta.shared_ancestor_through(parent).expect("the fork names its parent");
    let order = |ticket: Ticket, write| GuardedWrite::adapter(PRINCIPAL, write).with_turn(Turn { attempt: Some(ticket) });

    let write = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"vacant")]);
    let refused = writer.apply_transaction(&order(Ticket::new(parent, 2, Timestamp(i64::MAX)), write)).await.unwrap_err();
    assert_eq!(refused.code, rtdb_tx::errors::RESERVATION_SUCCEEDED);
    assert_eq!(refused.effect(), OutcomeEffect::MayHaveApplied);
    assert_eq!(refused.context.get("cap-position").and_then(|cut| cut.as_u64()), Some(cut));

    let write = submission(&cell, &writer, 2, vec![], vec![put_value(b"k", b"vacant")]);
    let refused = writer.apply_transaction(&order(Ticket::new([7; 16], 2, Timestamp(i64::MAX)), write)).await.unwrap_err();
    assert_eq!(refused.code, rtdb_tx::errors::RESERVATION_INVALID, "a database outside its history is no predecessor");

    let deciding = DecidingConflict {
        database: parent, principal: PRINCIPAL, scope: [3; 32], incarnation: 0, position: 1, attempt: [6; 32], guard: 0,
    };
    let conflict = AfterConflict::admitted(deciding, Vec::new());
    let refused = writer.redeem_local_conflict(epoch, conflict, Timestamp(i64::MAX)).await.unwrap_err();
    assert_eq!(refused.code, rtdb_tx::errors::RESERVATION_SUCCEEDED);
    assert_eq!(writer.head().cut(), before);
}

#[tokio::test]
async fn the_open_writer_keeps_its_birth_ordering_provision_for_first_grants() {
    use std::{num::{NonZeroU32, NonZeroU64}, sync::Mutex};
    use rtdb_store::register::{Cell as CellName, Db};
    use rtdb_typed::reservation::{AfterConflict, ChargingLimits, DecidingConflict, Footprint, StockLimit};

    struct Policy(Mutex<Option<ChargingLimits>>);

    #[async_trait::async_trait]
    impl crate::ReservationLimitsReader for Policy {
        async fn read(&self, _: &CellName, db: Db) -> rtdb_value::error::Result<Option<ChargingLimits>> {
            assert_eq!(db, Db(DATABASE));
            Ok(*self.0.lock().unwrap())
        }
    }

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let enabled = ChargingLimits {
        attempt_lease_micros: NonZeroU64::new(10_000).unwrap(),
        stock: StockLimit { count: NonZeroU32::new(4).unwrap(), lease_micros: NonZeroU64::new(100_000).unwrap() },
    };
    let policy = Arc::new(Policy(Mutex::new(Some(enabled))));
    let logs = cell.logs.with_storage(cell.storage.reattached(|ports| ports.reservation_policy = crate::ReservationPolicy::Controlled(policy.clone())));
    let mut writer = logs.writer(DATABASE, 1).await.unwrap();
    let epoch = define_rows(&cell, &mut writer).await;
    let conflict_at = |writer: &crate::pipeline::WriterCore, attempt| {
        let basis = writer.head().cut().basis;
        AfterConflict::admitted(DecidingConflict {
            database: basis.database_id(), principal: PRINCIPAL, scope: [1; 32], incarnation: 0,
            position: basis.position(), attempt: [attempt; 32], guard: 0,
        }, vec![Footprint::Predicate(absent(b"k").predicate().unwrap().clone())])
    };
    *policy.0.lock().unwrap() = None;

    let first = conflict_at(&writer, 1);
    let deadline = Timestamp(writer.head().cut().system_time.0 + 100_000);
    let grant = writer.redeem_local_conflict(epoch, first.clone(), deadline).await.unwrap();
    assert_eq!(grant.lease_micros, 10_000);

    writer.apply_transaction(&put(9, 9, "different predecessor")).await.unwrap();
    let next = conflict_at(&writer, 2);
    let next_grant = writer.redeem_local_conflict(epoch, next, deadline).await.unwrap();
    assert!(next_grant.ticket.sequence() > grant.ticket.sequence());
    let replayed = writer.redeem_local_conflict(epoch, first, deadline).await.unwrap();
    assert_eq!(replayed.ticket, grant.ticket);
}

#[tokio::test]
async fn a_shared_writer_refuses_dedicated_turn_admission_only_after_receipt_comparison() {
    use rtdb_tx::adapter::AdapterSubmitOptions;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (writer, epoch) = writer_with_history(&cell).await;
    let write = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"value")]);
    let handle = crate::WriterHandle::new(writer);
    let (applied, _) = handle.adapter_submit(epoch, PRINCIPAL, write.clone(),
        None, DecisionVisibility::unrestricted()).await.unwrap();
    let with_dedicated_turn = |write| handle.adapter_submit_ordered(epoch, PRINCIPAL, write,
        None, DecisionVisibility::unrestricted(), Default::default(), None,
        AdapterSubmitOptions { require_dedicated_turn: true, ..Default::default() });
    let (replayed, _) = with_dedicated_turn(write.clone()).await.unwrap();
    assert_eq!(replayed, Receipt { replayed: true, ..applied });
    let refused = with_dedicated_turn(adapter::Submit { retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap(), ..write }).await.unwrap_err();
    assert_eq!(refused.code, rtdb_tx::errors::RESERVATION_DISABLED);
    assert_eq!(refused.effect(), OutcomeEffect::MayHaveApplied);
}

#[tokio::test]
async fn a_retry_returns_the_frame_its_submit_returned() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (writer, epoch) = writer_with_history(&cell).await;
    let write = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"v")]);
    let pipeline = crate::WriterHandle::new(writer);

    let (receipt, first) = pipeline.adapter_submit(epoch, PRINCIPAL, write.clone(), None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })));
    let first = first.expect("an applied submit has a frame");

    let (retried, seal) = pipeline.adapter_submit(epoch, PRINCIPAL, write, None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(retried.replayed);
    assert_eq!(retried.basis, receipt.basis);
    let seal = seal.expect("a retry has the original frame");
    assert_eq!(seal.frame, first.frame);
    seals_exactly(Some(seal.witness), receipt.basis.position());
}

#[tokio::test]
async fn an_exact_submit_proves_its_recorded_refusal_first_and_on_retry() {
    use rtdb_tx::adapter::AdapterSubmitOptions;
    use rtdb_typed::submit::{HistoryWindow, WindowSide};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (writer, epoch) = writer_with_history(&cell).await;
    let late = |key| {
        let mut request = submission(&cell, &writer, key, vec![], vec![put_value(b"k", b"v")]);
        request.within = Some(HistoryWindow::Before(rtdb_value::timestamp::Timestamp(0)));
        request
    };
    let (sent, unnamed) = (late(1), late(2));
    let pipeline = crate::WriterHandle::new(writer);
    let submit = |request, digest| pipeline.adapter_submit_ordered(epoch, PRINCIPAL, request, None,
        DecisionVisibility::unrestricted(), Default::default(), None, AdapterSubmitOptions { request: digest, ..Default::default() });
    let (refused, first) = submit(sent.clone(), Some([7; 32])).await.unwrap();
    assert_eq!(refused.adapter, Some(Evidence::Refused(Refusal::OutsideWindow(WindowSide::Late))));
    assert_eq!(refused.decision.unwrap().request, [7; 32]);
    let first = first.expect("a recorded refusal has a frame");
    let (retried, again) = submit(sent, Some([7; 32])).await.unwrap();
    assert!(retried.replayed);
    assert_eq!((retried.basis, retried.decision), (refused.basis, refused.decision));
    assert_eq!(again.unwrap().frame, first.frame, "only the seal's commit and signature can move");
    seals_exactly(Some(first.witness), refused.basis.position());

    let (unproved, frame) = submit(unnamed, None).await.unwrap();
    assert!(matches!(unproved.adapter, Some(Evidence::Refused(_))));
    assert!(unproved.decision.is_none() && frame.is_none(), "no request was named, so none is proved");
}

/// Every keeper refused the append of a write that arms a deadline. It is answered as not applied, as any other write is.
/// The writer does not reserve and send it again on the same segment while the keepers go on refusing. An append whose
/// reservation got no reply was never sent, and the writer rolls before the retry.
#[tokio::test]
async fn a_deadline_append_every_keeper_refused_is_not_applied_and_its_retry_lands() {
    use logkeeper_contract::WriteError;
    use logkeeper_testkit::{FaultLog, LogCall};
    use rtdb_history::row_deadline::Edit;

    struct Armed;
    impl crate::due::DueReporter for Armed {
        fn report<'a>(&'a self, _: Uuid, _: crate::due::ReportPosition, _: &'a crate::due::DueSet) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn arm_row_deadline<'a>(&'a self, _: Uuid, _: &'a crate::due::RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn record_fired_row_deadline<'a>(&'a self, _: Uuid, _: &'a crate::due::RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn reconcile_row_deadlines<'a>(&'a self, _: Uuid, _: crate::due::HeadRead<'a, crate::due::HeldDeadlines>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn row_deadlines_ended<'a>(&'a self, _: Uuid, _: &'a [crate::due::RowDeadlineDue], _: crate::due::HeadRead<'a, std::collections::BTreeSet<Uuid>>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn clear_ended_row_deadlines<'a>(
            &'a self, _: &'a str, _: Uuid, _: Option<&'a rtdb_log::DatabaseLog>,
            _: rtdb_log::deadline::CopyBasis<&'a rtdb_row_deadlines::ErasedPlaces>, _: &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
        ) -> futures::future::BoxFuture<'a, Result<rtdb_log::deadline::ReviewedCopies>> {
            Box::pin(async { Ok(rtdb_log::deadline::ReviewedCopies { left: rtdb_log::deadline::EndedCopies::Cleared, damaged: Default::default() }) })
        }
    }

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let faults = Arc::new(FaultLog::new(cell.logs.handle(1)));
    let mut writer = cell.logs.writer_on(DATABASE, 1, Arc::clone(&faults)).await.unwrap();
    let epoch = define_rows(&cell, &mut writer).await;
    writer.options.due_reporter = Some(Arc::new(Armed));
    let arming = |writer: &WriterCore, key| submission(&cell, writer, key, vec![], vec![
        put_value(b"seat", b"standing"),
        adapter::Mutation::RowDeadline(adapter::RowDeadlineEdit {
            address: adapter::RowDeadlineAddress { key: deadline_key(b"seat"), role: "expire".into() },
            edit: Edit::SetAtCommit { plus_micros: 10_000 },
        }),
    ]);
    let first = arming(&writer, 1);

    faults.inject(LogCall::Append, WriteError::Definite(logkeeper_contract::Refusal::Busy));
    let refused = writer.writes().adapter_submit_as(
        epoch, PRINCIPAL, Some(FENCE_ACTOR), first.clone(), rtdb_value::labels::DecisionVisibility::unrestricted(),
    ).await.unwrap_err();
    assert_eq!(refused.code, rtdb_log::errors::APPEND_REFUSED);
    assert_eq!(refused.effect(), OutcomeEffect::NotApplied);

    let applied = submit(&mut writer, epoch, first).await;
    assert!(!applied.replayed, "nothing of the refused send was applied");
    assert!(matches!(applied.adapter, Some(Evidence::Applied { ref row_deadlines, .. }) if row_deadlines.len() == 1));

    let second = arming(&writer, 2);
    let segment = writer.db_log.seat().unwrap().segment().id;
    faults.inject(LogCall::SetAnnex, WriteError::unknown(logkeeper_contract::UnknownCause::Register));
    let unknown = writer.writes().adapter_submit_as(
        epoch, PRINCIPAL, Some(FENCE_ACTOR), second.clone(), rtdb_value::labels::DecisionVisibility::unrestricted(),
    ).await.unwrap_err();
    assert_eq!(unknown.effect(), OutcomeEffect::MayHaveApplied);
    assert_eq!(faults.pending(LogCall::SetAnnex), 0);
    let applied = submit(&mut writer, epoch, second).await;
    assert!(!applied.replayed, "the group was never sent");
    assert_ne!(writer.db_log.seat().unwrap().segment().id, segment, "a late reservation finds a newer head");
}

#[tokio::test]
async fn a_quorum_request_reaches_past_writer_commits_and_refuses_a_missing_ledger() {
    use rtdb_history::writer_evidence::CommitEvidence;
    use rtdb_value::error::Anomaly;

    for scoped in [false, true] {
        let cell = Cell::new();
        let (mut writer, epoch) = if scoped {
            let (_, mut writer, _) = super::seated::restorable(&cell).await;
            let epoch = define_rows(&cell, &mut writer).await;
            (writer, epoch)
        } else {
            cell.create(DATABASE).await;
            writer_with_history(&cell).await
        };
        let request = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"v")]);
        let receipt = submit(&mut writer, epoch, request.clone()).await;
        let check = |frame: rtdb_log::sealed_frame::SealedFrame| {
            let seal = frame.witness.seal.unwrap();
            let at = frame.position().unwrap();
            assert_eq!(frame.commit.verify(
                &frame.witness.genesis, &seal, at, cell.logs.verifier().as_ref(),
            ).unwrap(), CommitEvidence::KeeperQuorum);
        };
        let exact = writer.write_view().adapter_exact_seal(&receipt, CommitRequirement::KeeperQuorum).await.unwrap().unwrap();
        assert!(exact.witness.seal.unwrap().commit >= exact.position().unwrap());
        assert!(exact.commit.links.is_empty());
        check(exact);

        let next = submission(&cell, &writer, 2, vec![], vec![put_value(b"k", b"later")]);
        submit(&mut writer, epoch, next).await;
        let retry = submit(&mut writer, epoch, request).await;
        assert!(retry.replayed);
        let linked = writer.write_view().adapter_exact_seal(&retry, CommitRequirement::KeeperQuorum).await.unwrap().unwrap();
        assert!(!linked.commit.links.is_empty());
        check(linked);

        assert!(matches!(writer.seat_lifecycle().roll_past_cut().await.unwrap(), crate::Roll::InPlace(_)));
        let retained = writer.write_view().adapter_exact_seal(&retry, CommitRequirement::KeeperQuorum).await;
        if scoped {
            check(retained.unwrap().unwrap());
        } else {
            let error = Anomaly::from(retained.unwrap_err());
            assert!(error.prior_use_unknown());
            assert_eq!(error.code, crate::errors::SEAL_UNAVAILABLE);
            assert!(writer.write_view().adapter_exact_seal(&retry, CommitRequirement::Standard).await.unwrap().is_some());
        }
    }
}

#[tokio::test]
async fn a_short_page_reaches_live_votes_and_its_prefix_can_prove_stored_votes_during_an_outage() {
    use logkeeper_contract::Refusal;
    use logkeeper_testkit::FaultLog;
    use rtdb_history::writer_evidence::CommitEvidence;

    let cell = Cell::new();
    let (inner, registers) = cell.logs.scoped_handle(1);
    let faults = Arc::new(FaultLog::new(inner.as_ref().clone()));
    let log = cell.logs.pool_log(Arc::clone(&faults)).with_scoped_heads(registers).database(DATABASE);
    let (_, mut writer, _) = super::seated::restorable_on(&cell, log).await;
    let epoch = define_rows(&cell, &mut writer).await;
    let request = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"first")]);
    let receipt = submit(&mut writer, epoch, request.clone()).await;
    let frame = writer.write_view().adapter_exact_seal(&receipt, CommitRequirement::Standard).await.unwrap().unwrap();
    let middle = submission(&cell, &writer, 2, vec![], vec![put_value(b"k", b"middle")]);
    submit(&mut writer, epoch, middle).await;
    writer.db_log.seat().unwrap().writer.keep_votes().await;
    let stored = writer.db_log.seat().unwrap().stand().latest_votes().unwrap().last;
    let last = submission(&cell, &writer, 3, vec![], vec![put_value(b"k", b"last")]);
    submit(&mut writer, epoch, last).await;
    let retry = submit(&mut writer, epoch, request).await;
    assert!(retry.replayed);
    let live = writer.db_log.seat().unwrap().stand().latest_votes().unwrap().last;
    assert!(live > stored && stored > frame.witness.seal.unwrap().last);

    let requirement = CommitRequirement::KeeperQuorum;
    let check = |proved: &rtdb_log::sealed_frame::SealedFrame, end| {
        assert_eq!(proved.commit.links.last().unwrap().last, end);
        assert_eq!(proved.commit.verify(
            &frame.witness.genesis, &frame.witness.seal.unwrap(), frame.position().unwrap(), cell.logs.verifier().as_ref(),
        ).unwrap(), CommitEvidence::KeeperQuorum);
    };
    faults.plan_seal_page(Ok(1));
    let proved = writer.write_view().adapter_exact_seal(&retry, requirement).await.unwrap().unwrap();
    check(&proved, live);
    let prefix = proved.commit.links.iter().position(|link| link.last == stored).unwrap() + 1;
    faults.plan_seal_page(Ok(prefix));
    faults.plan_seal_page(Err(Refusal::Unreachable));
    let retained = writer.write_view().commit_shown(frame.clone(), requirement).await.unwrap();
    check(&retained, stored);
    for (failure, code) in [
        (Refusal::Corrupted, rtdb_log::errors::REFUSED_FAULT),
        (Refusal::NotInScope, rtdb_log::errors::LOG_SCOPE),
    ] {
        faults.plan_seal_page(Ok(prefix));
        faults.plan_seal_page(Err(failure));
        let error = writer.write_view().commit_shown(frame.clone(), requirement).await.unwrap_err();
        assert_eq!(error.code, code);
    }
}

#[tokio::test]
async fn a_quorum_retry_reads_its_archived_segment_without_opening_a_damaged_successor_pack() {
    use logkeeper_contract::{Lsn, Refusal};
    use logkeeper_testkit::{FaultLog, LogCall};
    use rtdb_history::{commit_proof::MAX_LINKS, writer_evidence::CommitEvidence};
    use rtdb_reclaim_ledger::seal_archive::Archive;

    let cell = Cell::new();
    let (inner, registers) = cell.logs.scoped_handle(1);
    let faults = Arc::new(FaultLog::new(inner.as_ref().clone()));
    let log = cell.logs.pool_log(Arc::clone(&faults)).with_scoped_heads(registers).database(DATABASE);
    let (_, mut writer, _) = super::seated::restorable_on(&cell, log).await;
    let epoch = define_rows(&cell, &mut writer).await;
    let request = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"first")]);
    let receipt = submit(&mut writer, epoch, request).await;
    let frame = writer.write_view().adapter_exact_seal(&receipt, CommitRequirement::Standard).await.unwrap().unwrap();
    let seal = frame.witness.seal.unwrap();
    let later = submission(&cell, &writer, 2, vec![], vec![put_value(b"k", b"last")]);
    submit(&mut writer, epoch, later).await;
    let crate::Roll::InPlace(voted) = writer.seat_lifecycle().roll_past_cut().await.unwrap() else { panic!("first roll") };
    let authority = writer.authority().unwrap();
    writer.writes().append_control(authority, rtdb_format::log_record::ContinuingRecord::Beacon).await.unwrap();
    let crate::Roll::InPlace(head) = writer.seat_lifecycle().roll_past_cut().await.unwrap() else { panic!("second roll") };
    assert!(seal.last < voted && voted < head);

    let units = cell.units();
    let archive = Archive::new(units.as_ref(), "test", DATABASE, logkeeper_contract::Replication::Standard);
    let successor = archive.retired(Lsn(u64::MAX)).await.unwrap().pop().unwrap();
    cell.plant(&successor, Bytes::from_static(b"damaged")).await;
    assert!(archive.seals_after(seal.last, head, MAX_LINKS).await.is_err());

    let requirement = CommitRequirement::KeeperQuorum;
    faults.inject(LogCall::Read, Refusal::Unreachable.into());
    let proved = writer.write_view().commit_shown(frame.clone(), requirement).await.unwrap();
    assert_eq!(faults.pending(LogCall::Read), 0);
    assert_eq!(proved.commit.links.last().unwrap().last, voted);
    assert_eq!(proved.commit.verify(
        &frame.witness.genesis, &seal, frame.position().unwrap(), cell.logs.verifier().as_ref(),
    ).unwrap(), CommitEvidence::KeeperQuorum);

    faults.inject(LogCall::Read, Refusal::NotInScope.into());
    let error = writer.write_view().commit_shown(frame, requirement).await.unwrap_err();
    assert_eq!(error.code, rtdb_log::errors::LOG_SCOPE);
}

#[tokio::test]
async fn a_short_page_does_not_restart_the_quorum_link_budget() {
    use logkeeper_testkit::FaultLog;
    use rtdb_history::commit_proof::MAX_LINKS;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let faults = Arc::new(FaultLog::new(cell.logs.handle(1)));
    let mut writer = cell.logs.writer_on(DATABASE, 1, Arc::clone(&faults)).await.unwrap();
    let epoch = define_rows(&cell, &mut writer).await;
    let request = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"first")]);
    let receipt = submit(&mut writer, epoch, request).await;
    let frame = writer.write_view().adapter_exact_seal(&receipt, CommitRequirement::Standard).await.unwrap().unwrap();
    for retry in 2..=u8::try_from(MAX_LINKS + 2).unwrap() {
        let next = submission(&cell, &writer, retry, vec![], vec![put_value(b"k", &[retry])]);
        submit(&mut writer, epoch, next).await;
    }
    faults.plan_seal_page(Ok(1));
    let error = writer.write_view().commit_shown(frame, CommitRequirement::KeeperQuorum).await.unwrap_err();
    assert_eq!(error.code, crate::errors::SEAL_UNAVAILABLE);
}

#[tokio::test]
async fn unavailable_links_allow_only_independently_verified_votes_at_the_original_batch() {
    use logkeeper_contract::{Refusal, WriteError};
    use logkeeper_testkit::{FaultLog, LogCall};
    use rtdb_history::writer_evidence::CommitEvidence;

    let cell = Cell::new();
    let (inner, registers) = cell.logs.scoped_handle(1);
    let faults = Arc::new(FaultLog::new(inner.as_ref().clone()));
    let log = cell.logs.pool_log(Arc::clone(&faults)).with_scoped_heads(registers).database(DATABASE);
    let (_, mut writer, _) = super::seated::restorable_on(&cell, log).await;
    let epoch = define_rows(&cell, &mut writer).await;
    let request = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"v")]);
    let receipt = submit(&mut writer, epoch, request).await;
    let frame = writer.write_view().adapter_exact_seal(&receipt, CommitRequirement::Standard).await.unwrap().unwrap();
    let seal = frame.witness.seal.unwrap();
    writer.db_log.seat().unwrap().writer.keep_votes().await;
    let later = submission(&cell, &writer, 2, vec![], vec![put_value(b"k", b"later")]);
    submit(&mut writer, epoch, later).await;

    let requirement = CommitRequirement::KeeperQuorum;
    faults.inject(LogCall::Read, WriteError::Definite(Refusal::Unreachable));
    let proved = writer.write_view().commit_shown(frame.clone(), requirement).await.unwrap();
    assert_eq!(faults.pending(LogCall::Read), 0);
    assert!(proved.commit.links.is_empty());
    assert_eq!(proved.commit.verify(
        &frame.witness.genesis, &seal, frame.position().unwrap(), cell.logs.verifier().as_ref(),
    ).unwrap(), CommitEvidence::KeeperQuorum);

    for (failure, code) in [
        (Refusal::Corrupted, rtdb_log::errors::REFUSED_FAULT),
        (Refusal::NotInScope, rtdb_log::errors::LOG_SCOPE),
    ] {
        faults.inject(LogCall::Read, WriteError::Definite(failure));
        let error = writer.write_view().commit_shown(frame.clone(), requirement).await.unwrap_err();
        assert_eq!(error.code, code);
    }

    writer.db_log.seat().unwrap().writer.keep_votes().await;
    faults.inject(LogCall::Read, WriteError::Definite(Refusal::Unreachable));
    let error = writer.write_view().commit_shown(frame, requirement).await.unwrap_err();
    assert_eq!(error.code, rtdb_log::errors::REFUSED_UNAVAILABLE);
    assert_eq!(faults.pending(LogCall::Read), 0);
}

#[tokio::test]
async fn an_exact_submit_opens_the_original_frame_after_the_commit_beacon() {
    use logkeeper_contract::WriteError;
    use logkeeper_testkit::{FaultLog, LogCall};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let faults = Arc::new(FaultLog::new(cell.logs.handle(1)));
    let mut writer = cell.logs.writer_on(DATABASE, 1, Arc::clone(&faults)).await.unwrap();
    let epoch = define_rows(&cell, &mut writer).await;
    let write = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"v")]);
    let receipt = submit(&mut writer, epoch, write).await;
    assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })));

    // The writer proves its own acknowledged record from memory, so the keepers' refusal waits for the read below.
    faults.inject(LogCall::Read, WriteError::Definite(logkeeper_contract::Refusal::NotFound));
    let (receipt, recent) = writer.write_view().submit_seal(receipt, CommitRequirement::Standard).await.unwrap();
    let recent = recent.unwrap();
    assert_eq!(faults.pending(LogCall::Read), 1, "a fresh reply reads no keeper");
    recent.verify().unwrap();
    let seal = recent.witness.seal.unwrap();
    assert!(seal.commit >= seal.last, "the writer signs a fresh reply only once its commit covers the batch");

    // An evicted record costs a keeper read and changes no answer.
    writer.recent_frames.clear();
    let (receipt, sealed) = writer.write_view().submit_seal(receipt, CommitRequirement::Standard).await.unwrap();
    assert_eq!(faults.pending(LogCall::Read), 0);
    assert_eq!(sealed.as_ref().unwrap().frame, recent.frame);
    assert_eq!(sealed, writer.write_view().adapter_cut_evidence(receipt.basis.position()).await.unwrap());
}

#[tokio::test]
async fn queued_typed_submits_share_one_batch_and_each_keeps_its_receipt_and_exact_seal() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (writer, epoch) = writer_with_history(&cell).await;
    let first = submission(&cell, &writer, 1, vec![], vec![put_value(b"a", b"one")]);
    let second = submission(&cell, &writer, 2, vec![], vec![put_value(b"b", b"two")]);
    let keys = (GuardedWrite::adapter(PRINCIPAL, first.clone()).key, GuardedWrite::adapter(PRINCIPAL, second.clone()).key);
    let pipeline = crate::WriterHandle::new(writer);

    let (first, first_reply) = queued_submit(epoch, first);
    let (second, second_reply) = queued_submit(epoch, second);
    pipeline.enqueue_pinned_writes([first, second]);
    let (first, first_seal) = first_reply.await.unwrap().unwrap();
    let (second, second_seal) = second_reply.await.unwrap().unwrap();
    assert!(matches!(first.adapter, Some(Evidence::Applied { .. })) && matches!(second.adapter, Some(Evidence::Applied { .. })));
    assert_eq!((first.key.clone(), second.key.clone()), keys);
    assert_eq!(second.basis.position(), first.basis.position() + 1, "decided in arrival order at consecutive positions");
    let reopened = pipeline.reopen_adapter_frame(first.clone(), CommitRequirement::Standard).await.unwrap().unwrap();
    assert_eq!(reopened.frame, first_seal.as_ref().unwrap().frame);
    for wrong in [
        Receipt { key: second.key.clone(), ..first.clone() },
        Receipt { adapter: second.adapter.clone(), ..first.clone() },
        Receipt { system_time: second.system_time, ..first.clone() },
        Receipt { basis: second.basis, ..first.clone() },
    ] {
        assert!(pipeline.reopen_adapter_frame(wrong, CommitRequirement::Standard).await.unwrap_err().prior_use_unknown());
    }
    let (first_frame, second_frame) = (first_seal.clone().unwrap().frame, second_seal.clone().unwrap().frame);
    assert_eq!(second_frame.path.index, first_frame.path.index + 1, "each reply proves its own frame of the batch");
    let first_seal = frame_sealed_exactly(first_seal, first.basis.position());
    let second_seal = frame_sealed_exactly(second_seal, second.basis.position());
    assert_eq!(first_seal, second_seal, "both frames are one group's batch, so one seal holds both");
    assert_eq!(first_seal.last.0, second.basis.position(), "the batch ends at the last submit of the group");
}

#[tokio::test]
async fn checkpoint_inquiry_recovers_the_unanswered_member_and_rejects_reordered_operations() {
    use rtdb_tx::transact::ReceiptMatch;
    use rtdb_value::id::Place;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (writer, epoch) = writer_with_history(&cell).await;
    let request = submission(&cell, &writer, 7, vec![], vec![put_value(b"a", b"one"), put_value(b"b", b"two")]);
    let other = submission(&cell, &writer, 8, vec![], vec![put_value(b"c", b"three")]);
    let (first, lost) = queued_submit(epoch, request.clone());
    let key = first.0.key.clone();
    let (second, reply) = queued_submit(epoch, other);
    let (retry, joined) = queued_submit(epoch, request.clone());
    let writer = crate::WriterHandle::new(writer);
    writer.enqueue_ready_writes([first, second, retry]).await;
    drop(lost);
    let (sibling, right) = reply.await.unwrap().unwrap();
    let (replay, left) = joined.await.unwrap().unwrap();
    let (left, right) = (left.unwrap(), right.unwrap());
    assert!(replay.replayed && !sibling.replayed);
    assert_eq!(left.witness, right.witness);
    assert_eq!(left.position().unwrap().0 + 1, right.position().unwrap().0);
    let checkpoint = writer.retained_root(None).await.unwrap();
    assert!(checkpoint.0 >= right.position().unwrap().0);
    writer.shutdown().await.unwrap();

    let successor = cell.writer(DATABASE, 2).await;
    assert!(successor.seat_status().opened_checkpoint().unwrap().0 >= checkpoint.0);
    let successor = crate::WriterHandle::new(successor);
    let wanted = |submit: &adapter::Submit| ReceiptMatch::AdapterFingerprint(
        rtdb_tx::adapter::submit_fingerprint(submit, &Default::default(), None, None).unwrap(),
    );
    let retained = successor.anchored_receipt(&key, None, Place::Home, wanted(&request)).await.unwrap();
    assert!(retained.same_recorded_decision(&replay));
    let opened = successor.reopen_adapter_frame(retained, CommitRequirement::Standard).await.unwrap().unwrap();
    assert_eq!(opened.frame, left.frame);
    assert_eq!(opened.witness.genesis, left.witness.genesis);
    assert!(opened.witness.seal.unwrap().reseals(&left.witness.seal.unwrap()));
    let mut reordered = request;
    reordered.ops.reverse();
    let conflict = successor.anchored_receipt(&key, None, Place::Home, wanted(&reordered)).await.unwrap_err();
    assert_eq!(conflict.code, rtdb_tx::errors::IDEMPOTENCY_KEY);
}

#[tokio::test]
async fn a_later_typed_submit_in_a_group_is_judged_after_the_earlier_one_it_conflicts_with() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (writer, epoch) = writer_with_history(&cell).await;
    let creates = submission(&cell, &writer, 1, vec![absent(b"k")], vec![put_value(b"k", b"first")]);
    let races = submission(&cell, &writer, 2, vec![absent(b"k")], vec![put_value(b"k", b"second")]);
    let pipeline = crate::WriterHandle::new(writer);

    let enqueue = |request| {
        let work = rtdb_typed::submit::SubmitWork::default();
        let ((write, origin), reply) = queued_submit(epoch, request);
        ((write.with_submit_work(Some(work.clone())), origin), reply, work)
    };
    let (retry, replay, retry_work) = enqueue(creates.clone());
    let (creates, created, first_work) = enqueue(creates);
    let (races, raced, second_work) = enqueue(races);
    pipeline.enqueue_pinned_writes([creates, retry, races]);
    let (created, _) = created.await.unwrap().unwrap();
    let (replayed, _) = replay.await.unwrap().unwrap();
    let (raced, _) = raced.await.unwrap().unwrap();
    assert!(replayed.replayed);
    assert_eq!(replayed.basis, created.basis);
    assert!(first_work.report().mutation_checks > 0);
    assert_eq!((retry_work.report().guard_checks, retry_work.report().mutation_checks), (0, 0));
    assert!(second_work.report().guard_checks > 0);
    assert_eq!(second_work.report().mutation_checks, 0);
    assert!(matches!(created.adapter, Some(Evidence::Applied { branch: Branch::Primary, .. })), "the first in arrival order wins: {created:?}");
    assert!(matches!(raced.adapter, Some(Evidence::Unrecorded(Refusal::AssertFailed { guard: 0, competitor: Some(_) }) | Evidence::Refused(Refusal::AssertFailed { guard: 0, competitor: Some(_) }))),
        "the second reads the first's put on the speculative head: {raced:?}");
    assert!(raced.basis.position() >= created.basis.position(), "the refusal is judged at or after the put it saw");
}

/// `n` bytes that do not compress, different for each `seed`.
fn noise(seed: u64, n: usize) -> Vec<u8> {
    use sha2::{Digest as _, Sha256};
    (0u64..).flat_map(|block| <[u8; 32]>::from(Sha256::digest([seed.to_be_bytes(), block.to_be_bytes()].concat()))).take(n).collect()
}

#[tokio::test]
async fn a_submit_whose_record_no_append_carries_is_refused_alone_and_its_neighbours_commit() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (writer, epoch) = writer_with_history(&cell).await;
    let before = writer.head().cut().basis.position();
    let first = submission(&cell, &writer, 1, vec![], vec![put_value(b"first", b"row")]);
    let large = submission(&cell, &writer, 2, vec![], (0..3u8).map(|i| put_value(&[i], &noise(i.into(), 1 << 20))).collect());
    let last = submission(&cell, &writer, 3, vec![], vec![put_value(b"last", b"row")]);
    // The stored size decides alone: as many bytes that compress are admitted.
    let packed = submission(&cell, &writer, 4, vec![], (0..3u8).map(|i| put_value(&[i], &vec![i; 1 << 20])).collect());
    let pipeline = crate::WriterHandle::new(writer);

    let (first, first_reply) = queued_submit(epoch, first);
    let (large, large_reply) = queued_submit(epoch, large);
    let (last, last_reply) = queued_submit(epoch, last);
    let (packed, packed_reply) = queued_submit(epoch, packed);
    pipeline.enqueue_pinned_writes([first, large, last, packed]);

    let first = first_reply.await.unwrap().unwrap().0;
    let refused = large_reply.await.unwrap().unwrap_err();
    assert_eq!(refused.code, rtdb_log::errors::RECORD_TOO_LARGE);
    assert_eq!(refused.effect(), OutcomeEffect::NotApplied, "nothing of it was sent, and its key was not found");
    let last = last_reply.await.unwrap().unwrap().0;
    let packed = packed_reply.await.unwrap().unwrap().0;
    assert_eq!([first.basis.position(), last.basis.position(), packed.basis.position()], [before + 1, before + 2, before + 3],
        "the refused submit took no position, and nothing was decided again");
}

#[tokio::test]
async fn a_sweep_gives_an_expired_row_back_to_its_bound_and_its_record_replays() {
    use rtdb_typed::model::{IndexDef, IndexKind, TotalBound};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let mut definition = adapter_definition();
    definition.expires = true;
    definition.indexes.push(IndexDef { name: "seat_count".into(), kind: IndexKind::Total {
        group_by: Vec::new(), sums: Vec::new(), keeps_erased: false, overflow: Default::default(), on_expire: Default::default(),
        bound: Some(TotalBound::new(String::new(), 1, Vec::new())),
    } });
    let seat = |id: &[u8], expires| {
        let adapter::Mutation::Put { table, mut row } = expiring_put(ADAPTER_PLACE, id, expires) else { unreachable!() };
        row.bound_debits = adapter::BoundDebits::new(vec![adapter::BoundDebit {
            group: adapter::BoundGroup { table: table.clone(), index: "seat_count".into(), scope: Vec::new() },
            disposition: adapter::BoundDisposition::Refuse,
        }]).unwrap();
        adapter::Mutation::Put { table, row }
    };
    cell.at(1_000);
    let first = submission(&cell, &writer, 1, vec![], vec![adapter::Mutation::Define(definition), seat(b"first", 2_000)]);
    assert!(matches!(submit(&mut writer, epoch, first).await.adapter, Some(Evidence::Applied { .. })));

    cell.at(2_000);
    let full = submission(&cell, &writer, 2, vec![], vec![seat(b"second", 9_000)]);
    assert!(matches!(submit(&mut writer, epoch, full).await.adapter, Some(Evidence::Refused(_))));
    let mut swept = false;
    for _ in 0..6 {
        swept = writer.sweep_row_expiry_page().await.unwrap();
        if swept { break; }
    }
    assert!(swept);
    assert!(stored_rows(&writer).await.is_empty());
    let reader = cell.reader(DATABASE).await;
    assert_eq!(reader.head().cut(), writer.head().cut());
    let next = submission(&cell, &writer, 3, vec![], vec![seat(b"second", 9_000)]);
    assert!(matches!(submit(&mut writer, epoch, next).await.adapter, Some(Evidence::Applied { .. })));
}

#[tokio::test]
async fn an_ended_bound_is_reclaimed_in_pages_and_a_successor_finishes_the_walk() {
    use rtdb_typed::{bound, model::{IndexDef, IndexKind, TotalBound}};

    async fn ledger(writer: &WriterCore) -> Vec<usize> {
        let mut held = Vec::new();
        for def in bound::ledger_tables() {
            held.push(stored_table_rows_at(writer, def.table.table_ref(), writer.head().cut()).await.len());
        }
        held
    }

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let mut definition = adapter_definition();
    definition.indexes.push(IndexDef { name: "seat_count".into(), kind: IndexKind::Total {
        group_by: Vec::new(), sums: Vec::new(), keeps_erased: false, overflow: Default::default(), on_expire: Default::default(),
        bound: Some(TotalBound::new(String::new(), 1, vec!["value".into()])),
    } });
    let groups = adapter::SWEEP_PAGE_SIZE;
    let mut ops = vec![adapter::Mutation::Define(definition)];
    for group in 0..groups {
        let value = format!("group {group}");
        let adapter::Mutation::Put { table, mut row } = put_value(&(group as u16).to_be_bytes(), value.as_bytes()) else { unreachable!() };
        let adapter::Term::Value(scope) = row.columns["value"].clone() else { unreachable!() };
        row.bound_debits = adapter::BoundDebits::new(vec![adapter::BoundDebit {
            group: adapter::BoundGroup { table: table.clone(), index: "seat_count".into(), scope: vec![scope] },
            disposition: adapter::BoundDisposition::Refuse,
        }]).unwrap();
        ops.push(adapter::Mutation::Put { table, row });
    }
    cell.at(1_000);
    let write = submission(&cell, &writer, 1, vec![], ops);
    assert!(matches!(submit(&mut writer, epoch, write).await.adapter, Some(Evidence::Applied { .. })));
    while writer.bound_reclaim_delay().is_some() { writer.reclaim_bound_page().await.unwrap(); }
    assert_eq!(ledger(&writer).await, [groups, groups, 0, 0, 0], "a live bound keeps its rows");

    cell.at(2_000);
    let drop = submission(&cell, &writer, 2, vec![], vec![adapter::Mutation::DropTable { table: adapter_table(), permit: [7; 32] }]);
    assert!(matches!(submit(&mut writer, epoch, drop).await.adapter, Some(Evidence::Applied { .. })));
    assert_eq!(ledger(&writer).await, [groups, groups, 0, 1, 0]);
    assert!(writer.bound_reclaim_delay().is_some(), "the commit that ends a bound arms its reclamation");
    while !writer.reclaim_bound_page().await.unwrap() {}
    assert_eq!(ledger(&writer).await.iter().sum::<usize>(), 2 * groups + 1 - (groups - 1), "one page deletes at most its keys");

    writer.seat_lifecycle().adapter_handoff(Some(epoch)).await.unwrap();
    let mut successor = cell.writer(DATABASE, 2).await;
    let mut pages = 0;
    while successor.bound_reclaim_delay().is_some() {
        successor.reclaim_bound_page().await.unwrap();
        pages += 1;
        assert!(pages < 20, "the walk ends");
    }
    assert_eq!(ledger(&successor).await, [0, 0, 0, 0, 0]);
}

#[tokio::test]
async fn a_bound_begun_on_a_table_with_rows_is_seeded_in_pages_and_a_successor_finishes_the_walk() {
    use rtdb_typed::{bound, model::{IndexDef, IndexKind, TotalBound}};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let count = adapter::SEED_PAGE_SIZE + 10;
    let counted = |bound: Option<TotalBound>| {
        let mut definition = adapter_definition();
        definition.indexes.push(IndexDef { name: "seat_count".into(), kind: IndexKind::Total {
            group_by: Vec::new(), sums: Vec::new(), keeps_erased: false, overflow: Default::default(), on_expire: Default::default(), bound,
        } });
        definition
    };
    let bounded = counted(Some(TotalBound::new(String::new(), count as u64, Vec::new())));
    let debit = adapter::BoundDebit {
        group: adapter::BoundGroup { table: adapter_table(), index: "seat_count".into(), scope: Vec::new() },
        disposition: adapter::BoundDisposition::Refuse,
    };
    let seat = |id: usize, debited: bool| {
        let adapter::Mutation::Put { table, mut row } = put_value(&(id as u16).to_be_bytes(), b"seat") else { unreachable!() };
        if debited { row.bound_debits = adapter::BoundDebits::new(vec![debit.clone()]).unwrap(); }
        adapter::Mutation::Put { table, row }
    };
    let mut attempt = 1;
    cell.at(1_000);
    let define = submission(&cell, &writer, attempt, vec![], vec![adapter::Mutation::Define(counted(None))]);
    assert!(matches!(submit(&mut writer, epoch, define).await.adapter, Some(Evidence::Applied { .. })));
    let ids: Vec<_> = (0..count).collect();
    for ids in ids.chunks(64) {
        attempt += 1;
        let page = submission(&cell, &writer, attempt, vec![], ids.iter().map(|id| seat(*id, false)).collect());
        assert!(matches!(submit(&mut writer, epoch, page).await.adapter, Some(Evidence::Applied { .. })));
    }
    while writer.bound_seed_delay().is_some() { writer.seed_bound_page().await.unwrap(); }

    cell.at(2_000);
    let stage = submission(&cell, &writer, attempt + 1, vec![], vec![adapter::Mutation::PrepareIndex {
        def: bounded.clone(), lease: rtdb_index::lifecycle::StageLease { owner: b"writer-test".to_vec(), expires_at_micros: 10_000_000 },
    }]);
    assert!(matches!(submit(&mut writer, epoch, stage).await.adapter, Some(Evidence::Applied { .. })));
    assert!(writer.bound_seed_delay().is_some(), "the commit that begins a seed arms its walk");
    assert!(writer.seed_bound_page().await.unwrap());
    let early = submission(&cell, &writer, attempt + 2, vec![], vec![adapter::Mutation::Define(bounded.clone())]);
    assert!(matches!(submit(&mut writer, epoch, early).await.adapter, Some(Evidence::Refused(Refusal::IndexBuilding { .. }))));

    writer.seat_lifecycle().adapter_handoff(Some(epoch)).await.unwrap();
    let mut successor = cell.writer(DATABASE, 2).await;
    let epoch = successor.writes().adapter_writer().await.unwrap().epoch;
    let mut pages = 0;
    while successor.bound_seed_delay().is_some() {
        successor.seed_bound_page().await.unwrap();
        pages += 1;
        assert!(pages < 20, "the walk ends");
    }
    let seeds = bound::bound_seeds_table().table.table_ref();
    assert_eq!(stored_table_rows_at(&successor, seeds, successor.head().cut()).await.len(), 1, "the seed row stays with its generation");

    cell.at(3_000);
    let define = submission(&cell, &successor, attempt + 3, vec![], vec![adapter::Mutation::Define(bounded)]);
    assert!(matches!(submit(&mut successor, epoch, define).await.adapter, Some(Evidence::Applied { .. })));
    let full = submission(&cell, &successor, attempt + 4, vec![], vec![seat(count, true)]);
    assert!(matches!(submit(&mut successor, epoch, full).await.adapter, Some(Evidence::Refused(Refusal::CapacityExceeded(_)))),
        "every row stored before the bound is counted once");
    let replaced = submission(&cell, &successor, attempt + 5, vec![], vec![seat(0, true)]);
    assert!(matches!(submit(&mut successor, epoch, replaced).await.adapter, Some(Evidence::Applied { .. })));
}

#[tokio::test]
async fn a_bound_denial_commits_only_its_receipt_and_replays_under_the_admitted_scope() {
    use rtdb_typed::model::{IndexDef, IndexKind, TotalBound};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let mut definition = adapter_definition();
    definition.indexes.push(IndexDef { name: "seat_count".into(), kind: IndexKind::Total {
        group_by: Vec::new(), sums: Vec::new(), keeps_erased: false, overflow: Default::default(), on_expire: Default::default(),
        bound: Some(TotalBound::new(String::new(), 1, Vec::new())),
    } });
    let scope = DecisionVisibility::unrestricted;
    cell.at(1_000);
    let seat_put = |id| {
        let adapter::Mutation::Put { table, mut row } = put_value(id, b"x") else { unreachable!() };
        row.bound_debits = adapter::BoundDebits::new(vec![adapter::BoundDebit {
            group: adapter::BoundGroup { table: table.clone(), index: "seat_count".into(), scope: Vec::new() },
            disposition: adapter::BoundDisposition::Refuse,
        }]).unwrap();
        adapter::Mutation::Put { table, row }
    };
    let setup = submission(&cell, &writer, 1, vec![], vec![adapter::Mutation::Define(definition), seat_put(b"first")]);
    let setup = writer.writes().adapter_submit(epoch, PRINCIPAL, setup, scope()).await.unwrap();
    assert!(matches!(setup.adapter, Some(Evidence::Applied { .. })));
    cell.at(2_000);
    let request = submission(&cell, &writer, 2, vec![], vec![seat_put(b"second")]);
    let denial = writer.writes().adapter_submit(epoch, PRINCIPAL, request.clone(), scope()).await.unwrap();
    let Some(Evidence::Refused(cause)) = &denial.adapter else { panic!("a recorded bound denial") };
    let (branch, disclosure) = cause.bound_denial().unwrap();
    assert_eq!(branch, Branch::Primary);
    assert_eq!(disclosure.contributors.mutations, std::collections::BTreeSet::from([0]));
    assert_eq!(disclosure.first_crossing, Some(rtdb_typed::submit::BoundCrossing { site: rtdb_typed::submit::SubmitSite::Primary, mutation_index: 0, headroom: 0 }));
    assert_eq!(denial.basis.position(), setup.basis.position() + 1);
    assert_eq!(stored_rows(&writer).await.len(), 1);
    let replay = writer.writes().adapter_submit(epoch, PRINCIPAL, request.clone(), scope()).await.unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.basis, denial.basis);
    assert_eq!(replay.adapter, denial.adapter);
    let mut changed = request.clone();
    let adapter::Mutation::Put { table, row } = &mut changed.ops[0] else { unreachable!() };
    row.bound_debits = adapter::BoundDebits::new(vec![adapter::BoundDebit {
        group: adapter::BoundGroup { table: table.clone(), index: "seat_count".into(), scope: Vec::new() },
        disposition: adapter::BoundDisposition::OweDebt,
    }]).unwrap();
    let denied_retry = writer.writes().adapter_submit(epoch, PRINCIPAL, changed, scope()).await.unwrap();
    assert_eq!(denied_retry.adapter, Some(Evidence::Unrecorded(Refusal::KeyConflict)));
    let checkpoint = writer.forks().retained_root(None).await.unwrap();
    assert!(checkpoint.0 >= writer.write_view().cut_lsn(denial.basis.version()).unwrap().0);
    writer.seat_lifecycle().adapter_handoff(Some(epoch)).await.unwrap();
    let mut successor = cell.writer(DATABASE, 2).await;
    let opened = successor.seat_status().opened_checkpoint().unwrap();
    assert!(opened.0 >= checkpoint.0);
    if opened.0 == checkpoint.0 { assert_eq!(opened, checkpoint); }
    let before = successor.head().cut();
    let wanted = rtdb_tx::transact::ReceiptMatch::AdapterFingerprint(
        rtdb_tx::adapter::submit_fingerprint(&request, &Default::default(), None, None).unwrap(),
    );
    let recovered = successor.writes().anchored_receipt(
        &denial.key, None, rtdb_value::id::Place::Home, wanted,
    ).await.unwrap();
    assert_eq!(recovered.basis, denial.basis);
    assert_eq!(recovered.system_time, denial.system_time);
    assert_eq!(recovered.adapter, denial.adapter);
    assert_eq!(successor.head().cut(), before);
}

#[tokio::test]
async fn an_admitted_fit_condition_commits_and_replays_its_recorded_denial_arm_across_reopen() {
    use rtdb_typed::model::{IndexDef, IndexKind, TotalBound, Value};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let read_scope = DecisionVisibility::unrestricted;
    let mut definition = adapter_definition();
    definition.indexes.push(IndexDef { name: "budget".into(), kind: IndexKind::Total {
        group_by: vec!["value".into()], sums: Vec::new(), keeps_erased: false, overflow: Default::default(), on_expire: Default::default(),
        bound: Some(TotalBound::new(String::new(), 1, vec!["value".into()])),
    } });
    definition.indexes.push(IndexDef { name: "ceiling".into(), kind: IndexKind::Total {
        group_by: Vec::new(), sums: Vec::new(), keeps_erased: false, overflow: Default::default(), on_expire: Default::default(),
        bound: Some(TotalBound::new(String::new(), 2, Vec::new())),
    } });
    let budget = adapter::BoundGroup {
        table: adapter_table(), index: "budget".into(), scope: vec![Value::Binary(b"budget".to_vec())],
    };
    let put_for = |id, value: &[u8]| {
        let adapter::Mutation::Put { table, mut row } = put_value(id, value) else { unreachable!() };
        row.bound_debits = adapter::BoundDebits::new(vec![
            adapter::BoundDebit { group: adapter::BoundGroup { scope: vec![Value::Binary(value.to_vec())], ..budget.clone() }, disposition: adapter::BoundDisposition::Refuse },
            adapter::BoundDebit { group: adapter::BoundGroup { table: table.clone(), index: "ceiling".into(), scope: Vec::new() }, disposition: adapter::BoundDisposition::Refuse },
        ]).unwrap();
        adapter::Mutation::Put { table, row }
    };
    let budget_row = |id| put_for(id, b"budget");
    cell.at(1_000);
    let setup = submission(&cell, &writer, 1, vec![], vec![adapter::Mutation::Define(definition), budget_row(b"first")]);
    let setup = writer.writes().adapter_submit(epoch, PRINCIPAL, setup, read_scope()).await.unwrap();
    assert!(matches!(setup.adapter, Some(Evidence::Applied { .. })));

    cell.at(2_000);
    let mut request = submission(&cell, &writer, 2, vec![], vec![budget_row(b"over-budget")]);
    request.alternative = Some(adapter::Alternative {
        condition: adapter::Condition::AdmittedBoundFit(adapter::AdmittedBoundFit::new(vec![
            budget.clone(),
            adapter::BoundGroup { table: adapter_table(), index: "ceiling".into(), scope: Vec::new() },
            ]).unwrap()),
        on_false: vec![put_for(b"denial", b"denied")],
    });
    let refused = writer.writes().adapter_submit(epoch, PRINCIPAL, request.clone(), DecisionVisibility::unrestricted().with_bound_authority(rtdb_value::labels::BoundAuthority::None)).await.unwrap();
    assert_eq!(refused.adapter, Some(Evidence::Unrecorded(Refusal::Unauthorized.at(adapter::SubmitSite::Condition))));
    assert_eq!(refused.basis.position(), setup.basis.position());
    let committed = writer.writes().adapter_submit(epoch, PRINCIPAL, request.clone(), read_scope()).await.unwrap();
    assert!(matches!(&committed.adapter, Some(Evidence::Applied { branch: Branch::Alternative, fit_denials, .. })
        if fit_denials == &vec![budget]));
    assert_eq!(committed.basis.position(), setup.basis.position() + 1);
    let replay = writer.writes().adapter_submit(epoch, PRINCIPAL, request.clone(), read_scope()).await.unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.adapter, committed.adapter);
    assert_eq!(replay.basis, committed.basis);
    let keys: std::collections::BTreeSet<_> = stored_rows(&writer).await.into_iter().map(|(key, _)| key).collect();
    assert_eq!(keys, [adapter_key(b"first"), adapter_key(b"denial")].into());

    writer.flush_writer().park().await.unwrap();
    let mut reopened = cell.writer(DATABASE, 2).await;
    let reopened_epoch = reopened.writes().adapter_writer().await.unwrap().epoch;
    cell.at(3_000);
    request.retry_key = rtdb_value::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap();
    let decided = reopened.writes().adapter_submit(reopened_epoch, PRINCIPAL, request, read_scope()).await.unwrap();
    assert!(matches!(decided.adapter, Some(Evidence::Applied { branch: Branch::Alternative, .. })));
}

#[tokio::test]
async fn a_typed_submit_bound_to_a_departed_epoch_is_fenced_without_failing_its_group() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (writer, epoch) = writer_with_history(&cell).await;
    let stale = submission(&cell, &writer, 1, vec![], vec![put_value(b"stale", b"x")]);
    let current = submission(&cell, &writer, 2, vec![], vec![put_value(b"current", b"y")]);
    let pipeline = crate::WriterHandle::new(writer);

    let (stale, current) = bijection_effects::join2(
        pipeline.adapter_submit(epoch + 1, PRINCIPAL, stale, None, DecisionVisibility::unrestricted()),
        pipeline.adapter_submit(epoch, PRINCIPAL, current, None, DecisionVisibility::unrestricted()),
    ).await;
    let stale = stale.unwrap_err();
    assert_eq!((stale.code.name, stale.effect()), (ADAPTER_FENCED, OutcomeEffect::MayHaveApplied));
    let (current, seal) = current.unwrap();
    assert!(matches!(current.adapter, Some(Evidence::Applied { .. })));
    frame_sealed_exactly(seal, current.basis.position());
}

#[tokio::test]
async fn a_plain_write_and_a_typed_submit_queued_together_commit_in_one_batch() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (writer, epoch) = writer_with_history(&cell).await;
    let typed = submission(&cell, &writer, 1, vec![], vec![put_value(b"typed", b"t")]);
    let pipeline = crate::WriterHandle::new(writer);

    let (reply, plain) = tokio::sync::oneshot::channel();
    let local = (crate::pipeline::tests::put(9, 1, "plain"), crate::pipeline::writer::Origin::Local(reply));
    let (submit, typed) = queued_submit(epoch, typed);
    pipeline.enqueue_pinned_writes([local, submit]);
    let plain = plain.await.unwrap().unwrap();
    let (typed, seal) = typed.await.unwrap().unwrap();
    assert_eq!(typed.basis.position(), plain.basis.position() + 1, "the typed submit follows the write queued before it");
    let seal = frame_sealed_exactly(seal, typed.basis.position());
    assert!(seal.holds(logkeeper_contract::Lsn(plain.basis.position())), "one batch holds both frames");
}

#[tokio::test]
async fn an_adapter_write_starts_a_due_flush_cut() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    writer.flush_writer().flush().await.unwrap().expect("the setup rows are due");
    writer.flush_cut.upload_gate = Some(Arc::new(tokio::sync::Semaphore::new(0)));

    let write = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"one")]);
    let key = adapter::receipt_key(&PRINCIPAL, &write.retry_key);
    let pipeline = crate::WriterHandle::new(writer);
    let (receipt, _) = pipeline.adapter_submit(epoch, PRINCIPAL, write, None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })));

    let status = pipeline.tx_status(&key).await.unwrap();
    assert_eq!(status.basis, receipt.basis);
    let cut = pipeline.inspect(|db| db.state().cut.clone()).await.expect("the writer ordered the due cut");
    assert_eq!(u64::try_from(cut.hi.unwrap().tx_id.0).unwrap(), receipt.basis.position());
}

#[tokio::test]
async fn a_submission_after_a_beacon_uses_the_next_log_position() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let data_cut = writer.head().cut();
    let writer_epoch = writer.authority().unwrap();
    writer.writes().append_control(writer_epoch, rtdb_format::log_record::ContinuingRecord::Beacon).await.unwrap();
    let beacon = cell.committed(DATABASE).await;
    assert!(beacon.0 > data_cut.basis.position());
    assert_eq!(writer.head().cut(), data_cut);

    let write = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"after the beacon")]);
    let applied = submit(&mut writer, epoch, write.clone()).await;
    assert_eq!(applied.basis.position(), beacon.0 + 1);
    assert!(applied.system_time > data_cut.system_time);
    assert!(matches!(applied.adapter, Some(Evidence::Applied { .. })));

    let mut follower = cell.reader(DATABASE).await;
    let key = adapter::receipt_key(&PRINCIPAL, &write.retry_key);
    let replayed = follower.writes().tx_status(&key).await.unwrap();
    assert_eq!((replayed.basis, replayed.adapter), (applied.basis, applied.adapter));
}

#[tokio::test]
async fn an_unchanged_guard_reads_changes_across_a_flush() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let mut original = vec![put_value(b"k", b"one")];
    for number in 1..13 {
        original.push(put_value(format!("k{number:02}").as_bytes(), b"another row in the range"));
    }
    let write = submission(&cell, &writer, 1, vec![], original);
    let written = submit(&mut writer, epoch, write).await;
    let since = written.basis.position();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");

    let unchanged = || Guard::Unchanged { predicate: ids_between(b"a", b"z"), since };
    let guarded = submission(&cell, &writer, 2, vec![unchanged()], vec![put_value(b"other", b"x")]);
    let held = submit(&mut writer, epoch, guarded).await;
    assert!(matches!(held.adapter, Some(Evidence::Applied { .. })), "nothing in the range changed since: {held:?}");

    let write = submission(&cell, &writer, 3, vec![], vec![put_value(b"k", b"two")]);
    submit(&mut writer, epoch, write).await;
    let guarded = submission(&cell, &writer, 4, vec![unchanged()], vec![put_value(b"other", b"y")]);
    let moved = submit(&mut writer, epoch, guarded).await;
    assert!(matches!(moved.adapter, Some(Evidence::Unrecorded(Refusal::AssertFailed { guard: 0, competitor: Some(_) }) | Evidence::Refused(Refusal::AssertFailed { guard: 0, competitor: Some(_) }))),
        "a later put of a row in range: {moved:?}");
}

/// A reader at a restore marker sees the rows that were live at the cut the restore went back to. A row whose expiry lies
/// between that cut and the last batch the restore took back is live there, so a guard that starts at the marker must see
/// it end. The guard once started at the time of the batch that was taken back, and passed.
#[tokio::test]
async fn a_guard_at_a_restore_marker_sees_a_row_expire_before_the_batches_that_were_taken_back() {
    use rtdb_fold_persisted::persisted::{batch_time, surviving_data_time};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    cell.at(1_000);
    let mut definition = adapter_definition();
    definition.expires = true;
    let write = submission(&cell, &writer, 1, vec![], vec![
        adapter::Mutation::Define(definition), expiring_put(ADAPTER_PLACE, b"soon", 2_000),
    ]);
    let kept = submit(&mut writer, epoch, write).await;
    assert!(matches!(kept.adapter, Some(Evidence::Applied { .. })) && kept.system_time < Timestamp(2_000), "{kept:?}");
    cell.at(3_000);
    let write = submission(&cell, &writer, 2, vec![], vec![put_value(b"zz", b"taken back")]);
    let undone = submit(&mut writer, epoch, write).await;
    assert!(undone.system_time > Timestamp(2_000));
    cell.at(4_000);
    writer.forks().restore_to(kept.system_time).await.unwrap();
    let marker = writer.head().meta.last_restore_marker().unwrap();
    assert_eq!(surviving_data_time(&writer.head(), &writer.buffers, marker).await.unwrap(), Some(kept.system_time));

    let unchanged = || Guard::Unchanged { predicate: ids_between(b"a", b"z"), since: marker.0 };
    cell.at(5_000);
    // First the marker is the head. Then a later write stands above it.
    for (retry, id) in [(3, b"zy"), (4, b"zx")] {
        let guarded = submission(&cell, &writer, retry, vec![unchanged()], vec![put_value(id, b"x")]);
        let answer = submit(&mut writer, epoch, guarded).await;
        assert!(matches!(answer.adapter,
            Some(Evidence::Unrecorded(Refusal::AssertFailed { guard: 0, .. }) | Evidence::Refused(Refusal::AssertFailed { guard: 0, .. }))),
            "the row expired after the marker's time: {answer:?}");
        let write = submission(&cell, &writer, retry + 10, vec![], vec![put_value(b"zz", b"after the restore")]);
        assert!(matches!(submit(&mut writer, epoch, write).await.adapter, Some(Evidence::Applied { .. })));
        assert!(writer.head().cut().basis.version() > marker);
        assert_eq!(batch_time(&writer.head(), &writer.buffers, marker).await.unwrap(), kept.system_time);
    }
}

/// The time of the basis decides which rows it showed. A row that was dead by then is no change, however it left, and one that
/// was live then must still be live at the commit, although no batch writes it when it ends.
#[tokio::test]
async fn a_guard_over_rows_that_expire_holds_until_a_row_of_its_basis_ends() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    cell.at(1_000);
    let mut definition = adapter_definition();
    definition.expires = true;
    let write = submission(&cell, &writer, 1, vec![], vec![
        adapter::Mutation::Define(definition),
        expiring_put(ADAPTER_PLACE, b"soon", 2_000), expiring_put(ADAPTER_PLACE, b"later", 9_000), put_value(b"stays", b"row"),
    ]);
    assert!(matches!(submit(&mut writer, epoch, write).await.adapter, Some(Evidence::Applied { .. })));
    cell.at(3_000);
    let write = submission(&cell, &writer, 2, vec![], vec![put_value(b"zz", b"the basis")]);
    let basis = submit(&mut writer, epoch, write).await;
    assert!(basis.system_time > Timestamp(2_000));

    let unchanged = || Guard::Unchanged { predicate: ids_between(b"a", b"z"), since: basis.basis.position() };
    cell.at(4_000);
    let guarded = submission(&cell, &writer, 3, vec![unchanged()], vec![put_value(b"zy", b"x")]);
    let held = submit(&mut writer, epoch, guarded).await;
    assert!(matches!(held.adapter, Some(Evidence::Applied { .. })), "the dead row was no row of the basis: {held:?}");
    cell.at(10_000);
    let guarded = submission(&cell, &writer, 4, vec![unchanged()], vec![put_value(b"zx", b"x")]);
    let ended = submit(&mut writer, epoch, guarded).await;
    assert!(matches!(ended.adapter,
        Some(Evidence::Unrecorded(Refusal::AssertFailed { guard: 0, .. }) | Evidence::Refused(Refusal::AssertFailed { guard: 0, .. }))),
        "a row of the basis ended: {ended:?}");
}

/// Epochs tell what was recorded, and a row that expires records nothing until its sweep. The guard sees it end.
#[tokio::test]
async fn an_expired_row_refuses_the_guard_and_leaves_an_epoch_expectation_met() {
    use rtdb_tx::adapter::{DomainExpectation, EpochExpectation, FreshPremises};
    use rtdb_value::domain::{DomainDecl, DomainName};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    cell.at(1_000);
    let domain = DomainName::new("watched").unwrap();
    let mut definition = adapter_definition();
    definition.expires = true;
    definition.domain = Some(DomainDecl { name: domain.clone(), partition: None });
    let write = submission(&cell, &writer, 1, vec![], vec![
        adapter::Mutation::Define(definition), expiring_put(ADAPTER_PLACE, b"soon", 5_000),
    ]);
    let basis = submit(&mut writer, epoch, write).await;
    assert!(matches!(basis.adapter, Some(Evidence::Applied { .. })));

    let observing = |epoch| DomainExpectation { domain: domain.clone(), bucket: None, epoch };
    let any = EpochExpectation::new(None, None, vec![observing(None)]).unwrap();
    let observed = writer.head().meta.index().structural_epochs().check(&any, true).unwrap();
    let expected = EpochExpectation::new(Some(observed.catalog), observed.erasure, vec![observing(observed.domains[0])]).unwrap();
    assert!(observed.erasure.is_some() && observed.domains[0].is_some());

    cell.at(10_000);
    let guard = Guard::Unchanged { predicate: ids_between(b"a", b"z"), since: basis.basis.position() };
    let guarded = submission(&cell, &writer, 2, vec![guard], vec![put_value(b"zy", b"x")]);
    let refused = submit(&mut writer, epoch, guarded).await;
    assert!(matches!(refused.adapter,
        Some(Evidence::Unrecorded(Refusal::AssertFailed { guard: 0, .. }) | Evidence::Refused(Refusal::AssertFailed { guard: 0, .. }))),
        "the row of the basis ended: {refused:?}");

    let unguarded = submission(&cell, &writer, 3, vec![], vec![put_value(b"zx", b"x")]);
    let request = GuardedWrite::adapter_admitted(PRINCIPAL, unguarded, DecisionVisibility::unrestricted());
    let premises = FreshPremises { generation: None, epochs: Some(&expected) };
    let applied = writer.apply_serial_transaction(&request, TransactionOrder::Bound { epoch }, premises).await.unwrap().into_receipt();
    assert!(matches!(applied.adapter, Some(Evidence::Applied { .. })), "no record changed the domain: {applied:?}");
}

/// The ledger tells an erase only once its entry is written. A guard that is decided behind an erase in the same queue reads
/// the row masked, and the ledger names an earlier erase of the row alone. It must not take the mask for the basis's own.
#[tokio::test]
async fn a_guard_behind_an_erase_that_the_ledger_does_not_name_yet_does_not_pass() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let write = submission(&cell, &writer, 1, vec![], vec![put_unit(b"k", b"one", b"unit/first")]);
    assert!(matches!(submit(&mut writer, epoch, write).await.adapter, Some(Evidence::Applied { .. })));
    let erase = submission(&cell, &writer, 2, vec![], vec![erase_unit(b"unit/first")]);
    assert!(matches!(submit(&mut writer, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    let write = submission(&cell, &writer, 3, vec![], vec![put_unit(b"k", b"two", b"unit/second")]);
    let since = submit(&mut writer, epoch, write).await.basis.position();

    let erase = submission(&cell, &writer, 4, vec![], vec![erase_unit(b"unit/second")]);
    let unchanged = Guard::Unchanged { predicate: ids_between(b"a", b"z"), since };
    let guarded = submission(&cell, &writer, 5, vec![unchanged], vec![put_value(b"zz", b"x")]);
    let pipeline = crate::WriterHandle::new(writer);
    let (erase, erased) = queued_submit(epoch, erase);
    let (guarded, answer) = queued_submit(epoch, guarded);
    pipeline.enqueue_pinned_writes([erase, guarded]);
    assert!(matches!(erased.await.unwrap().unwrap().0.adapter, Some(Evidence::Applied { .. })));
    let (answer, _) = answer.await.unwrap().unwrap();
    assert!(!matches!(answer.adapter, Some(Evidence::Applied { .. })), "the erase took the row of the basis: {answer:?}");
}

/// Unrun. An erase counts at the position of its own commit, whatever the pass later leaves of the versions that it took. The erase
/// takes both versions of `k`, and of `m` only the one below the version that the basis shows.
#[tokio::test(start_paused = true)]
async fn a_guard_from_before_an_erase_fails_before_and_after_the_pass_emptied_the_versions() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, epoch) = writer_with_history(&cell).await;
    let write = submission(&cell, &root, 1, vec![], vec![put_unit(b"k", b"one", UNIT), put_unit(b"m", b"one", UNIT), put_value(b"p", b"one")]);
    assert!(matches!(submit(&mut root, epoch, write).await.adapter, Some(Evidence::Applied { .. })));
    let write = submission(&cell, &root, 2, vec![], vec![put_unit(b"k", b"two", UNIT), put_value(b"m", b"two")]);
    let since = submit(&mut root, epoch, write).await.basis.position();
    root.forks().retained_root(None).await.unwrap();
    let erase = submission(&cell, &root, 3, vec![], vec![erase_unit(UNIT)]);
    let erased = submit(&mut root, epoch, erase).await;
    assert!(matches!(erased.adapter, Some(Evidence::Applied { .. })));

    let mut retry = 4;
    for emptied in [false, true] {
        if emptied {
            root.forks().retained_root(None).await.unwrap();
            purge_newest(&cell, &root).await;
            assert_eq!(stored_with_unit(&cell, &root, UNIT).await, 0);
            root = { drop(root); cell.writer(DATABASE, 2).await };
        }
        let epoch = root.writes().adapter_writer().await.unwrap().epoch;
        for (from, to, basis, holds) in [
            (b"k", b"l", since, false), (b"m", b"n", since, false), (b"p", b"q", since, true),
            (b"k", b"n", erased.basis.position(), true),
        ] {
            let unchanged = Guard::Unchanged { predicate: ids_between(from, to), since: basis };
            let guarded = submission(&cell, &root, retry, vec![unchanged], vec![put_value(b"zz", b"x")]);
            retry += 1;
            let answer = submit(&mut root, epoch, guarded).await;
            assert_eq!(matches!(answer.adapter, Some(Evidence::Applied { .. })), holds,
                "the rows from {from:?} since {basis}, emptied: {emptied}: {answer:?}");
        }
    }
}

#[tokio::test]
async fn granted_native_writes_replay_after_expiry_and_writer_handoff() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (writer, epoch) = writer_with_history(&cell).await;
    let request = put(11, 11, "applied");
    let vacant = put(12, 12, "vacant");
    let pipeline = crate::WriterHandle::new(writer);
    let expired = pipeline.transact_at_epoch(request.clone(), epoch, Timestamp::MIN).await.unwrap_err();
    assert_eq!((&expired.code, expired.effect()), (&crate::errors::WORKLOAD_GRANT, OutcomeEffect::MayHaveApplied));

    let committed = pipeline.transact_at_epoch(request.clone(), epoch, Timestamp::MAX).await.unwrap();
    assert!(!committed.replayed);
    let expected = Receipt { replayed: true, ..committed };
    assert_eq!(pipeline.transact_at_epoch(request.clone(), epoch, Timestamp::MIN).await.unwrap(), expected);

    pipeline.adapter_handoff(Some(epoch)).await.unwrap();
    let successor = crate::WriterHandle::new(cell.writer(DATABASE, 2).await);
    assert_eq!(successor.transact_at_epoch(request, epoch, Timestamp::MAX).await.unwrap(), expected);
    let stale = successor.transact_at_epoch(vacant, epoch, Timestamp::MAX).await.unwrap_err();
    assert_eq!((stale.code.name, stale.effect()), (rtdb_value::error::WRITER_EPOCH_STALE, OutcomeEffect::MayHaveApplied));
}

#[tokio::test]
async fn successors_read_the_absorbed_original_before_retry() {
    use rtdb_tx::transact::ReceiptMatch;
    use rtdb_value::id::Place;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let first = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"one"), put_value(b"second", b"two")]);
    let changed = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"one"), put_value(b"second", b"changed")]);
    let missing = submission(&cell, &writer, 2, vec![], vec![put_value(b"k", b"two")]);
    let absent = GuardedWrite::adapter(PRINCIPAL, missing.clone()).key;
    let wanted = |submit| ReceiptMatch::AdapterFingerprint(
        rtdb_tx::adapter::submit_fingerprint(submit, &Default::default(), None, None).unwrap(),
    );
    let original = submit(&mut writer, epoch, first.clone()).await;
    assert!(matches!(&original.adapter, Some(Evidence::Applied { .. })));

    let checkpoint = writer.forks().retained_root(None).await.unwrap();
    let occurrence = writer.write_view().cut_lsn(original.basis.version()).unwrap();
    assert!(checkpoint.0 >= occurrence.0);
    for node in [2, 1, 2, 1] {
        writer = cell.writer(DATABASE, node).await;
        let opened = writer.seat_status().opened_checkpoint().unwrap();
        assert!(opened.0 >= checkpoint.0);
        if opened.0 == checkpoint.0 { assert_eq!(opened, checkpoint); }
        let before = writer.head().cut();
        let recovered = writer.writes().anchored_receipt(&original.key, None, Place::Home, wanted(&first)).await.unwrap();
        assert_eq!(recovered.system_time, original.system_time);
        assert_eq!(recovered.basis, original.basis);
        assert_eq!(recovered.adapter, original.adapter);
        let conflict = writer.writes().anchored_receipt(&original.key, None, Place::Home, wanted(&changed)).await.unwrap_err();
        assert_eq!(conflict.code, rtdb_tx::errors::IDEMPOTENCY_KEY);
        let miss = writer.writes().anchored_receipt(&absent, None, Place::Home, wanted(&missing)).await.unwrap_err();
        assert_eq!(miss.code, rtdb_tx::errors::UNKNOWN_TRANSACTION);
        assert_eq!(writer.head().cut(), before);
        if node == 2 {
            writer.seat_lifecycle().adapter_handoff(None).await.unwrap();
        }
    }
    let before = writer.head().cut();
    assert_eq!(submit(&mut writer, epoch, first).await, Receipt { replayed: true, ..original });
    assert_eq!(writer.head().cut(), before);
}

#[tokio::test]
async fn a_serial_submit_replays_after_writer_handoff_and_fences_only_a_miss() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;

    let first = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"one")]);
    let error = writer.writes().adapter_submit(epoch + 1, PRINCIPAL, first.clone(), DecisionVisibility::unrestricted())
        .await.unwrap_err();
    assert_eq!((error.code.name, error.effect()), (ADAPTER_FENCED, OutcomeEffect::MayHaveApplied));
    assert_eq!(error.context.get("epoch").and_then(|epoch| epoch.as_u64()), Some(epoch));

    let committed = submit(&mut writer, epoch, first.clone()).await;
    assert!(matches!(&committed.adapter, Some(Evidence::Applied { .. })));
    let handed = writer.seat_lifecycle().adapter_handoff(Some(epoch)).await.unwrap();
    assert_eq!(handed.epoch, epoch);

    let mut successor = cell.writer(DATABASE, 2).await;
    assert_eq!(successor.role(), Role::Writer(rtdb_value::coord::WriterEpoch(handed.version + 1)),
        "the successor's seal over the version the handoff names installs the epoch after it");
    assert_ne!(handed.last_writer, [0; 32]);
    assert!(successor.head().cut().basis.position() >= handed.cut.basis.position(), "the successor opens past the handed-off cut");
    let before = successor.head().cut();
    let replay = submit(&mut successor, epoch, first).await;
    assert_eq!(replay, Receipt { replayed: true, ..committed });
    let second = submission(&cell, &successor, 2, vec![], vec![put_value(b"k", b"two")]);
    let error = successor.writes().adapter_submit(epoch, PRINCIPAL, second, DecisionVisibility::unrestricted())
        .await.unwrap_err();
    assert_eq!((error.code.name, error.effect()), (ADAPTER_FENCED, OutcomeEffect::MayHaveApplied));
    assert_eq!(successor.head().cut(), before);
}

#[tokio::test]
async fn a_handoff_fences_the_old_writer_so_the_successors_seal_lands_at_once() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let Role::Writer(writer_epoch) = writer.role() else { panic!("a serving writer") };
    assert_eq!(writer.seat_status().occupancy(), crate::SeatOccupancy::Occupied(writer_epoch));

    let handed = writer.seat_lifecycle().adapter_handoff(Some(epoch)).await.unwrap();
    assert_eq!(writer.seat_status().occupancy(), crate::SeatOccupancy::HandedOff);
    let head = cell.logs.head(DATABASE).await.unwrap();
    assert_eq!(head.version, HeadVersion(handed.version), "the head still names the handed-off writer");
    let segment = head.value.segment().expect("awake");
    assert!(cell.logs.handle(1).query(&segment).await.unwrap().fenced, "the old writer fenced its own segment");
    assert!(writer.apply_transaction(&put(2, 2, "after the handoff")).await.is_err(), "the old writer appends nothing more");
    let again = writer.seat_lifecycle().adapter_handoff(Some(epoch)).await.unwrap_err();
    assert_eq!(again.effect(), OutcomeEffect::MayHaveApplied, "a repeat never says that the epoch was not handed off");

    let claimed = cell.logs.handle(2)
        .seal(logkeeper_contract::SealEnvelope::new(&segment.genesis.db, HeadVersion(handed.version), Next::Hot { checkpoint: None, last_allowed: None })).await
        .expect("the successor's seal does not wait for the keepers to find the old writer silent");
    assert_eq!(claimed.head().version, HeadVersion(handed.version + 1));
    assert_eq!(writer.seat_status().occupancy(), crate::SeatOccupancy::HandedOff, "a successor's seal elsewhere leaves this database handed off");
}

#[tokio::test]
async fn a_handoff_whose_fence_has_no_answer_may_have_applied() {
    use logkeeper_contract::{Refusal, WriteError};
    use logkeeper_testkit::{FaultLog, LogCall};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let faults = Arc::new(FaultLog::new(cell.logs.handle(1)));
    let mut writer = cell.logs.writer_on(DATABASE, 1, Arc::clone(&faults)).await.unwrap();
    writer.apply_transaction(&put(1, 1, "history")).await.unwrap();
    let epoch = define_rows(&cell, &mut writer).await;

    let elsewhere = writer.seat_lifecycle().adapter_handoff(Some(epoch + 1)).await.unwrap_err();
    assert_eq!(elsewhere.effect(), OutcomeEffect::NotApplied, "nothing is fenced for another epoch");
    faults.inject(LogCall::Fence, WriteError::Definite(Refusal::Unreachable));
    let open = writer.seat_lifecycle().adapter_handoff(Some(epoch)).await.unwrap_err();
    assert_eq!(faults.pending(LogCall::Fence), 0);
    assert_eq!(open.effect(), OutcomeEffect::MayHaveApplied);
    let again = writer.seat_lifecycle().adapter_handoff(Some(epoch)).await.unwrap_err();
    assert_eq!(again.effect(), OutcomeEffect::MayHaveApplied, "a repeat does not say that the first fence did not land");
    assert!(writer.apply_transaction(&put(2, 2, "after the fence")).await.is_err());
}

#[tokio::test]
async fn a_writer_woken_again_on_a_handed_off_database_is_no_longer_handed_off() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let handed = writer.seat_lifecycle().adapter_handoff(Some(epoch)).await.unwrap();

    let log = cell.logs.database_log(Arc::new(cell.logs.handle(1)), DATABASE);
    let Sealed::Hot { head: sealed, writer: keeper_writer } = log.heads().seal(logkeeper_contract::SealEnvelope::new(&log.db, HeadVersion(handed.version), Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap()
    else { panic!("a seal to Hot returns the writer") };
    let won = Won::failover(log, keeper_writer, cell.store.as_ref(), sealed).await.unwrap();
    writer.seat_lifecycle().open_writer(won).await.unwrap();
    assert_eq!(writer.seat_status().occupancy(), crate::SeatOccupancy::Occupied(rtdb_value::coord::WriterEpoch(handed.version + 1)));
    assert_eq!(writer.role(), Role::Writer(rtdb_value::coord::WriterEpoch(handed.version + 1)));
}

#[tokio::test]
async fn an_equivocation_of_unknown_outcome_quarantines_keyed_retries_across_writer_replacement() {
    use logkeeper_contract::{UnknownCause, WriteError};
    use logkeeper_testkit::{FaultLog, LogCall};
    use rtdb_value::error::{AnomalyCategory, WRITER_QUARANTINED};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let faults = Arc::new(FaultLog::new(cell.logs.handle(1)));
    let mut writer = cell.logs.writer_on(DATABASE, 1, Arc::clone(&faults)).await.unwrap();
    writer.apply_transaction(&put(1, 1, "history")).await.unwrap();
    let epoch = define_rows(&cell, &mut writer).await;
    let seal = writer.write_view().tip_seal().await.unwrap().and_then(|tip| tip.seal).expect("a committed batch");
    let before = cell.incidents.count(crate::incidents::WRITER_EQUIVOCATED_TOTAL);

    let write = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"v")]);
    faults.inject(LogCall::Append, WriteError::unknown(UnknownCause::Equivocated { held: Some(Box::new(seal)), sent: Box::new(seal) }));
    let interrupted = writer.writes().adapter_submit(epoch, PRINCIPAL, write.clone(), rtdb_value::labels::DecisionVisibility::unrestricted()).await.unwrap_err();
    assert_eq!((interrupted.category(), interrupted.code.name), (AnomalyCategory::Interrupted, rtdb_log::errors::WRITER_EQUIVOCATED.name),
        "{interrupted:?}");
    assert!(cell.incidents.count(crate::incidents::WRITER_EQUIVOCATED_TOTAL) > before, "the incident is counted");
    assert!(writer.seat.phase.writer().is_none(), "the writer is withdrawn");
    let refused = writer.writes().adapter_submit(epoch, PRINCIPAL, write, rtdb_value::labels::DecisionVisibility::unrestricted()).await.unwrap_err();
    assert_eq!((refused.category(), refused.code.name), (AnomalyCategory::Conflict, WRITER_QUARANTINED));
    let report = writer.seat.equivocation.take().expect("the writer reports equivocation to the acting cell");
    assert!(!report.genesis.is_empty());
    assert!(report.held.is_some());
    assert!(!report.sent.is_empty());
}

#[tokio::test]
async fn a_typed_table_takes_no_declaration_of_an_untyped_write() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let write = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"one")]);
    submit(&mut writer, epoch, write).await;

    let visibility = rtdb_tx::transact::Declaration::Visibility(rtdb_value::labels::Visibility { column: "label".into() });
    let declared = writer.apply_transaction(&request(2, CatalogEffect::Declare { table: adapter_table().table_ref(), change: visibility })).await.unwrap();
    assert!(matches!(&declared.outcome, Outcome::Refused { error } if error.code.name == "rtdb/system-table"), "{declared:?}");
}

#[tokio::test]
async fn a_retry_after_its_receipt_expired_is_refused_rather_than_applied_again() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let first = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"one")]);
    let applied = submit(&mut writer, epoch, first.clone()).await;
    assert!(matches!(applied.adapter, Some(Evidence::Applied { .. })), "{applied:?}");

    let retention = rtdb_tx::transact::adapter_receipt_retention(writer.options.adapter_receipt_retention, writer.head().meta.readable_window());
    cell.at(applied.system_time.0 + i64::try_from(retention.as_micros()).unwrap() + 1);
    // A retention of D_seg ages the segment out on the keepers' clock, so the node reopens its writer on a fresh one.
    drop(writer);
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    writer.apply_transaction(&put(2, 2, "witnessed")).await.unwrap();
    writer.apply_transaction(&put(3, 3, "folds the witness")).await.unwrap();
    assert!(writer.head().meta.witnessed_lo().is_some_and(|lo| lo.0 > applied.system_time.0), "the keepers' witness folded");

    let retried = submit(&mut writer, epoch, first).await;
    assert_eq!(retried.adapter, Some(Evidence::Unrecorded(Refusal::KeyExpired)), "{retried:?}");
}

#[tokio::test]
async fn a_cut_names_the_digest_of_the_frame_committed_at_it() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let write = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"one")]);
    let first = submit(&mut writer, epoch, write).await;
    let write = submission(&cell, &writer, 2, vec![], vec![put_value(b"k", b"two")]);
    let second = submit(&mut writer, epoch, write).await;
    let Some(Evidence::Applied { batch_digest, .. }) = first.adapter else { panic!("a writing adapter receipt"); };
    let at_first = writer.write_view().adapter_frame_digest(first.basis.position()).await.unwrap();
    assert_ne!(at_first, batch_digest);
    assert_eq!(writer.write_view().adapter_frame_digest(first.basis.position()).await.unwrap(), at_first, "the digest is stable");
    assert_ne!(writer.write_view().adapter_frame_digest(second.basis.position()).await.unwrap(), at_first, "each position's own frame");
    let beyond = writer.write_view().adapter_frame_digest(second.basis.position() + 1).await;
    assert_eq!(beyond.unwrap_err().code.name, "rtdb.adapter/frame-unavailable");
}

#[tokio::test]
async fn the_writers_tip_seal_verifies_under_its_segment_and_covers_its_last_commit() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let write = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"one")]);
    let applied = submit(&mut writer, epoch, write).await;
    let tip = writer.write_view().tip_seal().await.unwrap().expect("the writer holds its seat");
    let seal = tip.seal.expect("the writer appended to its segment");
    assert!(seal.verifies_batch(&tip.genesis.header()), "signed by the segment's writer key");
    assert!(seal.last.0 >= applied.basis.position() && seal.commit >= seal.last, "a committed batch end at or above the cut");
    let again = writer.write_view().tip_seal().await.unwrap().unwrap().seal.unwrap();
    assert_eq!((again.last, again.chain, again.previous), (seal.last, seal.chain, seal.previous), "the same tip, sealed again");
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
    exact.verify().expect("the frame opens under its batch's seal");
    let at = exact.position().unwrap();
    assert_eq!(exact.frame.opening.header.coordinates().unwrap().version(at).unwrap().0, position, "the submit's own frame");
    seals_exactly(Some(exact.witness), position)
}

#[tokio::test]
async fn a_clamped_add_replays_the_committed_delta_and_exact_seal() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let clamped = || add(b"counter", 4, 0, 5, Overflow::Clamp);
    let initial = submission(&cell, &writer, 1, vec![], vec![clamped()]);
    let first = submit(&mut writer, epoch, initial).await;
    let Some(Evidence::Applied { adds, .. }) = &first.adapter else { panic!("expected an applied receipt: {first:?}") };
    assert_eq!(adds.as_slice(), &[AddResult { mutation_ordinal: 0, effective_delta: 4 }], "an absent row reads as zero");
    let crossed = submission(&cell, &writer, 2, vec![], vec![clamped()]);
    let applied = submit(&mut writer, epoch, crossed.clone()).await;
    let Some(Evidence::Applied { adds, .. }) = &applied.adapter else { panic!("expected an applied receipt: {applied:?}") };
    assert_eq!(adds.as_slice(), &[AddResult { mutation_ordinal: 0, effective_delta: 1 }], "the largest part of the delta inside the bounds");
    assert_eq!(counter_of(&writer, b"counter").await, Some(5));
    let at = applied.basis.position();
    let seal = frame_sealed_exactly(writer.write_view().adapter_exact_seal(&applied, CommitRequirement::Standard).await.unwrap(), at);

    let exhausted = submission(&cell, &writer, 3, vec![], vec![clamped()]);
    let zero = submit(&mut writer, epoch, exhausted).await;
    assert!(zero.basis.position() > at);
    let Some(Evidence::Applied { adds, .. }) = &zero.adapter else { panic!("expected an applied zero-delta receipt: {zero:?}") };
    assert_eq!(adds.as_slice(), &[AddResult { mutation_ordinal: 0, effective_delta: 0 }]);
    assert_eq!(counter_of(&writer, b"counter").await, Some(5));
    let head = writer.head().cut();
    let replayed = submit(&mut writer, epoch, crossed).await;
    assert!(replayed.replayed);
    assert_eq!(writer.head().cut(), head);
    assert_eq!(replayed.basis, applied.basis);
    assert_eq!(replayed.adapter, applied.adapter);
    let original = frame_sealed_exactly(writer.write_view().adapter_exact_seal(&replayed, CommitRequirement::Standard).await.unwrap(), at);
    assert_eq!((original.last, original.chain), (seal.last, seal.chain));
}

#[tokio::test]
async fn a_follower_and_a_reopened_reader_derive_the_leaders_head_sections() {
    use rtdb_index::section::Sign;
    use rtdb_typed::{index_projection::section_key, model::{IndexDef, IndexKind}};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut leader = cell.writer(DATABASE, 1).await;
    let epoch = leader.writes().adapter_writer().await.unwrap().epoch;
    let mut definition = adapter_definition();
    definition.indexes.push(IndexDef {
        name: "by_value".into(),
        kind: IndexKind::Ordered { columns: vec!["value".into()] },
    });
    let request = submission(&cell, &leader, 1, vec![], vec![adapter::Mutation::Define(definition.clone())]);
    let receipt = submit(&mut leader, epoch, request).await;
    assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "{receipt:?}");

    let owner = Arc::new(());
    let mut follower_seat = cell.reader(DATABASE).await;
    let mut follower = follower_seat.open_replica_follower(&owner).await.unwrap().follower;
    assert_eq!(follower.position().0, receipt.basis.position());

    for (retry, ops) in [
        (2, vec![put_value(b"updated", b"before"), put_value(b"deleted", b"only")]),
        (3, vec![put_value(b"updated", b"after")]),
        (4, vec![delete(b"deleted")]),
    ] {
        let request = submission(&cell, &leader, retry, vec![], ops);
        let receipt = submit(&mut leader, epoch, request).await;
        assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "{receipt:?}");
        follower.catch_up_to(logkeeper_contract::Lsn(receipt.basis.position())).await.unwrap();
    }

    let head = leader.head();
    let table = definition.table.table_ref();
    let generation = head.meta.definition_at(&table, head.cut().system_time).unwrap().generation;
    let key = section_key(&definition, "by_value", generation).unwrap();
    let sections = |head: &rtdb_fold_persisted::head::HeadState| {
        head.live().head_sections(&key).map(|section| section.section()).collect::<Vec<_>>()
    };
    let expected = sections(&head);
    let entries = expected.iter().flat_map(|section| section.entries()).collect::<Vec<_>>();
    assert_eq!(entries.iter().filter(|entry| entry.sign == Sign::Plus).count(), 3);
    assert_eq!(entries.iter().filter(|entry| entry.sign == Sign::Minus).count(), 2);

    let followed = follower.head().unwrap();
    assert_eq!(followed.cut(), head.cut());
    assert_eq!(sections(followed), expected);

    let replayed = cell.reader(DATABASE).await.head();
    assert_eq!(replayed.cut(), head.cut());
    assert_eq!(sections(&replayed), expected);
}

#[tokio::test]
async fn a_submit_asking_for_an_exact_seal_always_gets_one_for_the_batch_it_ends() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    for retry in 1..=3 {
        let write = submission(&cell, &writer, retry, vec![], vec![put_value(b"k", b"v")]);
        let receipt = submit(&mut writer, epoch, write).await;
        let seal = frame_sealed_exactly(writer.write_view().adapter_exact_seal(&receipt, CommitRequirement::Standard).await.unwrap(), receipt.basis.position());
        assert_eq!(seal.last.0, receipt.basis.position(), "the original seal of the batch it ends");
    }
}

#[tokio::test]
async fn a_read_asking_for_an_exact_seal_inside_a_batch_gets_the_seal_of_that_batch() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, _) = writer_with_history(&cell).await;
    let writer_epoch = writer.authority().unwrap();
    let beacon = rtdb_format::log_record::ContinuingRecord::Beacon;
    let end = writer.writes().append_group(writer_epoch, vec![beacon.clone(), beacon]).await.unwrap().0;
    let inside = seals_exactly(writer.write_view().exact_seal(end - 1).await.unwrap(), end - 1);
    let at_end = seals_exactly(writer.write_view().exact_seal(end).await.unwrap(), end);
    assert_eq!(inside.last.0, end, "the cut inside the batch is held by the batch ending at its end");
    assert_eq!((inside.previous_last, inside.previous, inside.chain), (at_end.previous_last, at_end.previous, at_end.chain), "one batch");
    assert!(inside.commit >= inside.last, "the writer still holds the batch end, so it signs the seal as committed");
}

#[tokio::test]
async fn a_writer_of_one_stream_appends_no_reserved_shard_record_and_goes_on_serving() {
    use rtdb_format::log_record::{ContinuingRecord as Record, Record as Operation};
    use rtdb_value::schema::Schema as _;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, _) = writer_with_history(&cell).await;
    let writer_epoch = writer.authority().unwrap();
    for bytes in [[0xc2, 0x03, 0], [0xca, 0x03, 0]] {
        let operation = Operation::try_decode(&bytes).unwrap();
        let refused = writer.writes().append_group(writer_epoch, vec![Record::Beacon, Record::Extension(operation)]).await.unwrap_err();
        assert_eq!(refused.code, rtdb_format::errors::RECORD_EXTENSION_UNSUPPORTED);
    }
    writer.writes().append_group(writer_epoch, vec![Record::Beacon]).await.unwrap();
}

#[tokio::test]
async fn a_submit_and_a_read_at_its_cut_get_the_exact_seal_of_its_batch_while_the_tip_seal_covers_it() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let write = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"one")]);
    let first = submit(&mut writer, epoch, write).await.basis.position();
    assert_eq!(seals_exactly(writer.write_view().exact_seal(first).await.unwrap(), first).last.0, first);
    let write = submission(&cell, &writer, 2, vec![], vec![put_value(b"k", b"two")]);
    let second = submit(&mut writer, epoch, write).await.basis.position();
    seals_exactly(writer.write_view().exact_seal(first).await.unwrap(), first);
    let covering = writer.write_view().tip_seal().await.unwrap().unwrap().seal.unwrap();
    assert!(covering.last.0 >= second && covering.last.0 > first, "the tip seal covers the earlier cut without being its batch's");
    assert!(writer.write_view().exact_seal(second + 1).await.unwrap().is_none(), "no seal of a batch not yet written");
}

#[tokio::test]
async fn a_resend_after_its_batch_left_the_writers_segment_answers_the_same_exact_seal() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let write = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"v")]);
    let applied = submit(&mut writer, epoch, write.clone()).await;
    let first = writer.write_view().adapter_exact_seal(&applied, CommitRequirement::Standard).await.unwrap().expect("a fresh submit is sealed");
    let mut changed = applied.clone();
    changed.system_time.0 += 1;
    let Some(Evidence::Applied { head, .. }) = &mut changed.adapter else { panic!("applied submit") };
    head.time = Some(changed.system_time);
    assert!(Anomaly::from(writer.write_view().adapter_exact_seal(&changed, CommitRequirement::Standard).await.unwrap_err()).prior_use_unknown());
    let mut changed = applied.clone();
    let Some(Evidence::Applied { batch_digest, .. }) = &mut changed.adapter else { panic!("applied submit") };
    batch_digest[0] ^= 1;
    assert!(writer.write_view().reopen_adapter_frame(&changed, CommitRequirement::Standard).await.is_err());

    drop(writer);
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let stored = seals_exactly(writer.write_view().exact_seal(applied.basis.position()).await.unwrap(), applied.basis.position());
    let signed = first.witness.seal.unwrap();
    assert_eq!((stored.last, stored.previous_last, stored.previous, stored.chain), (signed.last, signed.previous_last, signed.previous, signed.chain),
        "the reopened writer no longer holds the batch, and the keepers serve the seal stored with it");
    let resent = submit(&mut writer, epoch, write).await;
    assert!(resent.replayed && resent.basis == applied.basis, "{resent:?}");
    assert_eq!(writer.write_view().reopen_adapter_frame(&resent, CommitRequirement::Standard).await.unwrap(), Some(first), "the kept seal answers");
}

#[tokio::test]
async fn a_deposed_writer_reopens_no_frame_once_its_lease_lapses() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let write = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"v")]);
    let applied = submit(&mut writer, epoch, write).await;
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    assert!(!writer.db_log.seat().unwrap().has_head_lease());
    assert!(writer.write_view().reopen_adapter_frame(&applied, CommitRequirement::Standard).await.unwrap().is_some(), "the register still names the writer");

    let _successor = cell.writer(DATABASE, 2).await;
    assert!(writer.seat.phase.serving().is_some(), "the writer has not learned of its successor");
    let refused = Anomaly::from(writer.write_view().reopen_adapter_frame(&applied, CommitRequirement::Standard).await.unwrap_err());
    assert_eq!(refused.code.name, "rtdb/no-writer");
    assert!(refused.prior_use_unknown());
}

/// The answer that the window is already set appends nothing, so only a log read can show that the writer was deposed.
#[tokio::test]
async fn a_deposed_writer_does_not_confirm_a_window_its_successor_replaced() {
    use std::time::Duration;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, _) = writer_with_history(&cell).await;
    let (first, second) = (Duration::from_secs(7_200), Duration::from_secs(60));
    writer.set_history_window(first).await.unwrap();
    let head = writer.applied_head().unwrap().cut().basis.position();
    writer.set_history_window(first).await.unwrap();
    assert_eq!(writer.applied_head().unwrap().cut().basis.position(), head, "the window in force appends nothing");

    let mut successor = cell.writer(DATABASE, 2).await;
    successor.set_history_window(second).await.unwrap();
    assert!(writer.seat.phase.serving().is_some(), "the writer has not learned of its successor");
    assert_eq!(writer.set_history_window(first).await.unwrap_err().code.name, "rtdb/no-writer");
    assert_eq!(successor.history_window().unwrap(), second);
}

/// A repeated hold that needs no renewal appends nothing, so only a log read can show that the pin is gone.
#[tokio::test]
async fn a_deposed_writer_does_not_confirm_a_feed_hold_its_successor_released() {
    use rtdb_history::history_pin::{PinClass, PinTerms};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, _) = writer_with_history(&cell).await;
    let cut = writer.applied_head().unwrap().cut();
    let until = Timestamp(cut.system_time.0 + 3_600_000_000);
    let held = writer.forks().pin_feed("consumer", cut.basis.position(), until, PinClass::Read, PinTerms::default()).await.unwrap();
    let repeated = writer.forks().pin_feed("consumer", cut.basis.position(), until, PinClass::Read, PinTerms::default()).await.unwrap();
    assert_eq!(repeated, held, "a repeat answers the first hold");

    let mut successor = cell.writer(DATABASE, 2).await;
    successor.forks().release_pin("consumer").await.unwrap();
    assert!(writer.seat.phase.serving().is_some(), "the writer has not learned of its successor");
    let refused = writer.forks().pin_feed("consumer", cut.basis.position(), until, PinClass::Read, PinTerms::default()).await.unwrap_err();
    assert_eq!(refused.code.name, "rtdb/no-writer");
}

#[tokio::test]
async fn a_resend_after_a_rolled_submit_recovers_the_original_batch_seal() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let write = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"v")]);
    let applied = submit(&mut writer, epoch, write.clone()).await;

    drop(writer);
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let resent = submit(&mut writer, epoch, write).await;
    assert!(resent.replayed && resent.basis == applied.basis, "{resent:?}");
    let taken = writer.write_view().adapter_exact_seal(&resent, CommitRequirement::Standard).await.unwrap();
    let seal = frame_sealed_exactly(taken.clone(), applied.basis.position());
    assert_eq!(seal.last.0, applied.basis.position(), "the batch the submit ended");
    assert_eq!(writer.write_view().adapter_exact_seal(&resent, CommitRequirement::Standard).await.unwrap(), taken, "every resend returns the original batch seal");
}

#[tokio::test]
async fn a_submit_arms_a_row_atomically_replays_the_event_and_clears_the_fired_slot_on_delete() {
use rtdb_row_deadlines::{RowDeadlineIndex};
    use rtdb_history::row_deadline::RowAddress;
    use {rtdb_log::deadline::RowDeadlineHead, rtdb_history::row_deadline::Edit};
    use crate::due::{DueReporter, DueSet, ReportPosition, RowDeadlineDue};
    use rtdb_store::register::Db;
    use std::sync::Mutex;

    #[derive(Default)]
    struct Invitations(Mutex<Vec<RowDeadlineDue>>, Mutex<Vec<RowDeadlineDue>>);

    impl DueReporter for Invitations {
        fn report<'a>(&'a self, _: Uuid, _: ReportPosition, _: &'a DueSet) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn arm_row_deadline<'a>(&'a self, _: Uuid, timer: &'a RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async move {
                self.0.lock().unwrap().push(timer.clone());
                Ok(())
            })
        }

        fn row_deadlines_ended<'a>(&'a self, _: Uuid, ended: &'a [RowDeadlineDue], _: crate::due::HeadRead<'a, std::collections::BTreeSet<Uuid>>) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async move {
                self.1.lock().unwrap().extend_from_slice(ended);
                Ok(())
            })
        }
        fn record_fired_row_deadline<'a>(&'a self, _: Uuid, _: &'a crate::due::RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn reconcile_row_deadlines<'a>(&'a self, _: Uuid, _: crate::due::HeadRead<'a, crate::due::HeldDeadlines>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn clear_ended_row_deadlines<'a>(
            &'a self, _: &'a str, _: Uuid, _: Option<&'a rtdb_log::DatabaseLog>,
            _: rtdb_log::deadline::CopyBasis<&'a rtdb_row_deadlines::ErasedPlaces>, _: &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
        ) -> futures::future::BoxFuture<'a, Result<rtdb_log::deadline::ReviewedCopies>> {
            Box::pin(async { Ok(rtdb_log::deadline::ReviewedCopies { left: rtdb_log::deadline::EndedCopies::Cleared, damaged: Default::default() }) })
        }
    }

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let objects = writer.options.row_deadline_store.clone().unwrap();
    let invitations = Arc::new(Invitations::default());
    writer.options.due_reporter = Some(invitations.clone());

    let key = deadline_key(b"seat");
    let row = RowAddress { table: key.table.clone(), row_key: key.bytes.to_vec() };
    let request = submission(&cell, &writer, 1, vec![], vec![
        put_value(b"seat", b"standing"),
        adapter::Mutation::RowDeadline(adapter::RowDeadlineEdit {
            address: adapter::RowDeadlineAddress { key: key.clone(), role: "expire".into() },
            edit: Edit::SetAtCommit { plus_micros: 10_000 },
        }),
    ]);
    let applied = submit(&mut writer, epoch, request.clone()).await;
    let Some(Evidence::Applied { row_deadlines, .. }) = &applied.adapter else { panic!("expected an applied receipt"); };
    let armed = row_deadlines[0].armed.unwrap();
    assert_eq!(armed.at_micros, applied.system_time.0 + 10_000);
    let repeated = submit(&mut writer, epoch, request).await;
    assert!(repeated.replayed);
    assert_eq!(applied.basis, repeated.basis);
    assert_eq!(applied.adapter, repeated.adapter);
    assert_eq!(invitations.0.lock().unwrap()[0].event_id, armed.event_id);
    assert_eq!(invitations.0.lock().unwrap().len(), 1);
    assert_eq!(adapter_rows(&writer).await, [(b"seat".to_vec(), b"standing".to_vec())]);

    let log = cell.logs.observer(DATABASE);
    let memory = Arc::clone(&writer.options.memory);
    let index = RowDeadlineIndex::new(&objects, &memory, log.db.cell.as_str(), Db(DATABASE));
    let observed = log.head().await.unwrap();
    let RowDeadlineHead::Open(roots) = RowDeadlineHead::from_head(&observed).unwrap() else { panic!("expected an open head"); };
    let (fired, notice) = index.stage_fire(roots, row.clone(), "expire", armed.event_id, armed.at_micros).await.unwrap().unwrap();
    assert_eq!(notice.slot.armed.event_id, armed.event_id);
    log.compare_row_deadline_roots(observed, fired).await.unwrap();

    let deleting = submission(&cell, &writer, 2, vec![], vec![delete(b"seat")]);
    let deleted = submit(&mut writer, epoch, deleting.clone()).await;
    let Some(Evidence::Applied { cancelled, .. }) = &deleted.adapter else { panic!("applied delete: {deleted:?}"); };
    assert_eq!(cancelled, &[adapter::RowDeadlineCancelled {
        mutation_ordinal: 0,
        address: adapter::RowDeadlineAddress { key, role: "expire".into() },
        armed,
    }]);
    let repeated = submit(&mut writer, epoch, deleting).await;
    assert!(repeated.replayed);
    assert_eq!(repeated.adapter, deleted.adapter);
    assert!(adapter_rows(&writer).await.is_empty());
    let RowDeadlineHead::Open(roots) = RowDeadlineHead::from_head(&log.head().await.unwrap()).unwrap()
        else { panic!("expected an open head"); };
    assert!(index.slots(roots, &row).await.unwrap().is_empty());
    assert_eq!(roots.fired, None);
    let ended = invitations.1.lock().unwrap().clone();
    assert_eq!(ended.len(), 1, "the delete ended the one fired slot, after its append settled");
    assert_eq!((ended[0].role.as_str(), ended[0].event_id, ended[0].row_key.as_slice()), ("expire", armed.event_id, row.row_key.as_slice()));
}

#[tokio::test]
async fn a_mixed_deadline_minimum_settles_one_slot_and_replays_its_receipt() {
    use rtdb_row_deadlines::RowDeadlineIndex;
    use rtdb_history::row_deadline::{Edit, RowAddress, Slot};
    use rtdb_log::deadline::RowDeadlineHead;
    use rtdb_store::register::Db;
    use rtdb_typed::submit::DeadlineMinimumArm;

    use crate::due::{DueReporter, DueSet, ReportPosition, RowDeadlineDue};
    use std::sync::Mutex;

    #[derive(Default)]
    struct Invitations(Mutex<Vec<RowDeadlineDue>>);

    impl DueReporter for Invitations {
        fn report<'a>(&'a self, _: Uuid, _: ReportPosition, _: &'a DueSet) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn arm_row_deadline<'a>(&'a self, _: Uuid, timer: &'a RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> {
            self.0.lock().unwrap().push(timer.clone());
            Box::pin(async { Ok(()) })
        }
        fn record_fired_row_deadline<'a>(&'a self, _: Uuid, _: &'a crate::due::RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn reconcile_row_deadlines<'a>(&'a self, _: Uuid, _: crate::due::HeadRead<'a, crate::due::HeldDeadlines>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn row_deadlines_ended<'a>(&'a self, _: Uuid, _: &'a [crate::due::RowDeadlineDue], _: crate::due::HeadRead<'a, std::collections::BTreeSet<Uuid>>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn clear_ended_row_deadlines<'a>(
            &'a self, _: &'a str, _: Uuid, _: Option<&'a rtdb_log::DatabaseLog>,
            _: rtdb_log::deadline::CopyBasis<&'a rtdb_row_deadlines::ErasedPlaces>, _: &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
        ) -> futures::future::BoxFuture<'a, Result<rtdb_log::deadline::ReviewedCopies>> {
            Box::pin(async { Ok(rtdb_log::deadline::ReviewedCopies { left: rtdb_log::deadline::EndedCopies::Cleared, damaged: Default::default() }) })
        }
    }

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let objects = writer.options.row_deadline_store.clone().unwrap();
    let invitations = Arc::new(Invitations::default());
    writer.options.due_reporter = Some(invitations.clone());

    let key = deadline_key(b"seat");
    let row = RowAddress { table: key.table.clone(), row_key: key.bytes.to_vec() };
    let request = submission(&cell, &writer, 1, vec![], vec![
        put_value(b"seat", b"standing"),
        adapter::Mutation::RowDeadline(adapter::RowDeadlineEdit {
            address: adapter::RowDeadlineAddress { key, role: "expire".into() },
            edit: Edit::SetMinimum { at_micros: i64::MAX, plus_micros: 10_000 },
        }),
    ]);
    let applied = submit(&mut writer, epoch, request.clone()).await;
    let Some(Evidence::Applied { row_deadlines, .. }) = &applied.adapter else { panic!("expected an applied receipt"); };
    let [edited] = row_deadlines.as_slice() else { panic!("expected one deadline edit"); };
    let armed = edited.armed.unwrap();
    assert_eq!(edited.minimum_arm, Some(DeadlineMinimumArm::CommitRelative));
    assert_eq!(armed.at_micros, applied.system_time.0 + 10_000);

    let replayed = submit(&mut writer, epoch, request).await;
    assert!(replayed.replayed);
    assert_eq!(replayed.adapter, applied.adapter);

    let log = cell.logs.observer(DATABASE);
    let index = RowDeadlineIndex::new(&objects, &writer.options.memory, log.db.cell.as_str(), Db(DATABASE));
    let RowDeadlineHead::Open(roots) = RowDeadlineHead::from_head(&log.head().await.unwrap()).unwrap()
        else { panic!("expected an open head"); };
    let slots = index.slots(roots, &row).await.unwrap();
    assert_eq!(slots.get("expire"), Some(Slot::Armed(armed)));
    assert_eq!(slots.armed().count(), 1);
    let sent = invitations.0.lock().unwrap();
    let [notice] = sent.as_slice() else { panic!("expected one timer notification"); };
    assert_eq!(notice.event_id, armed.event_id);
    assert_eq!(notice.at_micros, armed.at_micros);
}

#[tokio::test]
async fn arming_and_removing_a_row_share_a_keeper_group_with_other_submits() {
    use crate::due::{DueReporter, DueSet, ReportPosition, RowDeadlineDue};
use rtdb_row_deadlines::{RowDeadlineIndex};
    use rtdb_history::row_deadline::RowAddress;
    use {rtdb_log::deadline::RowDeadlineHead, rtdb_history::row_deadline::Edit};
    use rtdb_store::register::Db;
    use std::sync::Mutex;

    #[derive(Default)]
    struct Invitations(Mutex<Vec<RowDeadlineDue>>);

    impl DueReporter for Invitations {
        fn report<'a>(&'a self, _: Uuid, _: ReportPosition, _: &'a DueSet) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn arm_row_deadline<'a>(&'a self, _: Uuid, timer: &'a RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async move {
                self.0.lock().unwrap().push(timer.clone());
                Ok(())
            })
        }
        fn record_fired_row_deadline<'a>(&'a self, _: Uuid, _: &'a crate::due::RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn reconcile_row_deadlines<'a>(&'a self, _: Uuid, _: crate::due::HeadRead<'a, crate::due::HeldDeadlines>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn row_deadlines_ended<'a>(&'a self, _: Uuid, _: &'a [crate::due::RowDeadlineDue], _: crate::due::HeadRead<'a, std::collections::BTreeSet<Uuid>>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn clear_ended_row_deadlines<'a>(
            &'a self, _: &'a str, _: Uuid, _: Option<&'a rtdb_log::DatabaseLog>,
            _: rtdb_log::deadline::CopyBasis<&'a rtdb_row_deadlines::ErasedPlaces>, _: &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
        ) -> futures::future::BoxFuture<'a, Result<rtdb_log::deadline::ReviewedCopies>> {
            Box::pin(async { Ok(rtdb_log::deadline::ReviewedCopies { left: rtdb_log::deadline::EndedCopies::Cleared, damaged: Default::default() }) })
        }
    }

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let objects = writer.options.row_deadline_store.clone().unwrap();
    let memory = Arc::clone(&writer.options.memory);
    let invites = Arc::new(Invitations::default());
    writer.options.due_reporter = Some(invites.clone());

    let arm = |key: &[u8], role: &str| adapter::Mutation::RowDeadline(adapter::RowDeadlineEdit {
        address: adapter::RowDeadlineAddress { key: deadline_key(key), role: role.to_owned() },
        edit: Edit::Set { at_micros: 10_000 },
    });
    let requests = [
        submission(&cell, &writer, 1, vec![], vec![put_value(b"gone", b"v"), arm(b"gone", "first")]),
        submission(&cell, &writer, 2, vec![], vec![arm(b"gone", "second")]),
        submission(&cell, &writer, 3, vec![], vec![delete(b"gone")]),
        submission(&cell, &writer, 4, vec![], vec![put_value(b"kept", b"v"), arm(b"kept", "first")]),
        submission(&cell, &writer, 5, vec![], vec![put_value(b"plain", b"v")]),
    ];
    let pipeline = crate::WriterHandle::new(writer);
    let (writes, replies): (Vec<_>, Vec<_>) = requests.into_iter()
        .map(|request| queued_submit(epoch, request))
        .unzip();
    pipeline.enqueue_pinned_writes(writes);
    let replies = bijection_effects::join_all(replies).await.into_iter()
        .map(|reply| reply.expect("the writer answers the queued submit"))
        .collect::<Result<Vec<_>>>().unwrap();
    let last = replies.last().unwrap().0.basis.position();
    for (receipt, exact) in &replies {
        assert_eq!(frame_sealed_exactly(exact.clone(), receipt.basis.position()).last.0, last);
    }
    let arming_events: std::collections::BTreeSet<_> = replies[..2].iter().map(|(receipt, _)| {
        let Some(Evidence::Applied { row_deadlines, .. }) = &receipt.adapter else { panic!("{receipt:?}"); };
        row_deadlines[0].armed.unwrap().event_id
    }).collect();
    let Some(Evidence::Applied { cancelled, .. }) = &replies[2].0.adapter else { panic!("expected a delete receipt"); };
    assert_eq!(cancelled.iter().map(|entry| entry.armed.event_id).collect::<std::collections::BTreeSet<_>>(), arming_events);
    let Some(Evidence::Applied { row_deadlines, .. }) = &replies[3].0.adapter else { panic!("expected a surviving arming"); };
    let armed = row_deadlines[0].armed.unwrap();

    let log = cell.logs.observer(DATABASE);
    let index = RowDeadlineIndex::new(&objects, &memory, log.db.cell.as_str(), Db(DATABASE));
    let RowDeadlineHead::Open(roots) = RowDeadlineHead::from_head(&log.head().await.unwrap()).unwrap()
        else { panic!("expected a settled open head"); };
    let address = |id: &[u8]| RowAddress { table: deadline_key(id).table, row_key: deadline_key(id).bytes.to_vec() };
    assert!(index.slots(roots, &address(b"gone")).await.unwrap().is_empty());
    assert_eq!(index.slots(roots, &address(b"kept")).await.unwrap().get("first").map(|slot| slot.schedule()), Some(armed));
    assert_eq!(invites.0.lock().unwrap().iter().map(|due| due.event_id).collect::<Vec<_>>(), vec![armed.event_id]);
}

#[tokio::test]
async fn an_erase_of_a_row_s_visible_version_and_a_table_drop_cancel_its_deadlines_in_the_receipt_and_end_its_fired_slots() {
use rtdb_row_deadlines::{RowDeadlineIndex};
    use rtdb_history::row_deadline::RowAddress;
    use {rtdb_log::deadline::RowDeadlineHead, rtdb_history::row_deadline::Edit};
    use crate::due::{DueReporter, DueSet, ReportPosition, RowDeadlineDue};
    use rtdb_store::register::Db;
    use std::sync::Mutex;

    #[derive(Default)]
    struct Ended(Mutex<Vec<RowDeadlineDue>>);

    impl DueReporter for Ended {
        fn report<'a>(&'a self, _: Uuid, _: ReportPosition, _: &'a DueSet) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn arm_row_deadline<'a>(&'a self, _: Uuid, _: &'a RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn row_deadlines_ended<'a>(&'a self, _: Uuid, ended: &'a [RowDeadlineDue], _: crate::due::HeadRead<'a, std::collections::BTreeSet<Uuid>>) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async move {
                self.0.lock().unwrap().extend_from_slice(ended);
                Ok(())
            })
        }
        fn record_fired_row_deadline<'a>(&'a self, _: Uuid, _: &'a crate::due::RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn reconcile_row_deadlines<'a>(&'a self, _: Uuid, _: crate::due::HeadRead<'a, crate::due::HeldDeadlines>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn clear_ended_row_deadlines<'a>(
            &'a self, _: &'a str, _: Uuid, _: Option<&'a rtdb_log::DatabaseLog>,
            _: rtdb_log::deadline::CopyBasis<&'a rtdb_row_deadlines::ErasedPlaces>, _: &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
        ) -> futures::future::BoxFuture<'a, Result<rtdb_log::deadline::ReviewedCopies>> {
            Box::pin(async { Ok(rtdb_log::deadline::ReviewedCopies { left: rtdb_log::deadline::EndedCopies::Cleared, damaged: Default::default() }) })
        }
    }

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let objects = writer.options.row_deadline_store.clone().unwrap();
    let ended = Arc::new(Ended::default());
    writer.options.due_reporter = Some(ended.clone());
    let arm = |id: &[u8]| adapter::Mutation::RowDeadline(adapter::RowDeadlineEdit {
        address: adapter::RowDeadlineAddress { key: deadline_key(id), role: "expire".into() },
        edit: Edit::Set { at_micros: 10_000 },
    });
    let address = |id: &[u8]| RowAddress { table: deadline_key(id).table, row_key: deadline_key(id).bytes.to_vec() };

    let write = submission(&cell, &writer, 1, vec![], vec![put_unit(b"gone", b"only", UNIT), put_value(b"kept", b"plain"), arm(b"gone"), arm(b"kept")]);
    let armed = submit(&mut writer, epoch, write).await;
    let Some(Evidence::Applied { row_deadlines, .. }) = &armed.adapter else { panic!("expected an applied receipt: {armed:?}") };
    let gone_event = row_deadlines[0].armed.unwrap().event_id;

    let log = cell.logs.observer(DATABASE);
    let memory = Arc::clone(&writer.options.memory);
    let index = RowDeadlineIndex::new(&objects, &memory, log.db.cell.as_str(), Db(DATABASE));
    let observed = log.head().await.unwrap();
    let RowDeadlineHead::Open(roots) = RowDeadlineHead::from_head(&observed).unwrap() else { panic!("expected an open head"); };
    let (fired, _) = index.stage_fire(roots, address(b"gone"), "expire", gone_event, 10_000).await.unwrap().unwrap();
    log.compare_row_deadline_roots(observed, fired).await.unwrap();

    let erase = submission(&cell, &writer, 2, vec![], vec![erase_unit(UNIT)]);
    let erased = submit(&mut writer, epoch, erase).await;
    let Some(Evidence::Applied { cancelled, .. }) = &erased.adapter else { panic!("expected an applied erase: {erased:?}") };
    assert_eq!(cancelled.iter().map(|ended| (ended.mutation_ordinal, ended.address.key.bytes.to_vec(), ended.armed.event_id)).collect::<Vec<_>>(),
        vec![(0, deadline_key(b"gone").bytes.to_vec(), gone_event)], "the erase lists the fired deadline of the row it removes, and no other");
    let RowDeadlineHead::Open(roots) = RowDeadlineHead::from_head(&log.head().await.unwrap()).unwrap() else { panic!("expected an open head"); };
    assert!(index.slots(roots, &address(b"gone")).await.unwrap().is_empty());
    assert!(!index.slots(roots, &address(b"kept")).await.unwrap().is_empty());
    assert_eq!(roots.fired, None);
    assert_eq!(ended.0.lock().unwrap().iter().map(|due| due.event_id).collect::<Vec<_>>(), vec![gone_event], "the fired-unclaimed slot ended");

    let drop = submission(&cell, &writer, 3, vec![], vec![adapter::Mutation::DropTable { table: adapter_table(), permit: [7; 32] }]);
    let dropped = submit(&mut writer, epoch, drop).await;
    let Some(Evidence::Applied { cancelled, .. }) = &dropped.adapter else { panic!("expected an applied drop: {dropped:?}") };
    assert_eq!(cancelled.iter().map(|ended| ended.address.key.bytes.to_vec()).collect::<Vec<_>>(), vec![deadline_key(b"kept").bytes.to_vec()]);
    let RowDeadlineHead::Open(roots) = RowDeadlineHead::from_head(&log.head().await.unwrap()).unwrap() else { panic!("expected an open head"); };
    assert!(index.slots(roots, &address(b"kept")).await.unwrap().is_empty(), "no deadline outlives its table");
}

#[tokio::test(start_paused = true)]
async fn a_fork_family_resolution_and_an_ordinary_multi_row_delete_end_the_removed_rows_deadlines() {
use rtdb_fold_persisted::persisted::history::ForkFrom;
use rtdb_row_deadlines::RowDeadlineIndex;
    use rtdb_history::row_deadline::RowAddress;
    use {rtdb_log::deadline::RowDeadlineHead, rtdb_history::row_deadline::Edit};
    use rtdb_store::register::Db;

    struct Timer;
    impl crate::due::DueReporter for Timer {
        fn report<'a>(&'a self, _: Uuid, _: crate::due::ReportPosition, _: &'a crate::due::DueSet) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn arm_row_deadline<'a>(&'a self, _: Uuid, _: &'a crate::due::RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn record_fired_row_deadline<'a>(&'a self, _: Uuid, _: &'a crate::due::RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn reconcile_row_deadlines<'a>(&'a self, _: Uuid, _: crate::due::HeadRead<'a, crate::due::HeldDeadlines>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn row_deadlines_ended<'a>(&'a self, _: Uuid, _: &'a [crate::due::RowDeadlineDue], _: crate::due::HeadRead<'a, std::collections::BTreeSet<Uuid>>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn clear_ended_row_deadlines<'a>(
            &'a self, _: &'a str, _: Uuid, _: Option<&'a rtdb_log::DatabaseLog>,
            _: rtdb_log::deadline::CopyBasis<&'a rtdb_row_deadlines::ErasedPlaces>, _: &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
        ) -> futures::future::BoxFuture<'a, Result<rtdb_log::deadline::ReviewedCopies>> {
            Box::pin(async { Ok(rtdb_log::deadline::ReviewedCopies { left: rtdb_log::deadline::EndedCopies::Cleared, damaged: Default::default() }) })
        }
    }

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, root_epoch) = writer_with_history(&cell).await;
    let (mut fork, epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    let objects = fork.options.row_deadline_store.clone().unwrap();
    fork.options.due_reporter = Some(Arc::new(Timer));
    let arm = |id: &[u8]| adapter::Mutation::RowDeadline(adapter::RowDeadlineEdit {
        address: adapter::RowDeadlineAddress { key: deadline_key(id), role: "expire".into() },
        edit: Edit::Set { at_micros: 10_000 },
    });
    let applied = submission(&cell, &fork, 1, vec![], vec![
        put_unit(b"erased", b"value", UNIT), arm(b"erased"),
        put_value(b"a", b"value"), arm(b"a"), put_value(b"b", b"value"), arm(b"b"),
        put_value(b"kept", b"value"), arm(b"kept"),
    ]);
    let armed = submit(&mut fork, epoch, applied).await;
    let Some(Evidence::Applied { row_deadlines, .. }) = &armed.adapter else { panic!("applied arm: {armed:?}"); };
    end_idle_hold(&fork).await;
    let erase = submission(&cell, &root, 1, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));

    let log = cell.logs.observer(CHILD);
    let memory = Arc::clone(&fork.options.memory);
    let index = RowDeadlineIndex::new(&objects, &memory, log.db.cell.as_str(), Db(CHILD));
    let address = |id: &[u8]| RowAddress { table: deadline_key(id).table, row_key: deadline_key(id).bytes.to_vec() };
    let roots = |head| match RowDeadlineHead::from_head(&head).unwrap() {
        RowDeadlineHead::Open(roots) => roots,
        head => panic!("expected an open head: {head:?}"),
    };
    assert!(!index.slots(roots(log.head().await.unwrap()), &address(b"erased")).await.unwrap().is_empty());
    let removal = submission(&cell, &fork, 42, vec![], vec![delete(b"a"), delete(b"b")]);
    let deleted = submit(&mut fork, epoch, removal.clone()).await;
    let ended = |receipt: &Receipt| {
        let Some(Evidence::Applied { cancelled, .. }) = &receipt.adapter else { panic!("expected an applied delete: {receipt:?}") };
        cancelled.iter().map(|ended| (ended.mutation_ordinal, ended.address.clone(), ended.armed)).collect::<Vec<_>>()
    };
    let expected: Vec<_> = row_deadlines[1..3].iter().zip(0..)
        .map(|(deadline, ordinal)| (ordinal, deadline.address.clone(), deadline.armed.unwrap())).collect();
    assert_eq!(ended(&deleted), expected);
    let replayed = submit(&mut fork, epoch, removal).await;
    assert!(replayed.replayed);
    assert_eq!(ended(&replayed), expected);
    let after = roots(log.head().await.unwrap());
    for id in [b"erased".as_slice(), b"a", b"b"] {
        assert!(index.slots(after, &address(id)).await.unwrap().is_empty());
    }
    assert!(!index.slots(after, &address(b"kept")).await.unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn an_ancestor_mask_settles_armed_and_fired_slots_in_the_childs_head() {
use rtdb_fold_persisted::persisted::history::ForkFrom;
use rtdb_row_deadlines::RowDeadlineIndex;
    use rtdb_history::row_deadline::RowAddress;
    use {rtdb_log::deadline::RowDeadlineHead, rtdb_history::row_deadline::Edit};
    use rtdb_store::register::Db;

    #[derive(Default)]
    struct Timer(std::sync::Mutex<Vec<crate::due::RowDeadlineDue>>);
    impl crate::due::DueReporter for Timer {
        fn report<'a>(&'a self, _: Uuid, _: crate::due::ReportPosition, _: &'a crate::due::DueSet) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn arm_row_deadline<'a>(&'a self, _: Uuid, _: &'a crate::due::RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn row_deadlines_ended<'a>(&'a self, _: Uuid, due: &'a [crate::due::RowDeadlineDue], _: crate::due::HeadRead<'a, std::collections::BTreeSet<Uuid>>) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async move { self.0.lock().unwrap().extend_from_slice(due); Ok(()) })
        }
        fn record_fired_row_deadline<'a>(&'a self, _: Uuid, _: &'a crate::due::RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn reconcile_row_deadlines<'a>(&'a self, _: Uuid, _: crate::due::HeadRead<'a, crate::due::HeldDeadlines>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn clear_ended_row_deadlines<'a>(
            &'a self, _: &'a str, _: Uuid, _: Option<&'a rtdb_log::DatabaseLog>,
            _: rtdb_log::deadline::CopyBasis<&'a rtdb_row_deadlines::ErasedPlaces>, _: &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
        ) -> futures::future::BoxFuture<'a, Result<rtdb_log::deadline::ReviewedCopies>> {
            Box::pin(async { Ok(rtdb_log::deadline::ReviewedCopies { left: rtdb_log::deadline::EndedCopies::Cleared, damaged: Default::default() }) })
        }
    }

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut parent, parent_epoch) = writer_with_history(&cell).await;
    let put = submission(&cell, &parent, 1, vec![], vec![put_unit(b"gone", b"parent", UNIT), put_value(b"kept", b"parent")]);
    submit(&mut parent, parent_epoch, put).await;
    let (mut child, epoch) = forked_writer(&cell, &mut parent, CHILD, ForkFrom::Head).await;
    let objects = child.options.row_deadline_store.clone().unwrap();
    let reporter = Arc::new(Timer::default());
    child.options.due_reporter = Some(reporter.clone());
    let arm = |id: &[u8], role: &str| adapter::Mutation::RowDeadline(adapter::RowDeadlineEdit {
        address: adapter::RowDeadlineAddress { key: deadline_key(id), role: role.to_owned() },
        edit: Edit::Set { at_micros: 10_000 },
    });
    let write = submission(&cell, &child, 2, vec![], vec![arm(b"gone", "fire"), arm(b"gone", "wait"), arm(b"kept", "wait")]);
    let receipt = submit(&mut child, epoch, write).await;
    let Some(Evidence::Applied { row_deadlines, .. }) = &receipt.adapter else { panic!("applied arm: {receipt:?}"); };
    let event = row_deadlines[0].armed.unwrap().event_id;

    let row = |id: &[u8]| RowAddress { table: adapter_table().table_ref(), row_key: adapter_key(id) };
    let log = cell.logs.observer(CHILD);
    let memory = Arc::clone(&child.options.memory);
    let index = RowDeadlineIndex::new(&objects, &memory, log.db.cell.as_str(), Db(CHILD));
    let read = |head| match RowDeadlineHead::from_head(&head).unwrap() {
        RowDeadlineHead::Open(roots) => roots,
        head => panic!("open deadline head: {head:?}"),
    };
    let head = log.head().await.unwrap();
    let (fired, _) = index.stage_fire(read(head.clone()), row(b"gone"), "fire", event, 10_000).await.unwrap().unwrap();
    log.compare_row_deadline_roots(head, fired).await.unwrap();

    end_idle_hold(&child).await;
    cell.at(20_000);
    let erase = submission(&cell, &parent, 42, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut parent, parent_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    assert!(child.apply_lineage_masks().await.unwrap());
    let after = read(log.head().await.unwrap());
    assert!(index.slots(after, &row(b"gone")).await.unwrap().is_empty());
    assert_eq!(after.fired, None);
    assert_eq!(index.slots(after, &row(b"kept")).await.unwrap().armed().count(), 1);
    let ended: std::collections::BTreeSet<_> = reporter.0.lock().unwrap().iter().map(|due| due.event_id).collect();
    assert_eq!(ended, row_deadlines[..2].iter().map(|deadline| deadline.armed.unwrap().event_id).collect());

    let removal = submission(&cell, &child, 43, vec![], vec![delete(b"gone")]);
    let removed = submit(&mut child, epoch, removal).await;
    assert!(matches!(&removed.adapter, Some(Evidence::Applied { cancelled, .. }) if cancelled.is_empty()), "{removed:?}");
}

#[tokio::test]
async fn retention_collection_preserves_the_deadline_state_settled_by_the_delete() {
use rtdb_row_deadlines::{RowDeadlineIndex};
    use rtdb_history::row_deadline::RowAddress;
    use {rtdb_log::deadline::RowDeadlineHead, rtdb_history::row_deadline::Edit};
    use rtdb_store::register::Db;

    struct Timer;
    impl crate::due::DueReporter for Timer {
        fn report<'a>(&'a self, _: Uuid, _: crate::due::ReportPosition, _: &'a crate::due::DueSet) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn arm_row_deadline<'a>(&'a self, _: Uuid, _: &'a crate::due::RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn record_fired_row_deadline<'a>(&'a self, _: Uuid, _: &'a crate::due::RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn reconcile_row_deadlines<'a>(&'a self, _: Uuid, _: crate::due::HeadRead<'a, crate::due::HeldDeadlines>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn row_deadlines_ended<'a>(&'a self, _: Uuid, _: &'a [crate::due::RowDeadlineDue], _: crate::due::HeadRead<'a, std::collections::BTreeSet<Uuid>>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn clear_ended_row_deadlines<'a>(
            &'a self, _: &'a str, _: Uuid, _: Option<&'a rtdb_log::DatabaseLog>,
            _: rtdb_log::deadline::CopyBasis<&'a rtdb_row_deadlines::ErasedPlaces>, _: &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
        ) -> futures::future::BoxFuture<'a, Result<rtdb_log::deadline::ReviewedCopies>> {
            Box::pin(async { Ok(rtdb_log::deadline::ReviewedCopies { left: rtdb_log::deadline::EndedCopies::Cleared, damaged: Default::default() }) })
        }
    }

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    writer.options.due_reporter = Some(Arc::new(Timer));
    let objects = writer.options.row_deadline_store.clone().unwrap();
    let arm = |id: &[u8]| adapter::Mutation::RowDeadline(adapter::RowDeadlineEdit {
        address: adapter::RowDeadlineAddress { key: deadline_key(id), role: "owner".into() },
        edit: Edit::Set { at_micros: 900_000 },
    });
    cell.at(10_000);
    let put = submission(&cell, &writer, 1, vec![], vec![
        put_value(b"gone", b"v"), put_value(b"kept", b"v"), arm(b"gone"), arm(b"kept"),
    ]);
    submit(&mut writer, epoch, put).await;
    writer.flush_writer().flush().await.unwrap().unwrap();
    let table = adapter_table().table_ref();
    let old_files = table_files(writer.head().catalog(), &table).await;
    assert!(!old_files.is_empty());

    cell.at(20_000);
    let delete = submission(&cell, &writer, 2, vec![], vec![delete(b"gone")]);
    let receipt = submit(&mut writer, epoch, delete).await;
    let Some(Evidence::Applied { cancelled, .. }) = &receipt.adapter else { panic!("applied delete: {receipt:?}"); };
    assert_eq!(cancelled.len(), 1);
    writer.flush_writer().flush().await.unwrap().unwrap();

    let log = cell.logs.observer(DATABASE);
    let read = |head| match RowDeadlineHead::from_head(&head).unwrap() {
        RowDeadlineHead::Open(roots) => roots,
        head => panic!("open deadline head: {head:?}"),
    };
    let settled = read(log.head().await.unwrap());
    cell.at(30_000);
    publish_root(&mut writer, 31).await;
    compact_all(&cell, DATABASE, &mut writer).await;
    cell.at(40_000);
    publish_root(&mut writer, 32).await;
    cell.at(50_000);
    publish_root(&mut writer, 33).await;
    collect_all(&cell).await;
    for file in old_files {
        assert!(!cell.stored(&file).await);
    }
    assert_eq!(read(log.head().await.unwrap()), settled);
    let memory = Arc::clone(&writer.options.memory);
    let index = RowDeadlineIndex::new(&objects, &memory, log.db.cell.as_str(), Db(DATABASE));
    let row = |id: &[u8]| RowAddress { table: table.clone(), row_key: adapter_key(id) };
    assert!(index.slots(settled, &row(b"gone")).await.unwrap().is_empty());
    assert_eq!(index.slots(settled, &row(b"kept")).await.unwrap().armed().count(), 1);
}

#[tokio::test]
async fn the_ordered_expiry_sweep_cancels_row_deadlines_and_replays_its_receipt() {
use rtdb_row_deadlines::{RowDeadlineIndex};
    use rtdb_history::row_deadline::RowAddress;
    use {rtdb_log::deadline::RowDeadlineHead, rtdb_history::row_deadline::Edit};
    use rtdb_store::register::Db;

    struct Timer;
    impl crate::due::DueReporter for Timer {
        fn report<'a>(&'a self, _: Uuid, _: crate::due::ReportPosition, _: &'a crate::due::DueSet) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn arm_row_deadline<'a>(&'a self, _: Uuid, _: &'a crate::due::RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn record_fired_row_deadline<'a>(&'a self, _: Uuid, _: &'a crate::due::RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn reconcile_row_deadlines<'a>(&'a self, _: Uuid, _: crate::due::HeadRead<'a, crate::due::HeldDeadlines>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn row_deadlines_ended<'a>(&'a self, _: Uuid, _: &'a [crate::due::RowDeadlineDue], _: crate::due::HeadRead<'a, std::collections::BTreeSet<Uuid>>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn clear_ended_row_deadlines<'a>(
            &'a self, _: &'a str, _: Uuid, _: Option<&'a rtdb_log::DatabaseLog>,
            _: rtdb_log::deadline::CopyBasis<&'a rtdb_row_deadlines::ErasedPlaces>, _: &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
        ) -> futures::future::BoxFuture<'a, Result<rtdb_log::deadline::ReviewedCopies>> {
            Box::pin(async { Ok(rtdb_log::deadline::ReviewedCopies { left: rtdb_log::deadline::EndedCopies::Cleared, damaged: Default::default() }) })
        }
    }

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let objects = writer.options.row_deadline_store.clone().unwrap();
    writer.options.due_reporter = Some(Arc::new(Timer));
    cell.at(1_000);

    let mut definition = adapter_definition();
    definition.expires = true;
    let expiring = |id: &[u8], expires| {
        let adapter::Mutation::Put { table, mut row } = put_value(id, b"value") else { unreachable!() };
        row.expires = Some(adapter::Instant::At(expires));
        adapter::Mutation::Put { table, row }
    };
    let arm = |id: &[u8], role: &str, at_micros| adapter::Mutation::RowDeadline(adapter::RowDeadlineEdit {
        address: adapter::RowDeadlineAddress { key: deadline_key(id), role: role.into() },
        edit: Edit::Set { at_micros },
    });
    let request = submission(&cell, &writer, 1, vec![], vec![
        adapter::Mutation::Define(definition),
        expiring(b"gone", 10_000), expiring(b"kept", 90_000),
        arm(b"gone", "fire", 5_000), arm(b"gone", "wait", 20_000), arm(b"kept", "wait", 20_000),
    ]);
    let receipt = submit(&mut writer, epoch, request).await;
    let Some(Evidence::Applied { row_deadlines, .. }) = &receipt.adapter else { panic!("applied arm: {receipt:?}"); };
    let expected: Vec<_> = row_deadlines[..2].iter().map(|deadline| adapter::RowDeadlineCancelled {
        mutation_ordinal: 0,
        address: deadline.address.clone(),
        armed: deadline.armed.unwrap(),
    }).collect();

    let row = |id: &[u8]| RowAddress { table: adapter_table().table_ref(), row_key: adapter_key(id) };
    let log = cell.logs.observer(DATABASE);
    let memory = Arc::clone(&writer.options.memory);
    let index = RowDeadlineIndex::new(&objects, &memory, log.db.cell.as_str(), Db(DATABASE));
    let observed = log.head().await.unwrap();
    let roots = |head| match RowDeadlineHead::from_head(&head).unwrap() {
        RowDeadlineHead::Open(roots) => roots,
        head => panic!("open deadline head: {head:?}"),
    };
    cell.at(5_000);
    let (fired, _) = index.stage_fire(roots(observed.clone()), row(b"gone"), "fire", expected[0].armed.event_id, 5_000).await.unwrap().unwrap();
    log.compare_row_deadline_roots(observed, fired).await.unwrap();

    cell.at(10_001);
    let entries = vec![
        adapter::ExpiryEntry { table: adapter_table(), key: adapter_key(b"gone"), expires: 10_000 },
        adapter::ExpiryEntry { table: adapter_table(), key: adapter_key(b"kept"), expires: 10_000 },
    ];
    let swept = writer.order_expiry_sweep(entries.clone()).await.unwrap();
    let Some(Evidence::Applied { cancelled, .. }) = &swept.adapter else { panic!("applied sweep: {swept:?}"); };
    assert_eq!(cancelled, &expected);
    assert!(swept.key.horizon().is_some_and(|horizon| horizon > Timestamp(10_001) && horizon <= Timestamp(60_010_001)),
        "the key ends, and its receipt with it");
    let after = roots(log.head().await.unwrap());
    assert!(index.slots(after, &row(b"gone")).await.unwrap().is_empty());
    assert_eq!(after.fired, None);
    assert_eq!(index.slots(after, &row(b"kept")).await.unwrap().armed().count(), 1);
    assert_eq!(adapter_rows(&writer).await, [(b"kept".to_vec(), b"value".to_vec())]);

    drop(writer);
    let mut reopened = cell.writer(DATABASE, 1).await;
    // The same page again has a key of its own, which tells nothing of the page, and is decided from what is stored.
    let again = reopened.order_expiry_sweep(entries).await.unwrap();
    assert!(!again.replayed && again.key != swept.key);
    assert!(matches!(&again.adapter, Some(Evidence::Applied { cancelled, .. }) if cancelled.is_empty()), "{again:?}");
    assert_eq!(adapter_rows(&reopened).await, [(b"kept".to_vec(), b"value".to_vec())]);
    assert_eq!(index.slots(roots(log.head().await.unwrap()), &row(b"kept")).await.unwrap().armed().count(), 1);
}

/// The first automatic expiry of the restored head lies before the one that the parked base had armed. A restore that stops
/// before its head is public has armed it, so whoever shows that head later owes no timer.
#[tokio::test]
async fn a_parked_restore_arms_its_first_row_expiry_before_its_head_is_public() {
    use crate::due::{DueKey, DuePurpose, DueReporter, DueSet, ReportPosition};
    use rtdb_history::lineage::restore::RestoreScopeChange;
    use rtdb_log::deadline::RowDeadlineHead;
    use rtdb_row_deadlines::RowDeadlineIndex;
    use rtdb_store::register::Db;
    use rtdb_value::coord::TerminalCut;

    #[derive(Default)]
    struct Expiries(std::sync::Mutex<Vec<i64>>, std::sync::atomic::AtomicUsize);
    impl DueReporter for Expiries {
        fn arm_restore(&self, _: Uuid, _: i64) -> futures::future::BoxFuture<'_, Result<()>> {
            self.1.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        }

        fn report<'a>(&'a self, _: Uuid, _: ReportPosition, set: &'a DueSet) -> futures::future::BoxFuture<'a, Result<()>> {
            if let Some(DuePurpose::RowExpiry { at_micros }) = set.by_key().get(&DueKey::RowExpiry) {
                self.0.lock().unwrap().push(*at_micros);
            }
            Box::pin(async { Ok(()) })
        }
        fn record_fired_row_deadline<'a>(&'a self, _: Uuid, _: &'a crate::due::RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn reconcile_row_deadlines<'a>(&'a self, _: Uuid, _: crate::due::HeadRead<'a, crate::due::HeldDeadlines>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn row_deadlines_ended<'a>(&'a self, _: Uuid, _: &'a [crate::due::RowDeadlineDue], _: crate::due::HeadRead<'a, std::collections::BTreeSet<Uuid>>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn clear_ended_row_deadlines<'a>(
            &'a self, _: &'a str, _: Uuid, _: Option<&'a rtdb_log::DatabaseLog>,
            _: rtdb_log::deadline::CopyBasis<&'a rtdb_row_deadlines::ErasedPlaces>, _: &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
        ) -> futures::future::BoxFuture<'a, Result<rtdb_log::deadline::ReviewedCopies>> {
            Box::pin(async { Ok(rtdb_log::deadline::ReviewedCopies { left: rtdb_log::deadline::EndedCopies::Cleared, damaged: Default::default() }) })
        }
    }

    let cell = Cell::new();
    let (log, mut writer, _) = super::seated::restorable(&cell).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    cell.at(1_000);
    let mut definition = adapter_definition();
    definition.expires = true;
    let request = submission(&cell, &writer, 1, vec![], vec![
        adapter::Mutation::Define(definition), expiring_put(ADAPTER_PLACE, b"seat", 2_000),
    ]);
    let kept = submit(&mut writer, epoch, request).await;
    assert!(matches!(kept.adapter, Some(Evidence::Applied { .. })));
    cell.at(1_100);
    let request = submission(&cell, &writer, 2, vec![], vec![expiring_put(ADAPTER_PLACE, b"seat", 9_000)]);
    assert!(matches!(submit(&mut writer, epoch, request).await.adapter, Some(Evidence::Applied { .. })));
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let base = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    drop(writer);

    let observed = log.observe_head().await.unwrap();
    let scope = RestoreScopeChange {
        database: DATABASE.into_bytes(), retry_digest: [7; 32], kept_database: None,
        predecessor_epoch: observed.writer_epoch.0, successor_epoch: base.version.0 + 1,
        pool: log.db.pool.name.as_str().into(), cell: log.db.cell.as_str().into(), cut_time_micros: None, proof: None,
    };
    let to = TerminalCut { position: kept.basis.position(), time_micros: Some(kept.system_time.0) };
    let armed = Arc::new(Expiries::default());
    let mut restorer = cell.storage.recorded_reader_state_at_head(log.clone(), base.clone()).await.unwrap();
    restorer.options.due_reporter = Some(armed.clone());
    // The parked root's object is written between the private park and the exposure.
    cell.faults.fail_next_write(&format!("{ROOTS_OF}{DATABASE}/roots/"));
    restorer.forks().restore_cold_cut(&log, to, base.version, scope, None, None).await.unwrap_err();
    drop(restorer);
    assert!(log.head().await.is_err(), "the restored head is still hidden");
    assert_eq!(*armed.0.lock().unwrap(), [2_000]);
    assert_eq!(armed.1.load(Ordering::SeqCst), 1, "the mark has a due that finishes the restore without a caller");

    let mut later = cell.storage.reader_state(DATABASE).await.unwrap();
    assert!(later.forks().settle_standing_restore(&log, None).await.unwrap().is_some());
    let shown = log.head().await.unwrap();
    let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&shown).await.unwrap() else { panic!("expected an open head"); };
    let index = RowDeadlineIndex::new(later.options.row_deadline_store.as_ref().unwrap(), &later.options.memory, log.db.cell.as_str(), Db(DATABASE));
    assert_eq!(index.next_automatic_expiry(roots).await.unwrap(), Some(2_000), "the timer that stands is the one the head owes");
}

/// Takes every timer and keeps none.
struct SilentTimers;
impl crate::due::DueReporter for SilentTimers {
    fn report<'a>(&'a self, _: Uuid, _: crate::due::ReportPosition, _: &'a crate::due::DueSet) -> futures::future::BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn arm_row_deadline<'a>(&'a self, _: Uuid, _: &'a crate::due::RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }
    fn record_fired_row_deadline<'a>(&'a self, _: Uuid, _: &'a crate::due::RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
    fn reconcile_row_deadlines<'a>(&'a self, _: Uuid, _: crate::due::HeadRead<'a, crate::due::HeldDeadlines>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
    fn row_deadlines_ended<'a>(&'a self, _: Uuid, _: &'a [crate::due::RowDeadlineDue], _: crate::due::HeadRead<'a, std::collections::BTreeSet<Uuid>>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
    fn clear_ended_row_deadlines<'a>(
        &'a self, _: &'a str, _: Uuid, _: Option<&'a rtdb_log::DatabaseLog>,
        _: rtdb_log::deadline::CopyBasis<&'a rtdb_row_deadlines::ErasedPlaces>, _: &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> futures::future::BoxFuture<'a, Result<rtdb_log::deadline::ReviewedCopies>> {
        Box::pin(async { Ok(rtdb_log::deadline::ReviewedCopies { left: rtdb_log::deadline::EndedCopies::Cleared, damaged: Default::default() }) })
    }
}

/// An erase ends the deadlines of the version that a row shows. A restore to a cut between that version and the erase brings
/// none back, although an older version of the row still names its key. Else the old deadline would end a row put afterwards.
#[tokio::test]
async fn a_restore_below_an_erase_leaves_no_deadline_for_a_row_put_afterwards() {
    use rtdb_history::row_deadline::{Edit, RowAddress};
    use rtdb_log::deadline::RowDeadlineHead;
    use rtdb_row_deadlines::RowDeadlineIndex;
    use rtdb_store::register::Db;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    writer.options.due_reporter = Some(Arc::new(SilentTimers));
    let row_key = deadline_key(b"seat");
    let row = RowAddress { table: row_key.table.clone(), row_key: row_key.bytes.to_vec() };
    let arm = adapter::Mutation::RowDeadline(adapter::RowDeadlineEdit {
        address: adapter::RowDeadlineAddress { key: row_key, role: "expire".into() },
        edit: Edit::Set { at_micros: 90_000 },
    });

    cell.at(10_000);
    let request = submission(&cell, &writer, 1, vec![], vec![put_value(b"seat", b"older")]);
    submit(&mut writer, epoch, request).await;
    cell.at(20_000);
    let request = submission(&cell, &writer, 2, vec![], vec![put_unit(b"seat", b"private", b"subject"), arm]);
    let armed = submit(&mut writer, epoch, request).await;
    assert!(matches!(armed.adapter, Some(Evidence::Applied { .. })), "{armed:?}");
    cell.at(30_000);
    let request = submission(&cell, &writer, 3, vec![], vec![erase_unit(b"subject")]);
    let erased = submit(&mut writer, epoch, request).await;
    assert!(matches!(erased.adapter, Some(Evidence::Applied { .. })), "{erased:?}");

    cell.at(40_000);
    writer.forks().restore_to(armed.system_time).await.unwrap();
    cell.at(50_000);
    let request = submission(&cell, &writer, 4, vec![], vec![put_value(b"seat", b"new")]);
    let put = submit(&mut writer, epoch, request).await;
    assert!(matches!(put.adapter, Some(Evidence::Applied { .. })), "{put:?}");

    // The due of the database reads what it fires from this index.
    let log = cell.logs.observer(DATABASE);
    let RowDeadlineHead::Open(roots) = RowDeadlineHead::from_head(&log.head().await.unwrap()).unwrap()
        else { panic!("expected an open head"); };
    let index = RowDeadlineIndex::new(writer.options.row_deadline_store.as_ref().unwrap(), &writer.options.memory, log.db.cell.as_str(), Db(DATABASE));
    assert!(index.slots(roots, &row).await.unwrap().is_empty(), "the deadline of the erased version ended with it");
}

/// A row whose valid time ended keeps its deadline in the live index until a record removes it, and so it does where a birth
/// reads the deadlines back from the folded table.
#[tokio::test]
async fn a_rebuild_keeps_the_deadline_of_a_row_whose_valid_time_ended() {
    use rtdb_history::row_deadline::{Edit, RowAddress};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.options.due_reporter = Some(Arc::new(SilentTimers));
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let mut definition = adapter_definition();
    definition.valid_mode = (true).into();
    let slice = |id: &[u8], to| {
        let adapter::Mutation::Put { table, mut row } = put_value(id, b"value") else { unreachable!() };
        row.valid_from = Some(adapter::Instant::At(0));
        row.valid_to = Some(adapter::Instant::At(to));
        adapter::Mutation::Put { table, row }
    };
    let row_key = deadline_key(b"seat");
    let row = RowAddress { table: row_key.table.clone(), row_key: row_key.bytes.to_vec() };
    let arm = adapter::Mutation::RowDeadline(adapter::RowDeadlineEdit {
        address: adapter::RowDeadlineAddress { key: row_key, role: "expire".into() },
        edit: Edit::Set { at_micros: 90_000 },
    });

    cell.at(10_000);
    let request = submission(&cell, &writer, 1, vec![], vec![adapter::Mutation::Define(definition), slice(b"seat", 20_000), arm]);
    let armed = submit(&mut writer, epoch, request).await;
    assert!(matches!(armed.adapter, Some(Evidence::Applied { .. })), "{armed:?}");
    cell.at(30_000);
    let request = submission(&cell, &writer, 2, vec![], vec![slice(b"other", 80_000)]);
    let later = submit(&mut writer, epoch, request).await;
    assert!(matches!(later.adapter, Some(Evidence::Applied { .. })), "{later:?}");

    let head = writer.head();
    let rebuilt = rtdb_fold_persisted::persisted::folded_row_deadlines(
        &writer.erasure().masked(&head).unwrap(), &writer.buffers(), &writer.options.memory, head.cut(),
    ).await.unwrap();
    assert_eq!(rebuilt.rows.get(&row).unwrap()["expire"].at_micros, 90_000);
}

/// A slice of valid time that an erase took can begin after the erase. When the row comes to show it, its deadline has ended,
/// and a birth or a restore from then on reads none back.
#[tokio::test]
async fn a_rebuild_ends_the_deadline_of_a_row_that_came_to_show_an_erased_version() {
    use rtdb_history::row_deadline::{Edit, RowAddress};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.options.due_reporter = Some(Arc::new(SilentTimers));
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let mut definition = adapter_definition();
    definition.valid_mode = (true).into();
    let within = |put, from, to| {
        let adapter::Mutation::Put { table, mut row } = put else { unreachable!() };
        row.valid_from = Some(adapter::Instant::At(from));
        row.valid_to = Some(adapter::Instant::At(to));
        adapter::Mutation::Put { table, row }
    };
    let row_key = deadline_key(b"seat");
    let row = RowAddress { table: row_key.table.clone(), row_key: row_key.bytes.to_vec() };
    let arm = adapter::Mutation::RowDeadline(adapter::RowDeadlineEdit {
        address: adapter::RowDeadlineAddress { key: row_key, role: "expire".into() },
        edit: Edit::Set { at_micros: 90_000 },
    });
    let steps = [
        (10_000, vec![adapter::Mutation::Define(definition), within(put_value(b"seat", b"now"), 0, 45_000), arm]),
        (20_000, vec![within(put_unit(b"seat", b"later", b"subject"), 50_000, 80_000)]),
        (30_000, vec![erase_unit(b"subject")]),
        (40_000, vec![within(put_value(b"other", b"value"), 0, 80_000)]),
        (60_000, vec![within(put_value(b"other", b"again"), 0, 80_000)]),
    ];
    for (step, (time, mutations)) in steps.into_iter().enumerate() {
        cell.at(time);
        let request = submission(&cell, &writer, step as u8 + 1, vec![], mutations);
        let written = submit(&mut writer, epoch, request).await;
        assert!(matches!(written.adapter, Some(Evidence::Applied { .. })), "{written:?}");
        let head = writer.head();
        let rebuilt = rtdb_fold_persisted::persisted::folded_row_deadlines(
            &writer.erasure().masked(&head).unwrap(), &writer.buffers(), &writer.options.memory, head.cut(),
        ).await.unwrap();
        assert_eq!(rebuilt.rows.contains_key(&row), time < 50_000, "at {time}");
    }
}

/// A put over the slice that showed the erased version names the deadline that had ended, so no reader needs the slice
/// afterwards. The deadline that the same batch arms stands. A restore to the cut just before the put still finds the slice.
#[tokio::test]
async fn a_put_over_a_slice_that_an_erase_took_ends_the_deadline_in_its_record() {
    use rtdb_history::row_deadline::{Edit, RowAddress};
    use rtdb_log::deadline::RowDeadlineHead;
    use rtdb_row_deadlines::RowDeadlineIndex;
    use rtdb_store::register::Db;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.options.due_reporter = Some(Arc::new(SilentTimers));
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let mut definition = adapter_definition();
    definition.valid_mode = (true).into();
    let within = |put, from, to| {
        let adapter::Mutation::Put { table, mut row } = put else { unreachable!() };
        row.valid_from = Some(adapter::Instant::At(from));
        row.valid_to = Some(adapter::Instant::At(to));
        adapter::Mutation::Put { table, row }
    };
    let row_key = deadline_key(b"seat");
    let row = RowAddress { table: row_key.table.clone(), row_key: row_key.bytes.to_vec() };
    let arm = |role: &str| adapter::Mutation::RowDeadline(adapter::RowDeadlineEdit {
        address: adapter::RowDeadlineAddress { key: row_key.clone(), role: role.into() },
        edit: Edit::Set { at_micros: 900_000 },
    });
    let steps = [
        (10_000, vec![adapter::Mutation::Define(definition), within(put_value(b"seat", b"now"), 0, 45_000), arm("old")]),
        (20_000, vec![within(put_unit(b"seat", b"later", b"subject"), 50_000, 80_000)]),
        (30_000, vec![erase_unit(b"subject")]),
        (60_000, vec![within(put_value(b"other", b"value"), 0, 80_000)]),
        (70_000, vec![within(put_value(b"seat", b"new"), 0, 800_000), arm("new")]),
    ];
    let mut times = Vec::new();
    for (step, (time, mutations)) in steps.into_iter().enumerate() {
        cell.at(time);
        let request = submission(&cell, &writer, step as u8 + 1, vec![], mutations);
        let written = submit(&mut writer, epoch, request).await;
        let Some(Evidence::Applied { cancelled, .. }) = &written.adapter else { panic!("{written:?}") };
        let ended: Vec<_> = cancelled.iter().map(|ended| ended.address.role.as_str()).collect();
        assert_eq!(ended, if time == 70_000 { vec!["old"] } else { vec![] }, "at {time}");
        times.push(written.system_time);
    }
    let slots = async |writer: &WriterCore| {
        let log = cell.logs.observer(DATABASE);
        let RowDeadlineHead::Open(roots) = RowDeadlineHead::from_head(&log.head().await.unwrap()).unwrap() else { panic!("an open head") };
        let index = RowDeadlineIndex::new(writer.options.row_deadline_store.as_ref().unwrap(), &writer.options.memory, log.db.cell.as_str(), Db(DATABASE));
        index.slots(roots, &row).await.unwrap().armed().map(|(role, _)| role.to_owned()).collect::<Vec<_>>()
    };
    assert_eq!(slots(&writer).await, ["new"]);
    // The head without the masks shows no erased slice at all, as after a compaction took it.
    let head = writer.head();
    let rebuilt = rtdb_fold_persisted::persisted::folded_row_deadlines(&head, &writer.buffers(), &writer.options.memory, head.cut()).await.unwrap();
    assert_eq!(rebuilt.rows.get(&row).unwrap().keys().collect::<Vec<_>>(), ["new"]);

    cell.at(90_000);
    writer.forks().restore_to(times[3]).await.unwrap();
    assert!(slots(&writer).await.is_empty(), "before the put the row had shown the erased version already");
}

/// A compaction may drop the slice that showed the erased version once a put covers it. The horizon of the compaction is the
/// floor of a restore, so a restore to a cut before the put is refused where the slice could be gone. A pin on that cut keeps
/// both: the restore finds the slice, and with it that the deadline had ended.
#[tokio::test]
async fn a_restore_to_the_cut_before_a_covering_put_is_refused_after_a_compaction_or_finds_the_ended_deadline() {
    use rtdb_history::row_deadline::{Edit, RowAddress};
    use rtdb_log::deadline::RowDeadlineHead;
    use rtdb_row_deadlines::RowDeadlineIndex;
    use rtdb_store::register::Db;

    for pinned in [false, true] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.options.due_reporter = Some(Arc::new(SilentTimers));
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let mut definition = adapter_definition();
        definition.valid_mode = (true).into();
        let within = |put, from, to| {
            let adapter::Mutation::Put { table, mut row } = put else { unreachable!() };
            row.valid_from = Some(adapter::Instant::At(from));
            row.valid_to = Some(adapter::Instant::At(to));
            adapter::Mutation::Put { table, row }
        };
        let row_key = deadline_key(b"seat");
        let row = RowAddress { table: row_key.table.clone(), row_key: row_key.bytes.to_vec() };
        let arm = adapter::Mutation::RowDeadline(adapter::RowDeadlineEdit {
            address: adapter::RowDeadlineAddress { key: row_key, role: "expire".into() },
            edit: Edit::Set { at_micros: 900_000 },
        });
        let steps = [
            (10_000, vec![adapter::Mutation::Define(definition), within(put_value(b"seat", b"now"), 0, 45_000), arm]),
            (20_000, vec![within(put_unit(b"seat", b"later", b"subject"), 50_000, 80_000)]),
            (30_000, vec![erase_unit(b"subject")]),
            (60_000, vec![within(put_value(b"other", b"value"), 0, 80_000)]),
            (70_000, vec![within(put_value(b"seat", b"new"), 0, 800_000)]),
            (80_000, vec![within(put_value(b"other", b"last"), 0, 800_000)]),
        ];
        let mut cuts = Vec::new();
        for (step, (time, mutations)) in steps.into_iter().enumerate() {
            cell.at(time);
            let request = submission(&cell, &writer, step as u8 + 1, vec![], mutations);
            let written = submit(&mut writer, epoch, request).await;
            assert!(matches!(written.adapter, Some(Evidence::Applied { .. })), "{written:?}");
            writer.flush_writer().flush().await.unwrap();
            if pinned && time == 60_000 {
                writer.forks().pin_time("before", written.system_time, Timestamp(100_000_000)).await.unwrap();
            }
            cuts.push(written);
        }
        writer.raise_floor(cuts[5].basis.position()).await.unwrap();
        compact_until_done(&cell, DATABASE, &mut writer).await;

        cell.at(90_000);
        let restored = writer.forks().restore_to(cuts[3].system_time).await;
        if !pinned {
            assert_eq!(restored.err().unwrap().code.name, "rtdb/history-window");
            continue;
        }
        restored.unwrap();
        let log = cell.logs.observer(DATABASE);
        let RowDeadlineHead::Open(roots) = RowDeadlineHead::from_head(&log.head().await.unwrap()).unwrap() else { panic!("an open head") };
        let index = RowDeadlineIndex::new(writer.options.row_deadline_store.as_ref().unwrap(), &writer.options.memory, log.db.cell.as_str(), Db(DATABASE));
        assert!(index.slots(roots, &row).await.unwrap().is_empty(), "the row had shown the erased version before the cut");
    }
}

/// The row shows nothing at the erase: its slice ended, and the one with the unit begins later. The fork's mask takes that
/// one. The deadline goes with the last version of the row, and stays while the ended slice still stands. (Unrun.)
#[tokio::test(start_paused = true)]
async fn a_mask_that_takes_a_later_slice_ends_the_deadline_only_with_the_last_version_of_its_row() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;
    use rtdb_history::row_deadline::{Edit, RowAddress};
    use rtdb_log::deadline::RowDeadlineHead;
    use rtdb_row_deadlines::RowDeadlineIndex;
    use rtdb_store::register::Db;

    for stands in [false, true] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut parent = cell.writer(DATABASE, 1).await;
        let parent_epoch = parent.writes().adapter_writer().await.unwrap().epoch;
        let mut definition = adapter_definition();
        definition.valid_mode = (true).into();
        let within = |put, from, to| {
            let adapter::Mutation::Put { table, mut row } = put else { unreachable!() };
            row.valid_from = Some(adapter::Instant::At(from));
            row.valid_to = Some(adapter::Instant::At(to));
            adapter::Mutation::Put { table, row }
        };
        let ended = if stands { put_value(b"seat", b"now") } else { put_unit(b"seat", b"now", UNIT) };
        let steps = [
            (10_000, vec![adapter::Mutation::Define(definition), within(ended, 0, 45_000)]),
            (20_000, vec![within(put_unit(b"seat", b"later", UNIT), 50_000, 80_000)]),
        ];
        for (step, (time, mutations)) in steps.into_iter().enumerate() {
            cell.at(time);
            let request = submission(&cell, &parent, step as u8 + 1, vec![], mutations);
            let written = submit(&mut parent, parent_epoch, request).await;
            assert!(matches!(written.adapter, Some(Evidence::Applied { .. })), "{written:?}");
        }

        let (mut child, epoch) = forked_writer(&cell, &mut parent, CHILD, ForkFrom::Head).await;
        child.options.due_reporter = Some(Arc::new(SilentTimers));
        let row_key = deadline_key(b"seat");
        let row = RowAddress { table: row_key.table.clone(), row_key: row_key.bytes.to_vec() };
        let arm = adapter::Mutation::RowDeadline(adapter::RowDeadlineEdit {
            address: adapter::RowDeadlineAddress { key: row_key, role: "expire".into() },
            edit: Edit::Set { at_micros: 900_000 },
        });
        let armed = submission(&cell, &child, 3, vec![], vec![arm]);
        let armed = submit(&mut child, epoch, armed).await;
        assert!(matches!(armed.adapter, Some(Evidence::Applied { .. })), "{armed:?}");
        end_idle_hold(&child).await;

        cell.at(47_000);
        let erase = submission(&cell, &parent, 42, vec![], vec![erase_unit(UNIT)]);
        assert!(matches!(submit(&mut parent, parent_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
        while child.apply_lineage_masks().await.unwrap() {}

        let log = cell.logs.observer(CHILD);
        let RowDeadlineHead::Open(roots) = RowDeadlineHead::from_head(&log.head().await.unwrap()).unwrap() else { panic!("an open head") };
        let index = RowDeadlineIndex::new(child.options.row_deadline_store.as_ref().unwrap(), &child.options.memory, log.db.cell.as_str(), Db(CHILD));
        assert_eq!(index.slots(roots, &row).await.unwrap().armed().count(), usize::from(stands), "a version still stands: {stands}");
    }
}

/// The record of a restore and its rewound row deadlines settle together, so a writer lost right after the record leaves
/// no deadline of the undone history armed.
#[tokio::test]
async fn a_writer_lost_after_a_restores_record_leaves_the_row_deadlines_rewound() {
    use rtdb_history::row_deadline::{Armed, Edit, RowAddress, Slot};
    use rtdb_log::deadline::RowDeadlineHead;
    use rtdb_row_deadlines::RowDeadlineIndex;
    use rtdb_store::register::Db;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let objects = writer.options.row_deadline_store.clone().unwrap();
    writer.options.due_reporter = Some(Arc::new(SilentTimers));
    let row_key = deadline_key(b"seat");
    let row = RowAddress { table: row_key.table.clone(), row_key: row_key.bytes.to_vec() };
    let edit_op = |role: &str, edit: Edit<i64>| adapter::Mutation::RowDeadline(adapter::RowDeadlineEdit {
        address: adapter::RowDeadlineAddress { key: row_key.clone(), role: role.into() },
        edit,
    });

    cell.time.store(10_000, Ordering::SeqCst);
    cell.logs.set_time(10_000);
    let request = submission(&cell, &writer, 1, vec![], vec![
        put_value(b"seat", b"standing"), edit_op("cancelled", Edit::Set { at_micros: 900_000 }),
    ]);
    let kept = submit(&mut writer, epoch, request).await;
    let Some(Evidence::Applied { row_deadlines, .. }) = &kept.adapter else { panic!("expected applied receipt"); };
    let event_id = row_deadlines[0].armed.unwrap().event_id;
    cell.time.store(50_000, Ordering::SeqCst);
    cell.logs.set_time(50_000);
    let request = submission(&cell, &writer, 2, vec![], vec![
        edit_op("undone", Edit::Set { at_micros: 700_000 }), edit_op("cancelled", Edit::Cancel { event_id }),
    ]);
    submit(&mut writer, epoch, request).await;

    cell.time.store(60_000, Ordering::SeqCst);
    cell.logs.set_time(60_000);
    cell.faults.fail_next_write("/restore-openings/");
    writer.forks().restore_to(kept.system_time).await.unwrap_err();
    assert_eq!(cell.faults.failures(), 1);
    drop(writer);

    let writer = cell.writer(DATABASE, 1).await;
    assert_eq!(writer.head().meta.restores().last().unwrap().position, kept.basis.position());
    let log = cell.logs.observer(DATABASE);
    let memory = Arc::clone(&writer.options.memory);
    let RowDeadlineHead::Open(roots) = RowDeadlineHead::from_head(&log.head().await.unwrap()).unwrap()
        else { panic!("expected open head after restore"); };
    let slots = RowDeadlineIndex::new(&objects, &memory, log.db.cell.as_str(), Db(DATABASE)).slots(roots, &row).await.unwrap();
    assert_eq!(slots.get("undone"), None);
    assert_eq!(slots.get("cancelled"), Some(Slot::Armed(Armed { at_micros: 900_000, event_id })));
}

#[tokio::test]
async fn in_place_restore_rewinds_row_deadlines_and_rekeys_fired_above_cap() {
use rtdb_row_deadlines::{RowDeadlineIndex};
    use rtdb_history::row_deadline::{RowAddress, restored_deadline_event_id};
    use {rtdb_log::deadline::RowDeadlineHead, rtdb_history::row_deadline::{Armed, Edit, Slot}};
    use crate::due::{DueReporter, DueSet, ReportPosition, RowDeadlineDue};
    use rtdb_store::register::{Db, Pool};
    use std::sync::Mutex;

    #[derive(Default)]
    struct RecordingReporter {
        armed: Mutex<Vec<RowDeadlineDue>>,
        reconciled: Mutex<Vec<Vec<RowDeadlineDue>>>,
        reconciled_fired: Mutex<Vec<Vec<RowDeadlineDue>>>,
    }

    impl DueReporter for RecordingReporter {
        fn report<'a>(&'a self, _: Uuid, _: ReportPosition, _: &'a DueSet) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn arm_row_deadline<'a>(&'a self, _: Uuid, timer: &'a RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async move {
                self.armed.lock().unwrap().push(timer.clone());
                Ok(())
            })
        }

        fn reconcile_row_deadlines<'a>(
            &'a self, _: Uuid, slots: crate::due::HeadRead<'a, crate::due::HeldDeadlines>,
        ) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async move {
                let slots = slots.await?.expect("the restore's append is decided");
                self.reconciled.lock().unwrap().push(slots.armed.iter().map(RowDeadlineDue::from).collect());
                self.reconciled_fired.lock().unwrap().push(slots.fired.iter().map(RowDeadlineDue::from).collect());
                Ok(())
            })
        }
        fn record_fired_row_deadline<'a>(&'a self, _: Uuid, _: &'a crate::due::RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn row_deadlines_ended<'a>(&'a self, _: Uuid, _: &'a [crate::due::RowDeadlineDue], _: crate::due::HeadRead<'a, std::collections::BTreeSet<Uuid>>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn clear_ended_row_deadlines<'a>(
            &'a self, _: &'a str, _: Uuid, _: Option<&'a rtdb_log::DatabaseLog>,
            _: rtdb_log::deadline::CopyBasis<&'a rtdb_row_deadlines::ErasedPlaces>, _: &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
        ) -> futures::future::BoxFuture<'a, Result<rtdb_log::deadline::ReviewedCopies>> {
            Box::pin(async { Ok(rtdb_log::deadline::ReviewedCopies { left: rtdb_log::deadline::EndedCopies::Cleared, damaged: Default::default() }) })
        }
    }

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let objects = writer.options.row_deadline_store.clone().unwrap();
    let sink = Arc::new(RecordingReporter::default());
    writer.options.due_reporter = Some(sink.clone());

    let row_key = deadline_key(b"seat");
    let row = RowAddress { table: row_key.table.clone(), row_key: row_key.bytes.to_vec() };
    let edit_op = |role: &str, edit: Edit<i64>| adapter::Mutation::RowDeadline(adapter::RowDeadlineEdit {
        address: adapter::RowDeadlineAddress { key: row_key.clone(), role: role.into() },
        edit,
    });

    // Batch 1 (at restore cap): arm cancel_above, move_above, and fire_above.
    cell.time.store(10_000, Ordering::SeqCst);
    cell.logs.set_time(10_000);
    let cap_submit = submission(&cell, &writer, 1, vec![], vec![
        put_value(b"seat", b"standing"),
        edit_op("cancel_above", Edit::Set { at_micros: 900_000 }),
        edit_op("move_above", Edit::Set { at_micros: 800_000 }),
        edit_op("fire_above", Edit::Set { at_micros: 20_000 }),
    ]);
    let r1 = submit(&mut writer, epoch, cap_submit).await;
    let Some(Evidence::Applied { row_deadlines: cap_receipts, .. }) = &r1.adapter else { panic!("expected applied receipt"); };
    let cancel_id = cap_receipts[0].armed.unwrap().event_id;
    let move_id = cap_receipts[1].armed.unwrap().event_id;
    let fire_id = cap_receipts[2].armed.unwrap().event_id;

    // Batch 2 (above cap): arm armed_above, cancel cancel_above, move move_above.
    cell.time.store(50_000, Ordering::SeqCst);
    cell.logs.set_time(50_000);
    let above_submit = submission(&cell, &writer, 2, vec![], vec![
        edit_op("armed_above", Edit::Set { at_micros: 700_000 }),
        edit_op("cancel_above", Edit::Cancel { event_id: cancel_id }),
        edit_op("move_above", Edit::Move { event_id: move_id, at_micros: 950_000 }),
    ]);
    submit(&mut writer, epoch, above_submit).await;

    // Fire fire_above above the cap (fired_at_micros = 40_000 > r1.system_time = 10_000).
    let log = cell.logs.observer(DATABASE);
    let pool = Pool::new(log.db.pool.name.as_str());
    let memory = Arc::clone(&writer.options.memory);
    let index = RowDeadlineIndex::new(&objects, &memory, log.db.cell.as_str(), Db(DATABASE));
    let before_fire = log.head().await.unwrap();
    let RowDeadlineHead::Open(pre_fire_roots) = RowDeadlineHead::from_head(&before_fire).unwrap() else { panic!("expected open head"); };
    let (fired_roots, _) = index.stage_fire(pre_fire_roots, row.clone(), "fire_above", fire_id, 40_000).await.unwrap().unwrap();
    log.compare_row_deadline_roots(before_fire, fired_roots).await.unwrap();

    // Restore back to Batch 1 at keeper time 60_000.
    cell.time.store(60_000, Ordering::SeqCst);
    cell.logs.set_time(60_000);
    writer.forks().restore_to(r1.system_time).await.unwrap();

    let restore = writer.head().meta.restores().last().unwrap().clone();
    assert_eq!(restore.position, r1.basis.position());
    let expected_rekeyed = restored_deadline_event_id(fire_id, restore.at, restore.position);
    assert_ne!(expected_rekeyed, fire_id);

    let RowDeadlineHead::Open(restored_roots) = RowDeadlineHead::from_head(&log.head().await.unwrap()).unwrap()
        else { panic!("expected open head after restore"); };
    // (d) No stale FiredPending survives in the fired index.
    assert_eq!(restored_roots.fired, None);
    let restored_slots = index.slots(restored_roots, &row).await.unwrap();
    // (a) Armed above cap is gone.
    assert_eq!(restored_slots.get("armed_above"), None);
    // (b) Cancelled or moved above cap is back as it was at cap.
    assert_eq!(restored_slots.get("cancel_above"), Some(Slot::Armed(Armed { at_micros: 900_000, event_id: cancel_id })));
    assert_eq!(restored_slots.get("move_above"), Some(Slot::Armed(Armed { at_micros: 800_000, event_id: move_id })));
    // (c) Fired above cap comes back armed with a NEW event id derived from the restore marker.
    assert_eq!(restored_slots.get("fire_above"), Some(Slot::Armed(Armed { at_micros: 20_000, event_id: expected_rekeyed })));

    // DueReporter::reconcile_row_deadlines received the exact restored timers (no armed_above, no stale fire_id).
    let reconciled = sink.reconciled.lock().unwrap().clone();
    assert_eq!(reconciled.len(), 1);
    let mut timers: Vec<_> = reconciled[0].iter().map(|t| (t.role.as_str(), t.at_micros, t.event_id)).collect();
    timers.sort();
    assert_eq!(timers, vec![
        ("cancel_above", 900_000, cancel_id),
        ("fire_above", 20_000, expected_rekeyed),
        ("move_above", 800_000, move_id),
    ]);
    assert_eq!(*sink.reconciled_fired.lock().unwrap(), vec![Vec::<RowDeadlineDue>::new()], "a fire undone by the restore leaves the pool's fired index");

    drop(writer);
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let request = submission(&cell, &writer, 3, vec![], vec![delete(b"seat")]);
    let deleted = submit(&mut writer, epoch, request.clone()).await;
    let Some(Evidence::Applied { cancelled, .. }) = &deleted.adapter else { panic!("applied delete: {deleted:?}"); };
    assert_eq!(cancelled.iter().map(|slot| (slot.address.role.as_str(), slot.armed.event_id)).collect::<Vec<_>>(), vec![
        ("cancel_above", cancel_id), ("fire_above", expected_rekeyed), ("move_above", move_id),
    ]);
    assert_eq!(submit(&mut writer, epoch, request).await.adapter, deleted.adapter);
    let RowDeadlineHead::Open(roots) = RowDeadlineHead::from_head(&log.head().await.unwrap()).unwrap()
        else { panic!("open deadline head"); };
    assert!(index.slots(roots, &row).await.unwrap().is_empty());
}

#[tokio::test]
async fn fork_birth_starts_moments_at_independent_birth_time_and_register_edit_resets_to_zero() {
    use rtdb_fold_persisted::{
        census::Aggregate,
        meta::DEFAULT_HISTORY_WINDOW,
        persisted::history::ForkFrom,
        durable_roots::{ColdImage, put_birth_root},
    };
    use rtdb_value::census::{CensusCounter, CensusRegister};
    use rtdb_value::coord::TimedCut as Cut;
    use rtdb_history::fork_filter::ForkFilter;

    fn assert_zero_integral(aggregate: &Aggregate, at: Timestamp) {
        let t = at.0 as u128;
        for (_, group) in aggregate.group_moments().chain(std::iter::once(("", aggregate.ungrouped_moments()))) {
            for (value, moment) in group.totals.values().into_iter().zip(group.moments) {
                assert_eq!(u128::from(value).wrapping_mul(t).wrapping_sub(moment.value()), 0);
            }
        }
        for (_, counter) in aggregate.counters() {
            assert_eq!((counter.value as u128).wrapping_mul(t).wrapping_sub(counter.moment.value()), 0);
        }
    }

    let cell = Cell::new();
    let register = CensusRegister::with_counters(
        1,
        vec![adapter_group("left", family(b"left"))],
        vec![CensusCounter {
            name: "balance".into(), table: adapter_table().table_ref(), key: adapter_key(b"left/acct"), field: COUNTER_FIELD.into(),
        }],
    ).unwrap();
    let birth = ColdImage::empty_birth(DEFAULT_HISTORY_WINDOW, register, rtdb_history::lineage::DatabaseClass::Data, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
    cell.logs.bear(DATABASE, &birth).await.unwrap();
    let mut parent = cell.writer(DATABASE, 1).await;
    cell.logs.set_time(5_000);
    let epoch = define_rows(&cell, &mut parent).await;

    let first = submission(&cell, &parent, 1, vec![], vec![
        put_in_family(b"left/a", b"at cut", &[]),
        put_in_family(b"other", b"ungrouped", &[]),
        add(b"left/acct", 5, -10, 100, Overflow::Refuse),
    ]);
    cell.logs.set_time(10_000);
    let r1 = submit(&mut parent, epoch, first).await;
    let cut1 = Cut { basis: r1.basis, system_time: r1.system_time };

    let second = submission(&cell, &parent, 2, vec![], vec![
        put_in_family(b"left/b", b"later", &[]),
        add(b"left/acct", 3, -10, 100, Overflow::Refuse),
    ]);
    cell.logs.set_time(20_000);
    submit(&mut parent, epoch, second).await;

    // (1) Unfiltered head fork of an awake parent takes the keeper-witnessed birth time independent of the cut.
    let head_child = Uuid::from_u128(0x5001);
    cell.logs.set_time(500_000);
    let head_origin = parent.forks().fork_root(head_child, ForkFrom::Head).await.unwrap();
    assert_eq!(head_origin.birth_time, Timestamp(500_000));
    let head_birth = parent.forks().shared_birth(head_child, &head_origin, DEFAULT_HISTORY_WINDOW, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
    put_birth_root(cell.store.as_ref(), head_child, &head_birth, None).await.unwrap();
    cell.logs.observer(head_child).adopt_fork(head_birth.root, head_birth.basis).await.unwrap();
    let head_reader = cell.reader(head_child).await;
    assert_eq!(head_reader.head().meta.census_fold().moment_time(), Timestamp(500_000));
    assert_ne!(head_reader.head().meta.census_fold().time(), Timestamp(500_000));
    assert_zero_integral(head_reader.head().meta.census_aggregate(), Timestamp(500_000));

    parent.flush_writer().park().await.unwrap();
    let mut parked = cell.storage.reader_state(DATABASE).await.unwrap();
    parked.forks().load_newest_root().await.unwrap();

    // (2) Capped shared fork of a parked parent starts moments at its independent birth time while keeping cut1's data time.
    let shared_child = Uuid::from_u128(0x5002);
    let shared_origin = parked.forks().cold_fork_point(shared_child, ForkFrom::Position(cut1.basis.position())).await.unwrap()
        .with_birth_time(Timestamp(600_000));
    let shared_birth = parked.forks().shared_birth(shared_child, &shared_origin, DEFAULT_HISTORY_WINDOW, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
    put_birth_root(cell.store.as_ref(), shared_child, &shared_birth, None).await.unwrap();
    cell.logs.observer(shared_child).adopt_fork(shared_birth.root, shared_birth.basis).await.unwrap();
    let shared_reader = cell.reader(shared_child).await;
    assert_eq!(shared_reader.head().meta.census_fold().time(), cut1.system_time);
    assert_eq!(shared_reader.head().meta.census_fold().moment_time(), Timestamp(600_000));
    assert_zero_integral(shared_reader.head().meta.census_aggregate(), Timestamp(600_000));

    // (3) Filtered fork starts moments at its independent birth time and integrates subsequent child writes from it.
    let filtered_child = Uuid::from_u128(0x5003);
    let filtered_origin = parked.forks().cold_fork_point(filtered_child, ForkFrom::Position(cut1.basis.position())).await.unwrap()
        .with_birth_time(Timestamp(700_000));
    // The family's rows, and the counter row at the adapter place.
    let filter = ForkFilter::new(vec![
        adapter_entry(family(b"left"), None),
        adapter_entry(places(&[ADAPTER_PLACE]), Some((b"left/", Some(b"right/")))),
    ]).unwrap();
    let filtered_birth = parked.forks().filtered_birth(filtered_child, &filtered_origin, DEFAULT_HISTORY_WINDOW, &filter, cut1, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
    put_birth_root(cell.store.as_ref(), filtered_child, &filtered_birth, None).await.unwrap();
    cell.logs.observer(filtered_child).adopt_fork(filtered_birth.root, filtered_birth.basis).await.unwrap();
    let filtered_reader = cell.reader(filtered_child).await;
    let birth_agg = filtered_reader.head().meta.census_aggregate().clone();
    assert_eq!(filtered_reader.head().meta.filtered_birth_census().unwrap().time, cut1.system_time);
    assert_eq!(filtered_reader.head().meta.census_fold().moment_time(), Timestamp(700_000));
    assert_zero_integral(&birth_agg, Timestamp(700_000));

    let mut child_writer = cell.writer(filtered_child, 1).await;
    let child_epoch = child_writer.writes().adapter_writer().await.unwrap().epoch;
    // The filter holds the table's rows but not its definition, so the child defines the table again; a first
    // definition keeps the rows its table already holds.
    let child_write = submission(&cell, &child_writer, 10, vec![], vec![
        define(),
        put_in_family(b"left/c", b"after birth", &[]),
        add(b"left/acct", 4, -10, 100, Overflow::Refuse),
    ]);
    cell.logs.set_time(850_000);
    submit(&mut child_writer, child_epoch, child_write).await;
    let after_write = child_writer.head().meta.census_aggregate().clone();
    assert_eq!(child_writer.head().meta.census_fold().moment_time(), Timestamp(850_000));
    let dt_birth = 850_000_u128 - 700_000_u128;
    let birth_left = birth_agg.group_moments().next().unwrap().1.totals;
    let after_left = after_write.group_moments().next().unwrap().1;
    for ((before, after), moment) in birth_left.values().into_iter().zip(after_left.totals.values()).zip(after_left.moments) {
        assert_eq!(u128::from(after).wrapping_mul(850_000).wrapping_sub(moment.value()), u128::from(before) * dt_birth);
    }
    let birth_counter = birth_agg.counters().next().unwrap().1.value;
    let after_counter = after_write.counters().next().unwrap().1;
    assert_eq!((after_counter.value as u128).wrapping_mul(850_000).wrapping_sub(after_counter.moment.value()), (birth_counter as u128) * dt_birth);

    // (4) Register edit starts moments fresh at its keeper commit time (S * t_edit - M = 0) and integrates forward from t_edit.
    let edited = CensusRegister::with_counters(
        2,
        vec![adapter_group("left", family(b"left"))],
        vec![CensusCounter {
            name: "balance".into(), table: adapter_table().table_ref(), key: adapter_key(b"left/acct"), field: COUNTER_FIELD.into(),
        }],
    ).unwrap();
    cell.logs.set_time(950_000);
    child_writer.edit_census_register(edited).await.unwrap();
    let at_edit = child_writer.head().meta.census_aggregate().clone();
    assert_eq!(child_writer.head().meta.census_fold().moment_time(), Timestamp(950_000));
    assert_zero_integral(&at_edit, Timestamp(950_000));

    let post_edit = submission(&cell, &child_writer, 11, vec![], vec![add(b"left/acct", -2, -10, 100, Overflow::Refuse)]);
    cell.logs.set_time(1_100_000);
    submit(&mut child_writer, child_epoch, post_edit).await;
    let after_post = child_writer.head().meta.census_aggregate().clone();
    let edit_counter = at_edit.counters().next().unwrap().1.value;
    let post_counter = after_post.counters().next().unwrap().1;
    assert_eq!(
        (post_counter.value as u128).wrapping_mul(1_100_000).wrapping_sub(post_counter.moment.value()),
        (edit_counter as u128) * (1_100_000 - 950_000),
    );
}

/// A seek at the head holds each key's versions visible there, and answers as the same seek over its retained history:
/// for a counter added to across flushed files and the live index, a deleted row, a row erased by unit and then put
/// again, a row erased whole, and a row put once.
#[tokio::test]
async fn a_seek_at_the_head_holds_the_visible_versions_and_answers_as_the_retained_history() {
    use rtdb_catalog::{Limits, UnpublishedBudget};
    use rtdb_fold_persisted::persisted::{KeySeek, ReadKey, seek_ranges};
    use {rtdb_tx::typed::cells, rtdb_typed::model::Defined};
    use rtdb_value::id::TypedRange;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = define_rows(&cell, &mut writer).await;
    async fn apply(cell: &Cell, writer: &mut WriterCore, epoch: u64, retry: &mut u8, ops: Vec<adapter::Mutation>) {
        *retry += 1;
        let request = submission(cell, writer, *retry, vec![], ops);
        let applied = submit(writer, epoch, request).await;
        assert!(matches!(applied.adapter, Some(Evidence::Applied { .. })), "{applied:?}");
    }
    let retry = &mut 0u8;
    apply(&cell, &mut writer, epoch, retry, vec![put_value(b"kept", b"once"), put_value(b"gone", b"first"), put_unit(b"back", b"first", UNIT)]).await;
    apply(&cell, &mut writer, epoch, retry, vec![put_unit(b"erased", b"only", UNIT)]).await;
    for flush in 0..3 {
        for _ in 0..8 {
            apply(&cell, &mut writer, epoch, retry, vec![add(b"hot", 1, 0, 1_000, Overflow::Refuse)]).await;
        }
        if flush == 1 {
            apply(&cell, &mut writer, epoch, retry, vec![delete(b"gone"), put_unit(b"back", b"second", UNIT)]).await;
        }
        writer.flush_writer().flush().await.unwrap().expect("the adds are persisted");
    }
    apply(&cell, &mut writer, epoch, retry, vec![erase_unit(UNIT)]).await;
    apply(&cell, &mut writer, epoch, retry, vec![put_value(b"back", b"after the erase")]).await;
    for _ in 0..8 {
        apply(&cell, &mut writer, epoch, retry, vec![add(b"hot", 1, 0, 1_000, Overflow::Refuse)]).await;
    }

    let table = adapter_table().table_ref();
    let head = writer.head().make_resident(std::slice::from_ref(&table)).await.unwrap();
    let budget = UnpublishedBudget::new(Limits { unpublished_bytes: 16 << 20, l0_files_per_table: 64 }).unwrap();
    let mut admission = budget.admit(0, 0).unwrap();
    let keys = BTreeSet::from([
        ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() },
        ReadKey::Seek { table: table.clone(), lo: Vec::new(), hi: Vec::new() },
    ]);
    let reads = rtdb_fold_persisted::persisted::prefetch(&head, &writer.buffers, &keys, head.cut(), &mut admission).await.unwrap();
    let retained = reads.range(&table, &[], &[]).unwrap().to_vec();
    let whole = TypedRange::between(&EntityId::Binary(Vec::new()), None).unwrap();
    let mut admission = budget.admit(0, 0).unwrap();
    let visible = seek_ranges(
        &head, &writer.buffers, &table, head.cut(), &[KeySeek { range: &whole, reverse: false, wanted: None }],
        &|_: &[rtdb_format::event::StoredEvent]| true, &mut admission,
    ).await.unwrap();
    let visible = visible.entries.into_iter().flatten().map(|(id, events)| match id {
        EntityId::Binary(key) => (key, events),
        other => panic!("an adapter row has a binary key, not {other:?}"),
    }).collect::<Vec<_>>();

    let defined = Defined::fresh(adapter_definition());
    let answer = |key: &[u8], events: &[rtdb_format::event::StoredEvent]| cells::visible_rows(&defined, key, events.iter()).unwrap();
    // The read set of a decision holds the same versions of each row as a page.
    let decided: Vec<_> = reads.seek(&table, &[], &[]).unwrap().iter()
        .filter(|(key, _)| visible.iter().any(|(shown, _)| shown == key)).cloned().collect();
    assert_eq!(decided, visible);
    for (key, history) in &retained {
        let held = visible.iter().find(|(shown, _)| shown == key).map_or(&[][..], |(_, events)| events.as_slice());
        assert_eq!(answer(key, held), answer(key, history), "{key:?}");
        assert!(held.len() <= history.len() && held.iter().zip(history).all(|(held, kept)| held == kept), "{key:?}: a newest-first prefix");
    }
    assert!(visible.iter().all(|(key, _)| retained.iter().any(|(kept, _)| kept == key)));
    let held = |id: &[u8]| visible.iter().find(|(key, _)| *key == adapter_key(id)).map(|(_, events)| events.len());
    let history = |id: &[u8]| retained.iter().find(|(key, _)| *key == adapter_key(id)).map(|(_, events)| events.len());
    assert_eq!(held(b"hot"), Some(1), "a counter holds its newest version alone");
    assert!(history(b"hot").is_some_and(|versions| versions > 1), "its retained history holds the adds not yet compacted away");
    assert_eq!(counter_of(&writer, b"hot").await, Some(32));
    assert_eq!(held(b"back"), Some(1), "a put after the erase is the newest version");
}

async fn under_publication(
    writer: &mut WriterCore, request: adapter::Submit, until: i64,
    allowed: impl IntoIterator<Item = rtdb_value::unit_digest::GenerationUnit>,
) -> Receipt {
    let lease = rtdb_typed::generation_floor::GenerationLease::new([1; 16], 4, Timestamp(until), allowed).unwrap();
    let request = GuardedWrite::adapter(PRINCIPAL, request).with_generation_lease(Some(lease));
    writer.apply_transaction(&request).await.unwrap()
}

#[tokio::test]
async fn sealed_attempts_require_a_live_publication_but_replay_does_not() {
    use rtdb_value::unit_digest::GenerationUnit;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let unit = GenerationUnit { protection: [8; 32], generation: 1 };
    let request = submission(&cell, &writer, 1, vec![], vec![put_unit(b"id", b"sealed", &unit.to_unit())]);
    assert!(matches!(submit(&mut writer, epoch, request.clone()).await.adapter, Some(Evidence::Unrecorded(_))));
    assert!(matches!(under_publication(&mut writer, request.clone(), 0, [unit]).await.adapter, Some(Evidence::Unrecorded(_))));
    assert!(adapter_rows(&writer).await.is_empty());
    let applied = under_publication(&mut writer, request.clone(), i64::MAX - 1, [unit]).await;
    assert!(matches!(applied.adapter, Some(Evidence::Applied { .. })));
    let replay = under_publication(&mut writer, request, 0, []).await;
    assert_eq!(applied.basis, replay.basis);
    assert_eq!(applied.adapter, replay.adapter);
}

#[tokio::test]
async fn generation_floor_is_judged_after_prefetch_and_raised_by_generation_purge() {
    use rtdb_typed::generation_floor::GenerationFloor;
    use rtdb_value::unit_digest::GenerationUnit;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let generation = |protection, generation| GenerationUnit { protection: [protection; 32], generation }.to_unit();
    let adapter::Mutation::Put { table, mut row } = put_unit(b"wrapped", b"sealed", &generation(9, 8)) else { unreachable!() };
    row.units.insert(generation(7, 3));
    let stale = GuardedWrite::adapter(PRINCIPAL, submission(&cell, &writer, 1, vec![], vec![adapter::Mutation::Put { table: table.clone(), row: row.clone() }]));
    let claims = rtdb_unit_store::crypt::tokens::verify_claims_in(
        writer.options.database, writer.tokens.as_ref(), std::iter::empty(), None,
    ).await;
    let prefetched = writer.writes().prefetch_at_snapshot(&stale, &claims).await.unwrap();
    let purge = submission(&cell, &writer, 2, vec![], vec![erase_unit(&generation(7, 4))]);
    assert!(matches!(submit(&mut writer, epoch, purge).await.adapter, Some(Evidence::Applied { .. })));

    let crate::pipeline::writer::Planned::Answer(refused) = writer.writes().decide_one(&stale, TransactionOrder::Local, &claims, Some(prefetched), rtdb_tx::adapter::FreshPremises::NONE).await.unwrap()
        else { panic!("a generation below the floor was staged") };
    let refused = refused.receipt();
    assert_eq!(refused.adapter, Some(Evidence::Unrecorded(Refusal::GenerationBelowFloor {
        mutation: 0, protection: [7; 32], generation: 3, floor: GenerationFloor::AtLeast(5),
    })));
    assert!(adapter_rows(&writer).await.is_empty());

    assert_eq!(writer.head().meta.generation_floors().get(&[7; 32]), GenerationFloor::AtLeast(5));
    row.units = [generation(7, 5), generation(9, 8)].into();
    let successor = submission(&cell, &writer, 4, vec![], vec![adapter::Mutation::Put { table, row }]);
    let allowed = [GenerationUnit { protection: [7; 32], generation: 5 }, GenerationUnit { protection: [9; 32], generation: 8 }];
    assert!(matches!(under_publication(&mut writer, successor, i64::MAX - 1, allowed).await.adapter, Some(Evidence::Applied { .. })));
    assert_eq!(adapter_rows(&writer).await.len(), 1);
}

fn refused_erased(receipt: &Receipt) -> Option<Vec<u8>> {
    match &receipt.adapter {
        Some(Evidence::Unrecorded(Refusal::Erased { mutation: 0, unit })) => Some(unit.clone()),
        _ => None,
    }
}

/// R5: once an erase by unit closes a unit, no later typed submit lands a row carrying it, and the refusal names the
/// unit; a row carrying only units no erase closed still writes.
#[tokio::test]
async fn a_typed_put_carrying_an_erased_unit_is_refused_and_an_unrelated_unit_still_writes() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let erase = submission(&cell, &writer, 1, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut writer, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));

    let late = submission(&cell, &writer, 2, vec![], vec![put_unit(b"late", b"resurrected", UNIT)]);
    let refused = submit(&mut writer, epoch, late).await;
    assert_eq!(refused_erased(&refused).as_deref(), Some(UNIT), "{refused:?}");

    let other = submission(&cell, &writer, 3, vec![], vec![put_unit(b"other", b"kept", b"unit/other")]);
    assert!(matches!(submit(&mut writer, epoch, other).await.adapter, Some(Evidence::Applied { .. })));
    assert_eq!(adapter_rows(&writer).await, [(b"other".to_vec(), b"kept".to_vec())], "the refused put landed nothing");
}

/// No unit index holds the unit of a row in an untyped table, so a plain put that names one is refused by its column.
#[tokio::test]
async fn a_plain_put_names_no_unit() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, _) = writer_with_history(&cell).await;
    let mut request = put(20, 20, "carried");
    let RowEffect::Put { rows, .. } = &mut request.then.rows[0] else { unreachable!() };
    rows[0].cells.insert(rtdb_typed::model::UNITS.into(), rtdb_tx::transact::Cell::Value(Value::list(vec![Value::Binary(UNIT.to_vec())])));
    let refused = writer.apply_transaction(&request).await.unwrap_err();
    let reserved = rtdb_value::unit_digest::require_application_column(rtdb_typed::model::UNITS).unwrap_err();
    assert_eq!(refused.code, reserved.code);
}

/// R5 on the group-commit path: a put whose reads were prefetched at a snapshot taken before an erase of its unit was
/// staged is decided after the erase on the speculative head, and the snapshot's stale "not erased" read is brought
/// forward (the erase's marker put touches the put's marker read), so the put is refused. A put decided before the
/// erase writes, and the erase then erases it: the order of decision is the order of effect.
#[tokio::test]
async fn an_erase_staged_after_a_puts_snapshot_refuses_the_put_and_a_put_ordered_before_it_is_erased() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, _epoch) = writer_with_history(&cell).await;
    let claims = rtdb_unit_store::crypt::tokens::verify_claims_in(
        writer.options.database, writer.tokens.as_ref(), std::iter::empty(), None,
    ).await;
    let typed = |submit| GuardedWrite::adapter(PRINCIPAL, submit);

    let before = typed(submission(&cell, &writer, 1, vec![], vec![put_unit(b"before", b"first", UNIT)]));
    let crate::pipeline::writer::Planned::Append(before) = writer.writes().decide_one(&before, TransactionOrder::Local, &claims, None, rtdb_tx::adapter::FreshPremises::NONE).await.unwrap()
        else { panic!("a put ordered before the erase appends") };
    let writer_epoch = writer.authority().unwrap();
    writer.writes().commit_group(writer_epoch, vec![before]).await.unwrap();

    let late = typed(submission(&cell, &writer, 2, vec![], vec![put_unit(b"late", b"second", UNIT)]));
    let unrelated = typed(submission(&cell, &writer, 3, vec![], vec![put_unit(b"unrelated", b"third", b"unit/other")]));
    let late_reads = writer.writes().prefetch_at_snapshot(&late, &claims).await.unwrap();
    let unrelated_reads = writer.writes().prefetch_at_snapshot(&unrelated, &claims).await.unwrap();

    let erase = typed(submission(&cell, &writer, 4, vec![], vec![erase_unit(UNIT)]));
    let crate::pipeline::writer::Planned::Append(erased) = writer.writes().decide_one(&erase, TransactionOrder::Local, &claims, None, rtdb_tx::adapter::FreshPremises::NONE).await.unwrap()
        else { panic!("the erase appends") };

    let crate::pipeline::writer::Planned::Answer(refused) = writer.writes().decide_one(&late, TransactionOrder::Local, &claims, Some(late_reads), rtdb_tx::adapter::FreshPremises::NONE).await.unwrap()
        else { panic!("the late put is answered refused, appending nothing") };
    let refused = refused.receipt();
    assert_eq!(refused_erased(&refused).as_deref(), Some(UNIT), "{refused:?}");
    let crate::pipeline::writer::Planned::Append(unrelated) = writer.writes().decide_one(&unrelated, TransactionOrder::Local, &claims, Some(unrelated_reads), rtdb_tx::adapter::FreshPremises::NONE).await.unwrap()
        else { panic!("a put of an unrelated unit is unaffected by the erase staged since its snapshot") };

    writer.writes().commit_group(writer_epoch, vec![erased, unrelated]).await.unwrap();
    writer.erasure_work().finish_owed_erasure().await.unwrap();
    assert_eq!(adapter_rows(&writer).await, [(b"unrelated".to_vec(), b"third".to_vec())],
        "the put ordered before the erase was erased by it, and the late put never landed");
}

/// R5 within one decision: a submit that erases a unit and puts a row carrying it is refused whichever comes first,
/// and the submit's other effects do not land.
#[tokio::test]
async fn a_submit_never_puts_a_unit_its_own_erase_closes() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    for (retry, ops) in [
        (1, vec![erase_unit(UNIT), put_unit(b"same", b"after", UNIT)]),
        (2, vec![put_unit(b"same", b"before", UNIT), erase_unit(UNIT)]),
    ] {
        let both = submission(&cell, &writer, retry, vec![], ops);
        let receipt = submit(&mut writer, epoch, both).await;
        assert!(matches!(&receipt.adapter, Some(Evidence::Unrecorded(Refusal::Erased { unit, .. })) if unit == UNIT), "{receipt:?}");
    }
    assert!(adapter_rows(&writer).await.is_empty());
}

/// A writer of `child`, a fork of `parent` taken from `from` and born now, with its adapter epoch.
async fn forked_writer(cell: &Cell, parent: &mut WriterCore, child: Uuid, from: rtdb_fold_persisted::persisted::history::ForkFrom) -> (WriterCore, u64) {
    fork_database(cell, parent, child, from).await;
    let mut writer = cell.writer(child, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    (writer, epoch)
}

/// Creates `child` as a fork of `parent`, parked.
async fn fork_database(cell: &Cell, parent: &mut WriterCore, child: Uuid, from: rtdb_fold_persisted::persisted::history::ForkFrom) {
    use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, durable_roots::put_birth_root};
    let origin = parent.forks().fork_root(child, from).await.unwrap();
    let birth = parent.forks().shared_birth(child, &origin, DEFAULT_HISTORY_WINDOW, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
    put_birth_root(cell.store.as_ref(), child, &birth, None).await.unwrap();
    cell.logs.observer(child).adopt_fork(birth.root, birth.basis).await.unwrap();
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

/// R5b: an erase by unit at the family root closes the unit for the whole fork family. A fork taken before the erase
/// inherits no marker, yet refuses its own later write of the unit, learning the closure from the root's ledger
/// entry; a fork taken after it refuses too; and an unrelated unit writes in both and at the root.
#[tokio::test(start_paused = true)]
async fn a_fork_taken_before_or_after_a_root_erase_refuses_its_later_writes_of_the_unit() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, root_epoch) = writer_with_history(&cell).await;
    let (mut before, before_epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    assert!(!put_refused(&cell, &mut before, before_epoch, 1, b"early", UNIT).await, "before the erase the unit is open");

    end_idle_hold(&before).await;
    let erase = submission(&cell, &root, 1, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    let (mut after, after_epoch) = forked_writer(&cell, &mut root, OTHER, ForkFrom::Head).await;

    assert!(put_refused(&cell, &mut before, before_epoch, 2, b"late", UNIT).await, "a fork taken before the erase refuses");
    assert!(put_refused(&cell, &mut after, after_epoch, 4, b"late", UNIT).await, "a fork taken after the erase refuses");
    assert!(put_refused(&cell, &mut root, root_epoch, 2, b"late", UNIT).await, "the root refuses");
    assert!(!put_refused(&cell, &mut before, before_epoch, 3, b"free", b"unit/other").await, "an unrelated unit writes");
    assert!(!put_refused(&cell, &mut after, after_epoch, 2, b"free", b"unit/other").await);
    assert!(!put_refused(&cell, &mut root, root_epoch, 3, b"free", b"unit/other").await);
    assert!(!adapter_rows(&before).await.iter().any(|(id, _)| id == b"late"), "the refused put landed nothing");
}

#[tokio::test]
async fn generation_purge_raises_an_already_born_forks_floor() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;
    use rtdb_typed::generation_floor::GenerationFloor;
    use rtdb_value::unit_digest::GenerationUnit;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, epoch) = writer_with_history(&cell).await;
    let (mut fork, fork_epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    let purged = GenerationUnit { protection: [8; 32], generation: 6 };
    let purge = submission(&cell, &root, 1, vec![], vec![erase_unit(&purged.to_unit())]);
    assert!(matches!(submit(&mut root, epoch, purge).await.adapter, Some(Evidence::Applied { .. })));

    let below = GenerationUnit { generation: 5, ..purged };
    let stale = submission(&cell, &fork, 1, vec![], vec![put_unit(b"stale", b"rejected", &below.to_unit())]);
    assert_eq!(submit(&mut fork, fork_epoch, stale).await.adapter, Some(Evidence::Unrecorded(Refusal::GenerationBelowFloor {
        mutation: 0, protection: purged.protection, generation: 5, floor: GenerationFloor::AtLeast(7),
    })));
    let successor = GenerationUnit { generation: 7, ..purged };
    let current = submission(&cell, &fork, 2, vec![], vec![put_unit(b"current", b"retained", &successor.to_unit())]);
    assert!(matches!(under_publication(&mut fork, current, i64::MAX - 1, [successor]).await.adapter, Some(Evidence::Applied { .. })));
    assert_eq!(adapter_rows(&fork).await, [(b"current".to_vec(), b"retained".to_vec())]);
}

/// R5b: a fork created after the erase from a cut before it holds no marker in the history it inherits, and still
/// refuses the unit.
#[tokio::test]
async fn a_fork_created_after_the_erase_from_a_cut_before_it_refuses_the_unit() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, root_epoch) = writer_with_history(&cell).await;
    let earlier = submission(&cell, &root, 1, vec![], vec![put_value(b"kept", b"value")]);
    let cut = submit(&mut root, root_epoch, earlier).await.system_time;
    let erase = submission(&cell, &root, 2, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));

    let (mut fork, epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::AsOf(cut)).await;
    assert!(put_refused(&cell, &mut fork, epoch, 3, b"late", UNIT).await);
    assert!(!put_refused(&cell, &mut fork, epoch, 4, b"free", b"unit/other").await);
}

/// R5b: a restore of the root to a cut before its erase rewinds past the unit's marker, and the restored incarnation
/// still refuses the unit through the erase ledger; an unrelated unit writes.
#[tokio::test]
async fn a_restore_chain_incarnation_rewound_past_the_erase_refuses_the_unit() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, epoch) = writer_with_history(&cell).await;
    let earlier = submission(&cell, &root, 1, vec![], vec![put_value(b"kept", b"value")]);
    let earlier = submit(&mut root, epoch, earlier).await;
    let erase = submission(&cell, &root, 2, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));

    root.forks().restore_to(earlier.system_time).await.unwrap();
    assert!(put_refused(&cell, &mut root, epoch, 3, b"late", UNIT).await);
    assert!(!put_refused(&cell, &mut root, epoch, 4, b"free", b"unit/other").await);
}

/// R5b: an erase by unit that reaches no version still closes its unit for the family: its record owes an erase
/// ledger entry naming the unit's digest, which a fork taken before it reads.
#[tokio::test]
async fn an_erase_of_a_unit_no_row_carries_yet_closes_it_for_a_fork_taken_before_it() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, root_epoch) = writer_with_history(&cell).await;
    let (mut fork, epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    let erase = submission(&cell, &root, 1, vec![], vec![erase_unit(b"unit/unwritten")]);
    let receipt = submit(&mut root, root_epoch, erase).await;
    assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })));
    let deadline = rtdb_history::erasure_time::legal_erase_by_bound(receipt.system_time, root.options.legal_erasure_bound).unwrap();
    assert_eq!(receipt.erasure, Some(deadline));
    let entry = rtdb_erase_ledger::erase_ledger::listed(root.store.as_ref(), &root.options.domain, DATABASE).await.unwrap();
    let entry = rtdb_erase_ledger::erase_ledger::entry(root.store.as_ref(), &root.options.domain, DATABASE, *entry.last().unwrap()).await.unwrap();
    assert!(entry.tables.is_empty());
    assert_eq!(entry.erase_by, deadline);
    assert_eq!(entry.units, vec![rtdb_value::unit_digest::UnitDigest::of(b"unit/unwritten").0], "the entry names the unit by digest alone");
    assert!(put_refused(&cell, &mut fork, epoch, 1, b"late", b"unit/unwritten").await);
}

/// The legal deadline runs from the time the erasure was asked for. One that has passed is stated as it is, also after another
/// erase, and the ledger entry gives both times. A time after the commit is refused.
#[tokio::test(start_paused = true)]
async fn an_erase_is_due_from_when_it_was_asked_for_even_where_that_has_passed() {
    use rtdb_value::timestamp::Timestamp;

    let asked_for = |unit: &[u8], requested| adapter::Mutation::Erase(adapter::EraseUnits {
        units: [unit.to_vec()].into(), permit: [7; 32], hold: None, requested_at: Some(requested),
    });
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let bound = writer.options.legal_erasure_bound;
    let foreseen = submission(&cell, &writer, 1, vec![], vec![asked_for(UNIT, Timestamp(i64::MAX))]);
    let refused = submit(&mut writer, epoch, foreseen).await;
    assert!(matches!(refused.adapter, Some(Evidence::Unrecorded(Refusal::InvalidMutation { mutation: 0 }))), "{refused:?}");
    assert!(!put_refused(&cell, &mut writer, epoch, 2, b"free", UNIT).await, "nothing was erased");

    let asked = Timestamp(writer.head().cut().system_time.0 - 2 * i64::try_from(bound.as_micros()).unwrap());
    let erase = submission(&cell, &writer, 3, vec![], vec![asked_for(UNIT, asked)]);
    let receipt = submit(&mut writer, epoch, erase).await;
    let deadline = rtdb_history::erasure_time::legal_erase_by_bound(asked, bound).unwrap();
    assert!(deadline < receipt.system_time, "the erase is late when it commits");
    assert_eq!(receipt.erasure, Some(deadline));
    let next = submission(&cell, &writer, 4, vec![], vec![erase_unit(b"unit/other")]);
    submit(&mut writer, epoch, next).await;
    let entry = rtdb_erase_ledger::erase_ledger::entry(
        writer.store.as_ref(), &writer.options.domain, DATABASE, receipt.basis.position(),
    ).await.unwrap();
    assert_eq!((entry.t_e, entry.requested_at, entry.erase_by), (receipt.system_time, Some(asked), deadline));

    drop(writer);
    let mut writer = cell.writer(DATABASE, 2).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    assert!(put_refused(&cell, &mut writer, epoch, 5, b"late", UNIT).await, "the record opens again with its passed deadline");
}

/// The position of the newest entry of `database`'s erase ledger.
async fn newest_erase(writer: &WriterCore, database: Uuid) -> u64 {
    *rtdb_erase_ledger::erase_ledger::listed(writer.store.as_ref(), &writer.options.domain, database).await.unwrap().last().unwrap()
}

/// The position of `member`'s entry resolving the erase `issuer` issued at `position`, where it holds one.
async fn resolution_of(writer: &WriterCore, member: Uuid, issuer: Uuid, position: u64) -> Option<u64> {
    rtdb_erase_ledger::erase_ledger::resolution(writer.store.as_ref(), &writer.options.domain, member, issuer, position).await.unwrap().last
}

/// The first record closes the unit, so no cut shows a row of it and no new one lands while its rows are still stored. The
/// writer stops twice: after the first record, and after a part whose ledger entry it did not write. Each next one goes on.
#[tokio::test(start_paused = true)]
async fn an_erase_of_more_rows_than_one_record_names_hides_them_at_once_and_goes_on_after_a_crash() {
    use rtdb_erase_ledger::erase_ledger;

    const ROWS: usize = 800;
    // Long keys fill a record with fewer rows.
    let name = |row: usize| [format!("{row:04}").as_bytes(), &[b'k'; 900]].concat();
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    for (batch, rows) in (0..ROWS).collect::<Vec<_>>().chunks(100).enumerate() {
        let puts = rows.iter().map(|row| put_in_family(&name(*row), b"gone", &[UNIT])).collect();
        let put = submission(&cell, &writer, batch as u8 + 1, vec![], puts);
        assert!(matches!(submit(&mut writer, epoch, put).await.adapter, Some(Evidence::Applied { .. })));
    }
    let kept = submission(&cell, &writer, 20, vec![], vec![put_in_family(b"kept", b"row", &[b"unit/other"])]);
    assert!(matches!(submit(&mut writer, epoch, kept).await.adapter, Some(Evidence::Applied { .. })));
    let written = writer.head().cut();

    let erase = submission(&cell, &writer, 21, vec![], vec![erase_unit(UNIT)]);
    let receipt = submit(&mut writer, epoch, erase).await;
    assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "{receipt:?}");
    let position = receipt.basis.position();
    let domain = writer.options.domain.clone();
    let store = Arc::clone(&writer.store);
    let opened = erase_ledger::entry(store.as_ref(), &domain, DATABASE, position).await.unwrap();
    assert!(opened.rows_owed && opened.tables.is_empty(), "the first record names no row");
    assert_eq!(receipt.erasure, Some(opened.erase_by));
    for cut in [writer.head().cut(), written] {
        let rows = adapter_rows_at(&writer, cut).await;
        assert_eq!(rows.iter().map(|(id, _)| id.as_slice()).collect::<Vec<_>>(), [b"kept".as_slice()], "no cut shows a row of the unit");
    }

    let owed = writer.erasure_reader.reading().unwrap().erasures().unresolved();
    assert_eq!(owed.len(), 1, "the issuer owes its own erase the rows");
    let first = rtdb_tx::request::FamilyResolution::new(*DATABASE.as_bytes(), owed[0].clone(), 1);
    writer.writes().apply_resolution(&first).await.unwrap();
    drop(writer);

    let mut writer = cell.writer(DATABASE, 2).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    assert!(put_refused(&cell, &mut writer, epoch, 22, b"late", UNIT).await);
    assert!(!writer.erasure_reader.reading().unwrap().erasures().has_unresolved(), "a write is decided only after the last part");
    let resolution = erase_ledger::resolution(store.as_ref(), &domain, DATABASE, DATABASE, position).await.unwrap();
    assert!(!resolution.parts.is_empty(), "one record did not name them all");
    let mut named = std::collections::BTreeSet::new();
    for at in resolution.entries().expect("the last part resolves the erase") {
        let (entry, subjects) = erase_ledger::subjects(store.as_ref(), &domain, DATABASE, at).await.unwrap();
        assert_eq!(entry.erase_by, opened.erase_by, "the deadline runs from the first record");
        assert_eq!(entry.part_of.is_some(), entry.resolves.is_empty());
        for iid in subjects.versions_of(&adapter_table().table_ref()).into_iter().flat_map(|rows| rows.keys()) {
            assert!(named.insert(*iid), "a row is named once");
        }
    }
    assert_eq!(named.len(), ROWS);
    let rows = adapter_rows(&writer).await;
    assert_eq!(rows.iter().map(|(id, _)| id.as_slice()).collect::<Vec<_>>(), [b"kept".as_slice()]);
}

/// Unrun. The fork holds more rows of the first unit than one record names. The root erases a second unit after the fork's first
/// record. The fork finishes the first erase, takes up the second, and writes again only then.
#[tokio::test(start_paused = true)]
async fn a_family_erase_that_comes_while_an_earlier_one_is_resolved_is_resolved_after_it() {
    use rtdb_erase_ledger::erase_ledger;
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    const ROWS: usize = 800;
    const SECOND: &[u8] = b"unit/second";
    let name = |row: usize| [format!("{row:04}").as_bytes(), &[b'k'; 900]].concat();
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, root_epoch) = writer_with_history(&cell).await;
    let (mut fork, epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    for (batch, rows) in (0..ROWS).collect::<Vec<_>>().chunks(100).enumerate() {
        let puts = rows.iter().map(|row| put_in_family(&name(*row), b"gone", &[UNIT])).collect();
        let put = submission(&cell, &fork, batch as u8 + 1, vec![], puts);
        assert!(matches!(submit(&mut fork, epoch, put).await.adapter, Some(Evidence::Applied { .. })));
    }
    let others = vec![put_in_family(b"second", b"gone", &[SECOND]), put_in_family(b"kept", b"row", &[b"unit/other"])];
    let put = submission(&cell, &fork, 20, vec![], others);
    assert!(matches!(submit(&mut fork, epoch, put).await.adapter, Some(Evidence::Applied { .. })));
    end_idle_hold(&fork).await;

    let erase = submission(&cell, &root, 1, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    let first = newest_erase(&root, DATABASE).await;
    fork.erasure_work().refresh_ledgers_now().await.unwrap();
    let owed = fork.erasure_reader.reading().unwrap().erasures().unresolved();
    assert_eq!(owed.len(), 1);
    let part = rtdb_tx::request::FamilyResolution::new(*CHILD.as_bytes(), owed[0].clone(), 0);
    let receipt = fork.writes().apply_resolution(&part).await.unwrap();
    fork.erasure().ensure_owed_ledger_entry(receipt.basis.position()).await.unwrap();

    let erase = submission(&cell, &root, 2, vec![], vec![erase_unit(SECOND)]);
    assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    let second = newest_erase(&root, DATABASE).await;
    assert!(second > first);
    assert_eq!(resolution_of(&fork, CHILD, DATABASE, first).await, None, "one record did not name them all");

    assert!(!put_refused(&cell, &mut fork, epoch, 21, b"free", b"unit/other").await);
    assert!(!fork.erasure_reader.reading().unwrap().erasures().has_unresolved());
    let ended = resolution_of(&fork, CHILD, DATABASE, first).await.expect("the first erase is resolved");
    assert!(resolution_of(&fork, CHILD, DATABASE, second).await.expect("the second erase is resolved") > ended);
    let parts = erase_ledger::resolution(fork.store.as_ref(), &fork.options.domain, CHILD, DATABASE, first).await.unwrap().parts;
    assert!(!parts.is_empty() && parts.iter().all(|&at| at < ended));
    let rows = adapter_rows(&fork).await;
    assert!(rows.iter().all(|(id, _)| id == b"kept" || id == b"free"), "no row of either unit is left: {}", rows.len());
}

/// A caller that records in one transaction that it erased, and what it owes for that, gets all of it in the first record or
/// none. Only the names of the rows wait. The batch puts one erased row again, so its record names that row at once.
#[tokio::test(start_paused = true)]
async fn an_erase_in_parts_lands_with_the_other_operations_of_its_batch_in_the_first_record() {
    use rtdb_erase_ledger::erase_ledger;

    const ROWS: usize = 800;
    let name = |row: usize| [format!("{row:04}").as_bytes(), &[b'k'; 900]].concat();
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    for (batch, rows) in (0..ROWS).collect::<Vec<_>>().chunks(100).enumerate() {
        let puts = rows.iter().map(|row| put_in_family(&name(*row), b"gone", &[UNIT])).collect();
        let put = submission(&cell, &writer, batch as u8 + 1, vec![], puts);
        assert!(matches!(submit(&mut writer, epoch, put).await.adapter, Some(Evidence::Applied { .. })));
    }

    // A write under a unit that its own batch closes is refused, whether it comes before the erase or after it.
    let late = put_in_family(b"late", b"row", &[UNIT]);
    for (retry, ops) in [(20, vec![late.clone(), erase_unit(UNIT)]), (21, vec![erase_unit(UNIT), late])] {
        let refused = submission(&cell, &writer, retry, vec![], ops);
        let receipt = submit(&mut writer, epoch, refused).await;
        assert!(matches!(&receipt.adapter, Some(Evidence::Unrecorded(Refusal::Erased { unit, .. })) if unit == UNIT), "{receipt:?}");
    }
    assert_eq!(adapter_rows(&writer).await.len(), ROWS, "a refused batch erases nothing");

    let ops = vec![
        put_in_family(b"closure", b"row", &[b"unit/other"]), erase_unit(UNIT), put_in_family(&name(7), b"again", &[b"unit/other"]),
        put_in_family(b"duty", b"row", &[b"unit/other"]),
    ];
    let batch = submission(&cell, &writer, 22, vec![], ops);
    let receipt = submit(&mut writer, epoch, batch).await;
    assert!(matches!(&receipt.adapter, Some(Evidence::Applied { erasures, .. }) if erasures.len() == 1), "{receipt:?}");
    let position = receipt.basis.position();
    let domain = writer.options.domain.clone();
    let store = Arc::clone(&writer.store);
    // The writer stops here. The one record holds the closure, the duty and the closed unit.
    drop(writer);

    let names = async |at| {
        let (entry, subjects) = erase_ledger::subjects(store.as_ref(), &domain, DATABASE, at).await.unwrap();
        let rows: Vec<_> = subjects.versions_of(&adapter_table().table_ref()).into_iter().flat_map(|rows| rows.keys().copied()).collect();
        (entry, rows)
    };
    let (first, mut named) = names(position).await;
    assert!(first.rows_owed);
    assert_eq!(named.len(), 1, "the first record names the row that its batch puts again");

    let mut writer = cell.writer(DATABASE, 2).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    assert!(put_refused(&cell, &mut writer, epoch, 23, b"late", UNIT).await);
    let rows = adapter_rows(&writer).await;
    let shown: std::collections::BTreeSet<_> = rows.iter().map(|(id, _)| id.clone()).collect();
    assert_eq!(shown, [b"closure".to_vec(), b"duty".to_vec(), name(7)].into());
    let resolution = erase_ledger::resolution(store.as_ref(), &domain, DATABASE, DATABASE, position).await.unwrap();
    for at in resolution.entries().expect("the last part resolves the erase") { named.extend(names(at).await.1); }
    assert_eq!(named.len(), ROWS, "each row is named once");
    assert_eq!(named.iter().collect::<std::collections::BTreeSet<_>>().len(), ROWS);
}

/// A fork below a fork holds a row of the fork above it and one of its own when the root erases their unit. The fork that
/// resolves the erase first names the inherited row. So the row can be missing from the lower fork's own entry, and the
/// entries of the whole chain always name both.
#[tokio::test(start_paused = true)]
async fn a_row_inherited_from_the_fork_between_is_named_by_whichever_of_the_two_resolves_first() {
    use rtdb_erase_ledger::erase_ledger;
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    for middle_first in [true, false] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let (mut root, root_epoch) = writer_with_history(&cell).await;
        let (mut middle, middle_epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
        let inherited = submission(&cell, &middle, 1, vec![], vec![put_in_family(b"ada", b"erase", &[UNIT])]);
        submit(&mut middle, middle_epoch, inherited).await;
        let (mut leaf, leaf_epoch) = forked_writer(&cell, &mut middle, OTHER, ForkFrom::Head).await;
        let own = submission(&cell, &leaf, 1, vec![], vec![put_in_family(b"bob", b"erase", &[UNIT])]);
        submit(&mut leaf, leaf_epoch, own).await;
        end_idle_hold(&middle).await;
        end_idle_hold(&leaf).await;
        let erase = submission(&cell, &root, 1, vec![], vec![erase_unit(UNIT)]);
        assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
        let position = newest_erase(&root, DATABASE).await;

        if middle_first {
            middle.erasure_work().hold_family_closure().await.unwrap();
            leaf.erasure_work().hold_family_closure().await.unwrap();
        } else {
            leaf.erasure_work().hold_family_closure().await.unwrap();
            middle.erasure_work().hold_family_closure().await.unwrap();
        }
        let named = async |database, at| {
            erase_ledger::places(cell.store.as_ref(), &root.options.domain, database, at).await.unwrap()
        };
        let issued = named(DATABASE, position).await;
        let above = named(CHILD, resolution_of(&middle, CHILD, DATABASE, position).await.unwrap()).await;
        let below = named(OTHER, resolution_of(&leaf, OTHER, DATABASE, position).await.unwrap()).await;
        assert!(issued.is_empty(), "the issuer never held either row");
        assert_eq!(above.len(), 1);
        assert_eq!(below.len(), if middle_first { 1 } else { 2 });
        assert_eq!(above.is_disjoint(&below), middle_first);
        assert_eq!(above.union(&below).count(), 2, "together they name both rows");
        let due = async |database, at| erase_ledger::entry(cell.store.as_ref(), &root.options.domain, database, at).await.unwrap().erase_by;
        for (writer, member) in [(&middle, CHILD), (&leaf, OTHER)] {
            let resolved = resolution_of(writer, member, DATABASE, position).await.unwrap();
            assert_eq!(due(member, resolved).await, due(DATABASE, position).await, "a resolution is due when the erase is");
        }
    }
}

/// A fork that is born after its parent resolved the root's erase inherits the receipt of that resolution. It owes one of its
/// own all the same, so its writer records it, then decides writes and flushes.
#[tokio::test(start_paused = true)]
async fn a_fork_born_after_its_parent_resolved_an_erase_resolves_it_too_and_takes_writes() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, root_epoch) = writer_with_history(&cell).await;
    let (mut middle, _) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    end_idle_hold(&middle).await;
    let erase = submission(&cell, &root, 1, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    let position = newest_erase(&root, DATABASE).await;
    middle.erasure_work().hold_family_closure().await.unwrap();
    let above = resolution_of(&middle, CHILD, DATABASE, position).await.expect("the parent resolved the erase");

    let (mut leaf, leaf_epoch) = forked_writer(&cell, &mut middle, OTHER, ForkFrom::Head).await;
    assert!(put_refused(&cell, &mut leaf, leaf_epoch, 1, b"late", UNIT).await);
    let own = resolution_of(&leaf, OTHER, DATABASE, position).await.expect("the fork records a resolution of its own");
    assert!(own > above, "the fork's own record lies above the parent's that it inherited");
    assert!(!leaf.erasure_reader.reading().unwrap().erasures().has_unresolved());
    assert!(!put_refused(&cell, &mut leaf, leaf_epoch, 2, b"kept", b"unit/other").await);
    let authority = leaf.authority().unwrap();
    leaf.flush_writer().flush_as(authority, super::super::flush::Trigger::Park).await.unwrap().unwrap();
    leaf.erasure_work().hold_family_closure().await.unwrap();
    assert_eq!(resolution_of(&leaf, OTHER, DATABASE, position).await, Some(own), "the fork resolves the erase once");
}

/// The root and its fork both wrote the row with the unit. The root's erase ends its own version and the posting that both
/// share the key of. The fork's resolution still finds the version that the fork wrote, and names only that one.
#[tokio::test(start_paused = true)]
async fn a_fork_that_wrote_an_inherited_row_again_names_its_own_version_in_its_resolution() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, root_epoch) = writer_with_history(&cell).await;
    let written = submission(&cell, &root, 1, vec![], vec![put_in_family(b"ada", b"erase", &[UNIT])]);
    assert!(matches!(submit(&mut root, root_epoch, written).await.adapter, Some(Evidence::Applied { .. })));
    let (mut fork, fork_epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    let again = submission(&cell, &fork, 2, vec![], vec![put_in_family(b"ada", b"again", &[UNIT])]);
    let again = submit(&mut fork, fork_epoch, again).await;
    assert!(matches!(again.adapter, Some(Evidence::Applied { .. })));
    end_idle_hold(&fork).await;
    let erase = submission(&cell, &root, 3, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    let position = newest_erase(&root, DATABASE).await;

    fork.erasure_work().hold_family_closure().await.unwrap();
    let resolved = resolution_of(&fork, CHILD, DATABASE, position).await.expect("holding the closure resolves the erase");
    let (_, subjects) = rtdb_erase_ledger::erase_ledger::subjects(cell.store.as_ref(), &fork.options.domain, CHILD, resolved).await.unwrap();
    let named: Vec<u64> = subjects.versions_of(&adapter_table().table_ref()).into_iter().flat_map(|rows| rows.values())
        .flatten().map(|mark| mark.version).collect();
    assert_eq!(named, [again.basis.position()]);
    assert!(!adapter_rows(&fork).await.iter().any(|(id, _)| id == b"ada"));
}

/// Unrun. The fork wrote the row of the root again and sleeps through the erase. The pass of the root rewrites the rows and leaves
/// the posting, which the fork's version shares. The fork wakes, names its version and publishes, and only then the posting goes.
#[tokio::test(start_paused = true)]
async fn a_pass_leaves_the_posting_until_a_sleeping_fork_has_named_its_own_version() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, root_epoch) = writer_with_history(&cell).await;
    let first = submission(&cell, &root, 1, vec![], vec![put_in_family(b"ada", b"erase", &[UNIT])]);
    submit(&mut root, root_epoch, first).await;
    let (mut fork, fork_epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    let again = submission(&cell, &fork, 2, vec![], vec![put_in_family(b"ada", b"again", &[UNIT])]);
    let again = submit(&mut fork, fork_epoch, again).await;
    let parked = fork.seat_lifecycle().park_cold().await.unwrap();
    fork.seat_lifecycle().seal_parked(parked).await.unwrap();
    drop(fork);
    let erase = submission(&cell, &root, 3, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    root.forks().retained_root(None).await.unwrap();
    let position = newest_erase(&root, DATABASE).await;

    let pass = async || rtdb_erasure::Collector::over(&cell.passes, cell.keeper_time(DATABASE)).run_erasures(DATABASE).await;
    let evidence = async || rtdb_erasure::progress::EraseProgressRecords::new(cell.store.as_ref(), &root.options.domain)
        .evidence(DATABASE, position).await.unwrap();
    let waits = pass().await.unwrap_err();
    assert_eq!(waits.code, rtdb_erasure::errors::ERASE_MEMBER_UNRESOLVED, "{waits:?}");
    assert!(evidence().await.covered.is_empty(), "nothing is covered while the posting stands");
    assert_eq!(stored_in(&cell, &root, &[adapter_table().table_ref()], UNIT).await, 0, "the root's row is rewritten at once");

    let mut fork = cell.writer(CHILD, 2).await;
    fork.erasure_work().hold_family_closure().await.unwrap();
    let resolved = resolution_of(&fork, CHILD, DATABASE, position).await.expect("the woken fork resolves the erase");
    assert_eq!(named_versions(&fork, CHILD, resolved).await, [again.basis.position()]);
    fork.forks().retained_root(None).await.unwrap();
    pass().await.unwrap();
    assert!(evidence().await.covered.contains_key(&CHILD));
    assert_eq!(stored_with_unit(&cell, &root, UNIT).await, 0);
}

/// Unrun. The fork was taken before its parent was lost, and it wrote the row again. The successor erases the unit and ends while
/// the fork sleeps. The pass over the relatives of the successor leaves the posting, so the woken fork still finds its own version.
#[tokio::test(start_paused = true)]
async fn a_pass_for_an_ended_successor_leaves_the_posting_for_a_fork_from_before_the_loss() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    const FORK: Uuid = Uuid::from_u128(0x323456789abcdef0123456789abcdef0);
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut lost, epoch) = writer_with_history(&cell).await;
    let first = submission(&cell, &lost, 1, vec![], vec![put_in_family(b"ada", b"erase", &[UNIT])]);
    submit(&mut lost, epoch, first).await;
    let (mut fork, fork_epoch) = forked_writer(&cell, &mut lost, FORK, ForkFrom::Head).await;
    let again = submission(&cell, &fork, 2, vec![], vec![put_in_family(b"ada", b"again", &[UNIT])]);
    let again = submit(&mut fork, fork_epoch, again).await;
    let parked = fork.seat_lifecycle().park_cold().await.unwrap();
    fork.seat_lifecycle().seal_parked(parked).await.unwrap();
    drop(fork);

    let (at, root) = lost.forks().retained_root(None).await.unwrap();
    cell.loss_successor(DATABASE, at, root).await;
    drop(lost);
    cell.logs.declare_loss(DATABASE, CHILD, at).await.unwrap();
    let mut successor = cell.writer(CHILD, 1).await;
    let epoch = successor.writes().adapter_writer().await.unwrap().epoch;
    let erase = submission(&cell, &successor, 3, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut successor, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    let position = newest_erase(&successor, CHILD).await;
    let domain = successor.options.domain.clone();
    drop(successor);
    let collector = || rtdb_erasure::Collector::over(&cell.passes, cell.keeper_time(CHILD));
    collector().dispose(&cell.key_retirement, &cell.logs.observer(CHILD), cell.end(CHILD).await).await.unwrap();
    let roots = rtdb_fold_persisted::durable_roots::roots_prefix_key(CHILD).unwrap();
    assert!(cell.store.list(Some(&roots)).await.unwrap().is_empty(), "the pass runs without an image of the issuer");

    collector().run_erasures(CHILD).await.unwrap_err();
    let evidence = rtdb_erasure::progress::EraseProgressRecords::new(cell.store.as_ref(), &domain).evidence(CHILD, position).await.unwrap();
    assert!(!evidence.covered.contains_key(&FORK), "the fork is not covered while the posting stands");

    let mut fork = cell.writer(FORK, 2).await;
    fork.erasure_work().hold_family_closure().await.unwrap();
    let resolved = resolution_of(&fork, FORK, CHILD, position).await.expect("the woken fork resolves the erase of the successor");
    assert_eq!(named_versions(&fork, FORK, resolved).await, [again.basis.position()]);
}

/// Unrun. The root wrote the row twice before its fork was taken, and a restore in place then took the second version back in
/// the root alone. The root's erase names the first version. The fork's resolution names the second one, which its own history
/// still holds.
#[tokio::test(start_paused = true)]
async fn a_fork_names_the_version_that_a_restore_of_its_parent_undid_before_the_erase() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, root_epoch) = writer_with_history(&cell).await;
    let first = submission(&cell, &root, 1, vec![], vec![put_in_family(b"ada", b"first", &[UNIT])]);
    let first = submit(&mut root, root_epoch, first).await;
    let second = submission(&cell, &root, 2, vec![], vec![put_in_family(b"ada", b"second", &[UNIT])]);
    let second = submit(&mut root, root_epoch, second).await;
    let (mut fork, _) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    end_idle_hold(&fork).await;
    root.forks().restore_to(first.system_time).await.unwrap();
    let erase = submission(&cell, &root, 3, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    let position = newest_erase(&root, DATABASE).await;
    let table = adapter_table().table_ref();
    let named = |subjects: &rtdb_fold_core::erasure::ErasedSubjects| -> Vec<u64> {
        subjects.versions_of(&table).into_iter().flat_map(|rows| rows.values()).flatten().map(|mark| mark.version).collect()
    };
    let domain = root.options.domain.clone();
    let (_, issued) = rtdb_erase_ledger::erase_ledger::subjects(cell.store.as_ref(), &domain, DATABASE, position).await.unwrap();
    assert_eq!(named(&issued), [first.basis.position()], "the root's history holds the first version alone");

    fork.erasure_work().hold_family_closure().await.unwrap();
    let resolved = resolution_of(&fork, CHILD, DATABASE, position).await.expect("holding the closure resolves the erase");
    let (_, resolved) = rtdb_erase_ledger::erase_ledger::subjects(cell.store.as_ref(), &domain, CHILD, resolved).await.unwrap();
    assert_eq!(named(&resolved), [second.basis.position()]);
}

/// Unrun. As above, but the pass of the root empties the file of the second version before the fork names it: the fork sleeps, or
/// it is still under way. Its content goes at once. The posting stays, the fork names what is left of the version, and a guard of
/// the fork from before its resolution hears that the row ended.
#[tokio::test(start_paused = true)]
async fn a_fork_names_a_version_that_a_restore_undid_and_a_pass_emptied_before_it_woke() {
    use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, durable_roots::put_birth_root, persisted::history::ForkFrom};
    use rtdb_history::lineage::{Audience, AudienceSalt, BirthStatement};

    for under_way in [false, true] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let (mut root, root_epoch) = writer_with_history(&cell).await;
        let first = submission(&cell, &root, 1, vec![], vec![put_in_family(b"ada", b"first", &[UNIT])]);
        let first = submit(&mut root, root_epoch, first).await;
        let second = submission(&cell, &root, 2, vec![], vec![put_in_family(b"ada", b"second", &[UNIT])]);
        let second = submit(&mut root, root_epoch, second).await;
        let origin = root.forks().fork_root(CHILD, ForkFrom::Head).await.unwrap();
        let statement = BirthStatement::new([0x5a; 32]).unwrap().over(Audience::Closed, AudienceSalt::new([0x5c; 32]));
        let birth = root.forks().shared_birth(CHILD, &origin, DEFAULT_HISTORY_WINDOW, None, statement).await.unwrap();
        let cell_ref = &cell;
        let birth_ref = &birth;
        let be_born = || async {
            put_birth_root(cell_ref.store.as_ref(), CHILD, birth_ref, None).await.unwrap();
            cell_ref.logs.observer(CHILD).adopt_fork(birth_ref.root.clone(), birth_ref.basis.clone()).await.unwrap();
        };
        if !under_way { be_born().await; }

        root.forks().restore_to(first.system_time).await.unwrap();
        let erase = submission(&cell, &root, 3, vec![], vec![erase_unit(UNIT)]);
        assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
        root.forks().retained_root(None).await.unwrap();
        let position = newest_erase(&root, DATABASE).await;
        let pass = async || rtdb_erasure::Collector::over(&cell.passes, cell.keeper_time(DATABASE)).run_erasures(DATABASE).await;
        assert_eq!(pass().await.unwrap_err().code, rtdb_erasure::errors::ERASE_MEMBER_UNRESOLVED, "under way: {under_way}");
        assert_eq!(stored_in(&cell, &root, &[adapter_table().table_ref()], UNIT).await, 0, "no value waits for the fork");

        if under_way { be_born().await; }
        let mut fork = cell.writer(CHILD, 1).await;
        let fork_epoch = fork.writes().adapter_writer().await.unwrap().epoch;
        let since = fork.head().cut().basis.position();
        fork.erasure_work().hold_family_closure().await.unwrap();
        let resolved = resolution_of(&fork, CHILD, DATABASE, position).await.expect("the woken fork resolves the erase");
        assert!(named_versions(&fork, CHILD, resolved).await.contains(&second.basis.position()), "under way: {under_way}");
        let unchanged = |since| Guard::Unchanged { predicate: ids_between(b"ada", b"adb"), since };
        let stale = submission(&cell, &fork, 4, vec![unchanged(since)], vec![put_value(b"zz", b"x")]);
        let answer = submit(&mut fork, fork_epoch, stale).await;
        assert!(!matches!(answer.adapter, Some(Evidence::Applied { .. })), "the basis showed the row: {answer:?}");
        let fresh = submission(&cell, &fork, 5, vec![unchanged(resolved)], vec![put_value(b"zz", b"x")]);
        let answer = submit(&mut fork, fork_epoch, fresh).await;
        assert!(matches!(answer.adapter, Some(Evidence::Applied { .. })), "nothing changed after the resolution: {answer:?}");

        fork.forks().retained_root(None).await.unwrap();
        pass().await.unwrap();
        assert_eq!(stored_with_unit(&cell, &root, UNIT).await, 0, "the posting went with the last version that nobody had named");
    }
}

#[tokio::test]
async fn a_fork_can_erase_after_its_ancestor_ends() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, _) = writer_with_history(&cell).await;
    let (mut fork, epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    let erase = submission(&cell, &fork, 1, vec![], vec![erase_unit(UNIT)]);
    let refused = submit(&mut fork, epoch, erase.clone()).await;
    assert!(matches!(refused.adapter, Some(Evidence::Unrecorded(Refusal::InvalidMutation { mutation: 0 }))));

    drop(root);
    cell.end(DATABASE).await;
    let applied = submit(&mut fork, epoch, erase).await;
    assert!(matches!(applied.adapter, Some(Evidence::Applied { .. })));
    assert_eq!(newest_erase(&fork, CHILD).await, applied.basis.position());
}

/// R5c: a fork's own row carrying the unit, written before the root's erase, is masked at every cut once the fork
/// holds the closure, by the fork's own resolution, whose entry names the root's erase and the unit's digest; a row of
/// an unrelated unit is untouched.
#[tokio::test(start_paused = true)]
async fn a_forks_own_row_carrying_the_unit_is_masked_at_every_cut_by_its_own_resolution() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, root_epoch) = writer_with_history(&cell).await;
    let (mut fork, fork_epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    assert!(!put_refused(&cell, &mut fork, fork_epoch, 1, b"own", UNIT).await);
    assert!(!put_refused(&cell, &mut fork, fork_epoch, 2, b"kept", b"unit/other").await);
    let written = fork.head().cut();
    assert!(adapter_rows(&fork).await.iter().any(|(id, _)| id == b"own"));

    end_idle_hold(&fork).await;
    let erase = submission(&cell, &root, 1, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    let position = newest_erase(&root, DATABASE).await;
    assert_eq!(resolution_of(&fork, CHILD, DATABASE, position).await, None, "the fork has not held the closure yet");

    fork.erasure_work().hold_family_closure().await.unwrap();
    let resolved = resolution_of(&fork, CHILD, DATABASE, position).await.expect("holding the closure resolves the erase");
    let entry = rtdb_erase_ledger::erase_ledger::entry(fork.store.as_ref(), &fork.options.domain, CHILD, resolved).await.unwrap();
    assert_eq!(entry.resolves, vec![(*DATABASE.as_bytes(), position)]);
    assert_eq!(entry.units, vec![rtdb_value::unit_digest::UnitDigest::of(UNIT).0]);
    for rows in [adapter_rows(&fork).await, adapter_rows_at(&fork, written).await] {
        assert!(!rows.iter().any(|(id, _)| id == b"own"), "the fork's own version carrying the unit reads as erased");
        assert!(rows.iter().any(|(id, _)| id == b"kept"), "an unrelated unit's row is untouched");
    }
    assert!(put_refused(&cell, &mut fork, fork_epoch, 3, b"late", UNIT).await);
    fork.erasure_work().hold_family_closure().await.unwrap();
    assert_eq!(newest_erase(&fork, CHILD).await, resolved, "a member resolves each family erase once");
}

/// A compaction planned after the root's erase and before the fork resolved it leaves out the fork's own row, whose unit is
/// then in no file. Published first, it would leave a resolution that names no row. So the fork resolves before the file is
/// live, and the job is planned again once.
#[tokio::test(start_paused = true)]
async fn a_fork_resolves_a_family_erase_before_a_rewrite_that_leaves_out_its_own_row() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;
    use rtdb_maintenance::jobs::{JobBuilder, JobKind};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, root_epoch) = writer_with_history(&cell).await;
    let (mut fork, fork_epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    let own = submission(&cell, &fork, 1, vec![], vec![put_in_family(b"bob", b"erase", &[UNIT])]);
    assert!(matches!(submit(&mut fork, fork_epoch, own).await.adapter, Some(Evidence::Applied { .. })));
    let authority = fork.authority().unwrap();
    fork.flush_writer().flush_as(authority, super::super::flush::Trigger::Park).await.unwrap().unwrap();
    end_idle_hold(&fork).await;
    let erase = submission(&cell, &root, 1, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    let position = newest_erase(&root, DATABASE).await;

    let prepare = async |fork: &WriterCore| {
        let planned = fork.flush_read().job_root().unwrap();
        let request = cell.jobs.compaction_requests(CHILD, planned).await.unwrap().into_iter()
            .find(|request| matches!(&request.job, JobKind::Compaction { table, .. } if *table == adapter_table().table_ref())).unwrap();
        let record = cell.jobs.build(&request, &tokio_util::sync::CancellationToken::new()).await.unwrap().unwrap();
        let request = rtdb_catalog::PublicationRequest::prepare(record, request.ledger.clone()).unwrap();
        fork.flush_read().publication_basis().unwrap().prepare(request, &fork.buffers).await.unwrap()
    };
    let rewrite = prepare(&fork).await;
    assert_eq!(resolution_of(&fork, CHILD, DATABASE, position).await, None, "the job is planned before the resolution");

    let refused = fork.flush_writer().publish_derived(rewrite).await.unwrap_err();
    assert!(refused.is(&rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::LedgerOvertaken)), "{refused:?}");
    let resolved = resolution_of(&fork, CHILD, DATABASE, position).await.expect("the refusal follows the resolution");
    let named = rtdb_erase_ledger::erase_ledger::places(cell.store.as_ref(), &fork.options.domain, CHILD, resolved).await.unwrap();
    assert_eq!(named.len(), 1, "the resolution names the row that the rewrite leaves out");

    let authority = fork.authority().unwrap();
    fork.flush_writer().flush_as(authority, super::super::flush::Trigger::Park).await.unwrap().unwrap();
    let again = prepare(&fork).await;
    assert_eq!(fork.flush_writer().publish_derived(again).await.unwrap(), rtdb_catalog::Decision::Applied);
    assert_eq!(newest_erase(&fork, CHILD).await, resolved, "one family erase refuses a job once");
}

/// The parent commits an erase and waits for the fork's hold. Until then the fork ends the inherited version, flushes that
/// alone, and builds an index section beside it. No version in that file is as old as the erase, and the section still
/// names the erased value. The purge punctures it.
#[tokio::test(start_paused = true)]
async fn a_section_beside_a_version_that_a_fork_ended_before_its_mask_is_punctured() {
    use rtdb_erasure::footprint::{may_end, may_hold};
    use rtdb_fold_persisted::persisted::history::ForkFrom;
    use rtdb_maintenance::jobs::{JobBuilder, JobReply};
    use rtdb_typed::model::{IndexDef, IndexKind};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut parent, parent_epoch) = writer_with_history(&cell).await;
    let inherited = submission(&cell, &parent, 1, vec![], vec![put_unit(b"subject", b"erased", UNIT)]);
    submit(&mut parent, parent_epoch, inherited).await;
    let (mut fork, epoch) = forked_writer(&cell, &mut parent, CHILD, ForkFrom::Head).await;
    // Its hold opens with its first write.
    let own = submission(&cell, &fork, 1, vec![], vec![put_value(b"own", b"kept")]);
    submit(&mut fork, epoch, own).await;
    fork.forks().retained_root(None).await.unwrap();

    let erase = submission(&cell, &parent, 2, vec![], vec![erase_unit(UNIT)]);
    let mut erasing = Box::pin(submit(&mut parent, parent_epoch, erase));
    assert!(tokio::time::timeout(Duration::from_millis(1), &mut erasing).await.is_err(), "the erase waits for the fork's hold");
    cell.at(cell.time.load(std::sync::atomic::Ordering::SeqCst) + 1_000);
    let ended = submission(&cell, &fork, 2, vec![], vec![delete(b"subject")]);
    let ended = submit(&mut fork, epoch, ended).await;
    assert!(matches!(ended.adapter, Some(Evidence::Applied { .. })), "{ended:?}");
    fork.forks().retained_root(None).await.unwrap();

    let table = adapter_table().table_ref();
    let mut indexed = adapter_definition();
    indexed.indexes.push(IndexDef { name: "by_value".into(), kind: IndexKind::Ordered { columns: vec!["value".into()] } });
    let define = submission(&cell, &fork, 3, vec![], vec![adapter::Mutation::Define(indexed)]);
    submit(&mut fork, epoch, define).await;
    fork.forks().retained_root(None).await.unwrap();
    let requests = cell.jobs.section_requests(CHILD, fork.flush_read().job_root().unwrap()).await.unwrap().complete().unwrap();
    for request in requests {
        let Some(built) = cell.jobs.build(&request, &tokio_util::sync::CancellationToken::new()).await.unwrap() else { continue };
        fork.flush_writer().accept_job(&request, JobReply::Built(built)).await.unwrap();
    }
    let head = fork.head();
    let files: Vec<_> = head.catalog().tries(&table).await.unwrap().files().iter().map(|file| Arc::clone(&file.descriptor)).collect();

    end_idle_hold(&fork).await;
    let erased = erasing.await;
    let position = erased.basis.position();
    assert!(ended.system_time > erased.system_time, "the fork ended the version after the erase took its time");
    assert_eq!(resolution_of(&fork, CHILD, DATABASE, position).await, None);
    let (_, subjects) = rtdb_erase_ledger::erase_ledger::subjects(cell.store.as_ref(), &fork.options.domain, DATABASE, position).await.unwrap();
    let late: Vec<_> = files.iter()
        .filter(|file| !may_hold(&table, file, &subjects).unwrap() && may_end(&table, file, &subjects).unwrap())
        .flat_map(|file| file.index_backfills.iter().flat_map(|backfill| backfill.objects()))
        .map(|object| {
            let name: rtdb_value::object::ObjectName = object.name.clone().unwrap().try_into().unwrap();
            rtdb_blob::key::ObjectKey::new(rtdb_value::object::published_object_key(name).unwrap()).unwrap()
        })
        .collect();
    assert!(!late.is_empty(), "a section stands beside the file that only ends the version");
    for object in &late {
        cell.store.read_object(object, rtdb_store::ObjectRead::Range(0..1)).await.unwrap();
    }

    assert!(fork.apply_lineage_masks().await.unwrap());
    fork.forks().retained_root(None).await.unwrap();
    parent.forks().retained_root(None).await.unwrap();
    let outcomes = rtdb_erasure::Collector::over(&cell.passes, cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    assert!(outcomes[&position].audit.as_ref().is_some_and(|audit| !audit.failed()), "{:?}", outcomes[&position]);
    for object in &late {
        let read = cell.store.read_object(object, rtdb_store::ObjectRead::Range(0..1)).await;
        assert!(matches!(read, Err(rtdb_blob::error::Error::KeyPunctured { .. })), "{object:?} still opens: {read:?}");
    }
}

/// A fork's row carries the unit its parent erases, and the fork's writer stops before it resolves the erase. A root is
/// then recovered with no writer. Its readers hide the row, and its files keep it, so the resolution names it: by the
/// fork's next writer when the loss is refused, and by the successor's when it is declared. A redacted row would leave
/// both resolutions empty, and a follower that resumes past one would keep the row.
#[tokio::test(start_paused = true)]
async fn a_root_recovered_without_a_writer_keeps_the_row_a_pending_family_erase_must_name() {
    use logkeeper_contract::SealEnvelope;
    use rtdb_fold_persisted::{durable_roots::ColdRoot, persisted::history::ForkFrom};

    for declared in [false, true] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let (mut root, root_epoch) = writer_with_history(&cell).await;
        let (mut fork, fork_epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
        let own = submission(&cell, &fork, 1, vec![], vec![put_in_family(b"bob", b"erase", &[UNIT])]);
        assert!(matches!(submit(&mut fork, fork_epoch, own).await.adapter, Some(Evidence::Applied { .. })));
        end_idle_hold(&fork).await;
        let erase = submission(&cell, &root, 1, vec![], vec![erase_unit(UNIT)]);
        assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
        let position = newest_erase(&root, DATABASE).await;
        drop(fork);

        let log = cell.logs.database_log(Arc::new(cell.logs.handle(1)), CHILD);
        let version = log.head().await.unwrap().version;
        let next = Next::Hot { checkpoint: None, last_allowed: None };
        let Sealed::Hot { writer, .. } = log.heads().seal(SealEnvelope::new(&log.db, version, next)).await.unwrap()
        else { panic!("a seal to Hot installs a writer") };
        drop(writer);
        let observed = log.observe_head().await.unwrap();
        let recovered = cell.storage.writerless_boundary(log.clone(), &observed).await.unwrap();
        assert_eq!(resolution_of(&root, CHILD, DATABASE, position).await, None, "a recovery appends no resolution");
        let reader = cell.storage.recorded_reader_state_at_head(log.clone(), observed.into_head()).await.unwrap();
        assert!(!adapter_rows(&reader).await.iter().any(|(id, _)| id == b"bob"), "the recovered root hides the row");
        drop(reader);

        let member = if declared {
            let object = rtdb_fold_persisted::durable_roots::newest_object(cell.store.as_ref(), CHILD).await.unwrap().unwrap();
            let ColdRoot::Root(image) = object.decode().unwrap() else { panic!("a root of the fork's own") };
            cell.logs.bear_fork(
                OTHER, CHILD, recovered.through.0, image.root_publish.root,
                rtdb_fold_persisted::durable_roots::ForkCut::DeclaredLoss { lost: CHILD, inherited: None },
                rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW,
            ).await.unwrap();
            cell.logs.declare_loss(CHILD, OTHER, recovered.through.0).await.unwrap();
            OTHER
        } else {
            CHILD
        };
        let mut next = cell.writer(member, 2).await;
        next.erasure_work().hold_family_closure().await.unwrap();
        let resolved = resolution_of(&next, member, DATABASE, position).await.expect("the next writer resolves the erase");
        let named = rtdb_erase_ledger::erase_ledger::places(cell.store.as_ref(), &next.options.domain, member, resolved).await.unwrap();
        assert_eq!(named.len(), 1, "the resolution names the row the lost writer wrote");
        assert!(!adapter_rows(&next).await.iter().any(|(id, _)| id == b"bob"));
    }
}

/// The parent's erase lands after the fork last resolved, and the fork's next step records the masks it inherits. The mask
/// comes after the resolution. A mask without one would prove a root recovered at that point clean while its files still
/// hold the fork's own row, and the parent's image review would settle over it.
#[tokio::test(start_paused = true)]
async fn an_inherited_mask_is_recorded_only_after_the_family_erase_is_resolved() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, root_epoch) = writer_with_history(&cell).await;
    let (mut fork, fork_epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    let own = submission(&cell, &fork, 1, vec![], vec![put_in_family(b"bob", b"erase", &[UNIT])]);
    assert!(matches!(submit(&mut fork, fork_epoch, own).await.adapter, Some(Evidence::Applied { .. })));
    fork.erasure_work().resolve_family_erasures().await.unwrap();
    end_idle_hold(&fork).await;
    let erase = submission(&cell, &root, 1, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    let position = newest_erase(&root, DATABASE).await;
    assert_eq!(resolution_of(&fork, CHILD, DATABASE, position).await, None);

    assert!(fork.apply_lineage_masks().await.unwrap());
    let resolved = resolution_of(&fork, CHILD, DATABASE, position).await.expect("the mask follows the resolution");
    let reflected = fork.head().meta.erase_on_history(DATABASE.into_bytes(), position).expect("the mask is recorded");
    assert!(resolved < reflected.0, "resolved at {resolved}, reflected at {}", reflected.0);
    let named = rtdb_erase_ledger::erase_ledger::places(cell.store.as_ref(), &fork.options.domain, CHILD, resolved).await.unwrap();
    assert_eq!(named.len(), 1, "the resolution names the fork's own row");
}

/// A resolution of the writer's own refunds the bound of a row that it ends. A member that cannot stage the refund repeats the
/// resolution and takes no write until it succeeds.
#[tokio::test(start_paused = true)]
async fn a_fork_takes_writes_again_once_a_family_erase_ended_its_bounded_row() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;
    use rtdb_typed::model::{IndexDef, IndexKind, TotalBound};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut root = cell.writer(DATABASE, 1).await;
    let root_epoch = root.writes().adapter_writer().await.unwrap().epoch;
    let mut definition = adapter_definition();
    definition.indexes.push(IndexDef { name: "seat_count".into(), kind: IndexKind::Total {
        group_by: Vec::new(), sums: Vec::new(), keeps_erased: false, overflow: Default::default(), on_expire: Default::default(),
        bound: Some(TotalBound::new(String::new(), 1, Vec::new())),
    } });
    let seat = |id: &[u8], units: &[&[u8]]| {
        let adapter::Mutation::Put { table, mut row } = adapter_put(id, b"value", units) else { unreachable!("a put") };
        row.bound_debits = adapter::BoundDebits::new(vec![adapter::BoundDebit {
            group: adapter::BoundGroup { table: table.clone(), index: "seat_count".into(), scope: Vec::new() },
            disposition: adapter::BoundDisposition::Refuse,
        }]).unwrap();
        adapter::Mutation::Put { table, row }
    };
    let define = submission(&cell, &root, 1, vec![], vec![adapter::Mutation::Define(definition)]);
    assert!(matches!(submit(&mut root, root_epoch, define).await.adapter, Some(Evidence::Applied { .. })));

    let (mut fork, epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    let own = submission(&cell, &fork, 1, vec![], vec![seat(b"first", &[UNIT])]);
    assert!(matches!(submit(&mut fork, epoch, own).await.adapter, Some(Evidence::Applied { .. })));
    let full = submission(&cell, &fork, 2, vec![], vec![seat(b"second", &[])]);
    assert!(matches!(submit(&mut fork, epoch, full).await.adapter, Some(Evidence::Refused(_))));
    end_idle_hold(&fork).await;
    let erase = submission(&cell, &root, 2, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    let position = newest_erase(&root, DATABASE).await;

    fork.erasure_work().hold_family_closure().await.unwrap();
    assert!(resolution_of(&fork, CHILD, DATABASE, position).await.is_some());
    let next = submission(&cell, &fork, 3, vec![], vec![seat(b"second", &[])]);
    let applied = submit(&mut fork, epoch, next).await;
    assert!(matches!(applied.adapter, Some(Evidence::Applied { .. })), "the erased row gave its seat back: {applied:?}");
    let over = submission(&cell, &fork, 4, vec![], vec![seat(b"third", &[])]);
    assert!(matches!(submit(&mut fork, epoch, over).await.adapter, Some(Evidence::Refused(_))), "one seat came back");
}

/// A write whose decision reads more than the limit of unpublished bytes is refused for good. No receipt keeps the refusal, so a
/// node with a larger limit decides the same request anew.
#[tokio::test(start_paused = true)]
async fn a_write_that_reads_more_than_the_unpublished_limit_is_refused_for_good_and_recorded_nowhere() {
    use rtdb_catalog::{Limits, UnpublishedBudget};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let large = submission(&cell, &writer, 1, vec![], vec![put_value(b"large", &vec![b'x'; 64 << 10])]);
    assert!(matches!(submit(&mut writer, epoch, large).await.adapter, Some(Evidence::Applied { .. })));
    let before = writer.head().cut().basis;

    let small = submission(&cell, &writer, 2, vec![], vec![put_value(b"large", b"small")]);
    let limits = Limits { unpublished_bytes: 32 << 10, l0_files_per_table: 64 };
    let usual = std::mem::replace(&mut writer.write_state.unpublished, UnpublishedBudget::new(limits).unwrap());
    let refused = writer.writes().adapter_submit_as(
        epoch, PRINCIPAL, Some(FENCE_ACTOR), small.clone(), rtdb_value::labels::DecisionVisibility::unrestricted(),
    ).await.unwrap_err();
    assert_eq!(refused.code, rtdb_budget::errors::READ_OVER_MEMORY, "{refused:?}");
    assert!(refused.context.is_empty(), "the bytes also count rows that the caller may not see");
    assert_eq!(writer.head().cut().basis, before);

    writer.write_state.unpublished = usual;
    assert!(matches!(submit(&mut writer, epoch, small).await.adapter, Some(Evidence::Applied { .. })));
}

/// A flush resolves the family erase before it publishes, and only a flush makes room under the unpublished limit. So a
/// fork that has none left still resolves, and its next flush can run.
#[tokio::test(start_paused = true)]
async fn a_fork_without_unpublished_room_still_resolves_a_family_erase() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, root_epoch) = writer_with_history(&cell).await;
    let (mut fork, fork_epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    let own = submission(&cell, &fork, 1, vec![], vec![put_in_family(b"bob", b"erase", &[UNIT])]);
    assert!(matches!(submit(&mut fork, fork_epoch, own).await.adapter, Some(Evidence::Applied { .. })));
    end_idle_hold(&fork).await;
    let erase = submission(&cell, &root, 1, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    let position = newest_erase(&root, DATABASE).await;

    let budget = Arc::clone(&fork.write_state.unpublished);
    let room = budget.limits().unpublished_bytes - budget.unpublished();
    let full = budget.admit_erasing(room, &fork.options.memory).unwrap();
    assert!(budget.admit_erasing(1, &fork.options.memory).is_err(), "no byte is left");

    fork.erasure_work().hold_family_closure().await.unwrap();
    let resolved = resolution_of(&fork, CHILD, DATABASE, position).await.expect("a full budget does not hold the resolution back");
    let named = rtdb_erase_ledger::erase_ledger::places(cell.store.as_ref(), &fork.options.domain, CHILD, resolved).await.unwrap();
    assert_eq!(named.len(), 1, "the resolution names the fork's own row");
    drop(full);
}

/// A fork wrote an inherited row so often that its history is longer than the node may hold. The erase of its ancestor holds
/// it back only until its own resolution, which needs no wake, and the fork takes writes again.
#[tokio::test(start_paused = true)]
async fn a_fork_whose_row_has_a_long_history_takes_writes_again_after_an_erase_of_its_ancestor() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    const VERSIONS: u8 = 48;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, root_epoch) = writer_with_history(&cell).await;
    let written = submission(&cell, &root, 1, vec![], vec![put_in_family(b"ada", b"erase", &[UNIT])]);
    assert!(matches!(submit(&mut root, root_epoch, written).await.adapter, Some(Evidence::Applied { .. })));
    let (mut fork, fork_epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    let long = vec![b'x'; 512 << 10];
    for retry in 1..=VERSIONS {
        let again = submission(&cell, &fork, retry, vec![], vec![put_in_family(b"ada", &long, &[UNIT])]);
        assert!(matches!(submit(&mut fork, fork_epoch, again).await.adapter, Some(Evidence::Applied { .. })));
        if retry % 8 == 0 { fork.flush_writer().flush().await.unwrap(); }
    }
    end_idle_hold(&fork).await;
    let erase = submission(&cell, &root, 3, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    let position = newest_erase(&root, DATABASE).await;

    fork.options.memory = rtdb_budget::memory::MemoryBudget::new(64 << 20);
    assert!(!put_refused(&cell, &mut fork, fork_epoch, VERSIONS + 1, b"later", b"unit/other").await);
    let whole = usize::from(VERSIONS) * long.len();
    assert!(fork.options.memory.peak_bytes() < whole, "no read held the history: {}", fork.options.memory.peak_bytes());
    let resolved = resolution_of(&fork, CHILD, DATABASE, position).await.expect("the write resolved the erase first");
    let (_, subjects) = rtdb_erase_ledger::erase_ledger::subjects(cell.store.as_ref(), &fork.options.domain, CHILD, resolved).await.unwrap();
    let named: usize = subjects.versions_of(&adapter_table().table_ref()).into_iter().flat_map(|rows| rows.values()).map(|marks| marks.len()).sum();
    assert_eq!(named, usize::from(VERSIONS));
    assert!(!adapter_rows(&fork).await.iter().any(|(id, _)| id == b"ada"));
}

/// An erase by unit reads of a row with a long history the names of its versions and none of their contents.
#[tokio::test(start_paused = true)]
async fn an_erase_by_unit_of_a_row_with_a_long_history_reads_only_the_names_of_its_versions() {
    const VERSIONS: u8 = 48;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, root_epoch) = writer_with_history(&cell).await;
    let long = vec![b'x'; 512 << 10];
    for retry in 1..=VERSIONS {
        let written = submission(&cell, &root, retry, vec![], vec![put_in_family(b"ada", &long, &[UNIT])]);
        assert!(matches!(submit(&mut root, root_epoch, written).await.adapter, Some(Evidence::Applied { .. })));
        if retry % 8 == 0 { root.flush_writer().flush().await.unwrap(); }
    }
    root.options.memory = rtdb_budget::memory::MemoryBudget::new(64 << 20);
    let erase = submission(&cell, &root, VERSIONS + 1, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    let whole = usize::from(VERSIONS) * long.len();
    assert!(root.options.memory.peak_bytes() < whole, "no read held the history: {}", root.options.memory.peak_bytes());
    assert!(!adapter_rows(&root).await.iter().any(|(id, _)| id == b"ada"));
}

/// Unrun. A fork that fails before any record of its own names a row of its parent's erase refuses every write. Each attempt
/// tells the operator, and the due that repeats it stands until one succeeds. A parked database is not woken for it.
#[tokio::test(start_paused = true)]
async fn a_fork_that_cannot_name_the_first_row_of_an_erase_tells_the_operator_until_it_can() {
    use crate::due::{Disposition, DueKey};
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, root_epoch) = writer_with_history(&cell).await;
    let (mut fork, fork_epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    assert!(!put_refused(&cell, &mut fork, fork_epoch, 1, b"own", UNIT).await);
    let due = Arc::new(super::DueItems::default());
    fork.options.due_reporter = Some(due.clone());
    end_idle_hold(&fork).await;
    let erase = submission(&cell, &root, 1, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));

    let told = || cell.incidents.count(crate::incidents::ERASE_PARTS_STALLED_TOTAL);
    for attempt in 1..=2 {
        cell.faults.fail_next_write("/erase-ledger/");
        let refused = fork.erasure_work().hold_family_closure().await.unwrap_err();
        assert_eq!(refused.code, crate::errors::FAMILY_ERASE_UNRESOLVED, "{attempt}: a caller learns what stops its write");
        assert!(refused.message.as_deref().is_some_and(|told| told.contains("failed with")), "{attempt}: {refused}");
        assert!(fork.erasure_reader.reading().unwrap().erasures().has_unresolved());
        assert_eq!(told(), attempt);
        assert!(due.has(CHILD, &DueKey::HeldCopies), "{attempt}: the next attempt is owed");
    }
    let (_, parked) = fork.erasure().due_report(false, Disposition::Parked).await.unwrap();
    assert!(!parked.by_key().contains_key(&DueKey::HeldCopies), "a parked database takes no write");

    fork.erasure_work().hold_family_closure().await.unwrap();
    assert_eq!(told(), 2);
    assert!(!due.has(CHILD, &DueKey::HeldCopies), "the last name ends it");
}

/// The resolution of a family erase met while a write is in flight takes no position, and that write still lands. The
/// resolution then follows it.
#[tokio::test(start_paused = true)]
async fn a_family_resolution_waits_for_the_writes_in_flight() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, root_epoch) = writer_with_history(&cell).await;
    let (mut fork, fork_epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    assert!(!put_refused(&cell, &mut fork, fork_epoch, 1, b"own", UNIT).await);
    let authority = fork.authority().unwrap();
    end_idle_hold(&fork).await;
    let request = submission(&cell, &fork, 2, vec![], vec![put_unit(b"kept", b"value", b"unit/other")]);
    let claims = rtdb_unit_store::crypt::tokens::verify_claims_in(
        fork.options.database, fork.tokens.as_ref(), std::iter::empty(), None,
    ).await;
    let crate::pipeline::writer::Planned::Append(write) = fork.writes()
        .decide_one(
            &rtdb_tx::transact::GuardedWrite::adapter(PRINCIPAL, request), TransactionOrder::Local, &claims, None,
            rtdb_tx::adapter::FreshPremises::NONE,
        ).await.unwrap()
        else { panic!("expected append plan") };

    let erase = submission(&cell, &root, 1, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    let position = newest_erase(&root, DATABASE).await;

    let refused = fork.erasure_work().hold_family_closure().await.unwrap_err();
    assert_eq!(refused.code, crate::errors::FLUSH_UNSETTLED);
    assert_eq!(cell.incidents.count(crate::incidents::ERASE_PARTS_STALLED_TOTAL), 0, "a write in flight is no failure");
    assert!(!fork.seat.phase.recovering());
    assert_eq!(fork.seat.phase.writer().unwrap().pipeline.in_flight(), 1);

    fork.writes().commit_one(authority, write).await.unwrap();
    fork.erasure_work().hold_family_closure().await.unwrap();
    assert!(resolution_of(&fork, CHILD, DATABASE, position).await.is_some());
    let rows = adapter_rows(&fork).await;
    assert!(rows.iter().any(|(id, _)| id == b"kept"), "the write in flight landed");
    assert!(!rows.iter().any(|(id, _)| id == b"own"));
}

/// Unrun. A guard of a fork whose basis lies before the fork's resolution of a family erase fails on the row that the
/// resolution ended: the resolution posts the row's change, as the issuer's erase does. The same guard holds where the
/// erase named none of the fork's rows, and a basis at the resolution holds again.
#[tokio::test(start_paused = true)]
async fn a_guard_sees_the_row_that_a_family_resolution_ended() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    for unit in [UNIT, b"unit/other".as_slice()] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let (mut root, root_epoch) = writer_with_history(&cell).await;
        let (mut fork, fork_epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
        let own = submission(&cell, &fork, 1, vec![], vec![put_unit(b"own", b"value", unit)]);
        let since = submit(&mut fork, fork_epoch, own).await.basis.position();
        end_idle_hold(&fork).await;
        let erase = submission(&cell, &root, 1, vec![], vec![erase_unit(UNIT)]);
        assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
        let position = newest_erase(&root, DATABASE).await;
        fork.erasure_work().hold_family_closure().await.unwrap();
        let resolved = resolution_of(&fork, CHILD, DATABASE, position).await.expect("holding the closure resolves the erase");

        let unchanged = |since| Guard::Unchanged { predicate: ids_between(b"a", b"z"), since };
        let guarded = submission(&cell, &fork, 2, vec![unchanged(since)], vec![put_value(b"zz", b"x")]);
        let answer = submit(&mut fork, fork_epoch, guarded).await;
        if unit == UNIT {
            assert!(matches!(answer.adapter,
                Some(Evidence::Unrecorded(Refusal::AssertFailed { guard: 0, .. }) | Evidence::Refused(Refusal::AssertFailed { guard: 0, .. }))),
                "the resolution ended the row after the basis: {answer:?}");
            let guarded = submission(&cell, &fork, 3, vec![unchanged(resolved)], vec![put_value(b"zz", b"x")]);
            let answer = submit(&mut fork, fork_epoch, guarded).await;
            assert!(matches!(answer.adapter, Some(Evidence::Applied { .. })), "nothing changed after the resolution: {answer:?}");
        } else {
            assert!(matches!(answer.adapter, Some(Evidence::Applied { .. })), "the erase named none of the fork's rows: {answer:?}");
        }
    }
}

/// A guard of a fork over a row that its parent erased fails at every basis until a record of the fork names the erase. The
/// writer makes that record behind the refused write, without a maintenance pass.
#[tokio::test(start_paused = true)]
async fn a_write_refused_over_an_erase_of_the_parent_has_the_fork_record_it() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, root_epoch) = writer_with_history(&cell).await;
    let inherited = submission(&cell, &root, 1, vec![], vec![put_unit(b"inherited", b"value", UNIT)]);
    assert!(matches!(submit(&mut root, root_epoch, inherited).await.adapter, Some(Evidence::Applied { .. })));
    let (fork, epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    end_idle_hold(&fork).await;
    let erase = submission(&cell, &root, 2, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    let position = newest_erase(&root, DATABASE).await;

    let write = submission(&cell, &fork, 3, vec![], vec![put_value(b"copy", b"x")]);
    let guarded = |retry: u8, since| adapter::Submit {
        retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([retry; 16]).unwrap(),
        guards: vec![Guard::Unchanged { predicate: ids_between(b"i", b"j"), since }], ..write.clone()
    };
    let fork = crate::WriterHandle::new(fork);
    let since = fork.applied_head().await.unwrap().cut().basis.position();
    let (refused, _) = fork.adapter_submit(epoch, PRINCIPAL, guarded(3, since), None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(!matches!(refused.adapter, Some(Evidence::Applied { .. })), "the guard read the row before the erase: {refused:?}");

    let head = fork.applied_head().await.unwrap();
    assert!(head.meta.erase_on_history(*DATABASE.as_bytes(), position).is_some(), "the fork orders the erase");
    let since = head.cut().basis.position();
    let (applied, _) = fork.adapter_submit(epoch, PRINCIPAL, guarded(4, since), None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(matches!(applied.adapter, Some(Evidence::Applied { .. })), "a plan made after the record commits: {applied:?}");
}

/// The memory that the writers of a node share is full, and nothing of this writer is in flight. A write and a flush wait for
/// it without end, and a shutdown still ends the writer.
#[tokio::test]
async fn a_writer_that_waits_for_room_hears_a_shutdown() {
    use crate::pipeline::test_support::gated::Gate;
    use std::time::Duration;

    for flushes in [false, true] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let gate = Gate::new();
        let writer = cell.logs.gated_writer(DATABASE, 1, std::num::NonZeroUsize::new(2).unwrap(), &gate).await.unwrap();
        let handle = std::sync::Arc::new(crate::WriterHandle::new(writer));
        handle.transact(put(1, 1, "before")).await.unwrap();

        gate.fill(true);
        let mut busy = gate.busy.subscribe();
        let waiting = tokio::spawn({
            let handle = std::sync::Arc::clone(&handle);
            async move {
                if flushes { handle.flush().await.map(drop) } else { handle.transact(put(2, 2, "waits")).await.map(drop) }
            }
        });
        tokio::time::timeout(Duration::from_secs(30), busy.changed()).await.expect("the append meets a full node").unwrap();
        for _ in 0..64 { tokio::task::yield_now().await; }
        assert!(!waiting.is_finished(), "a full node refuses nothing");

        tokio::time::timeout(Duration::from_secs(30), handle.shutdown()).await.expect("the writer hears the shutdown").unwrap();
        let refused = waiting.await.unwrap().unwrap_err();
        if !flushes {
            assert_eq!(refused.kind, Kind::Interrupted(rtdb_value::error::InterruptedKind::Withdrawn));
        }
    }
}

/// A family erase met by a full pipeline is resolved after the writes in flight, although writes keep arriving: the
/// writer takes no group behind them, and it resolves without the next flush. The writes in flight and the one that
/// waited outside are applied.
#[tokio::test(start_paused = true)]
async fn a_full_pipeline_drains_for_a_family_resolution() {
    use crate::pipeline::test_support::gated::Gate;
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, root_epoch) = writer_with_history(&cell).await;
    fork_database(&cell, &mut root, CHILD, ForkFrom::Head).await;
    let gate = Gate::new();
    let mut fork = cell.logs.gated_writer(CHILD, 1, std::num::NonZeroUsize::new(2).unwrap(), &gate).await.unwrap();
    let fork_epoch = fork.writes().adapter_writer().await.unwrap().epoch;
    assert!(!put_refused(&cell, &mut fork, fork_epoch, 1, b"own", UNIT).await);
    end_idle_hold(&fork).await;

    gate.arm();
    let mut sent = gate.sent.subscribe();
    let handle = std::sync::Arc::new(crate::WriterHandle::new(fork));
    let write = |key: u8| {
        let handle = std::sync::Arc::clone(&handle);
        tokio::spawn(async move { handle.transact(put(key, i64::from(key), "steady")).await })
    };
    // A write that ends before the gate holds it would leave nothing to wait for.
    let mut first = write(11);
    tokio::select! {
        reached = sent.wait_for(|count| *count == 1) => { reached.unwrap(); }
        ended = &mut first => panic!("the first write ended unsent: {ended:?}"),
    }
    let mut second = write(12);
    tokio::select! {
        reached = sent.wait_for(|count| *count == 2) => { reached.unwrap(); }
        ended = &mut second => panic!("the second write ended unsent: {ended:?}"),
    }

    let erase = submission(&cell, &root, 1, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    let position = newest_erase(&root, DATABASE).await;
    let met = write(13).await.unwrap().unwrap_err();
    assert_eq!(met.code, crate::errors::FLUSH_UNSETTLED);

    let waiting = write(14);
    for _ in 0..64 { tokio::task::yield_now().await; }
    assert!(!waiting.is_finished(), "the writer takes no group while the resolution waits");
    assert_eq!(*sent.borrow(), 2, "nothing is sent behind the writes in flight");
    assert_eq!(resolution_of(&root, CHILD, DATABASE, position).await, None);

    gate.open();
    let landed = [first.await.unwrap().unwrap(), second.await.unwrap().unwrap()].map(|receipt| receipt.basis.position());
    let after = waiting.await.unwrap().unwrap().basis.position();
    let resolved = resolution_of(&root, CHILD, DATABASE, position).await.expect("the drained writer resolves the erase");
    assert!(landed[0] < landed[1] && landed[1] < resolved && resolved < after);
}

#[tokio::test(start_paused = true)]
async fn family_erasure_is_resolved_and_masked_in_flush_files() {
    use rtdb_fold_persisted::persisted::{ReadKey, history::ForkFrom, read_with_limit};
    use rtdb_format::event::StoredOperation;

    for cut_already_open in [false, true] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let (mut root, root_epoch) = writer_with_history(&cell).await;
        let (mut member, member_epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
        assert!(!put_refused(&cell, &mut member, member_epoch, 1, b"own", UNIT).await);
        assert!(!put_refused(&cell, &mut member, member_epoch, 2, b"kept", b"unit/other").await);

        let authority = member.authority().unwrap();
        let uploaded = if cut_already_open {
            let upload = member.flush_writer().begin_cut(authority, super::super::flush::Trigger::Park).await.unwrap().unwrap();
            Some(upload.upload().await.unwrap())
        } else {
            None
        };
        end_idle_hold(&member).await;
        let erase = submission(&cell, &root, 1, vec![], vec![erase_unit(UNIT)]);
        assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
        let position = newest_erase(&root, DATABASE).await;
        assert_eq!(resolution_of(&member, CHILD, DATABASE, position).await, None);

        if let Some(uploaded) = uploaded {
            member.flush_writer().finish_cut(authority, uploaded).await.unwrap().unwrap();
        } else {
            member.flush_writer().park().await.unwrap();
        }
        assert!(resolution_of(&member, CHILD, DATABASE, position).await.is_some());

        let table = adapter_table().table_ref();
        let head = member.state().transactions.head().without_masks();
        assert!(!head.live().oldest_rows().contains_key(&table));
        let range = ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() };
        let read = read_with_limit(&head, &member.buffers, &[range].into_iter().collect(), head.cut(), 16 << 20).await.unwrap();
        let rows = read.range(&table, &[], &[]).unwrap();
        let owns_put = |key| rows.iter().filter(|(stored, _)| *stored == key)
            .flat_map(|(_, versions)| versions)
            .any(|event| matches!(&event.operation, StoredOperation::Put(_)));
        assert!(!owns_put(adapter_key(b"own")));
        assert!(owns_put(adapter_key(b"kept")));
    }
}

/// R5c: a fork taken later from a cut of a member before the root's erase inherits the member's own row carrying the
/// unit; the member's resolution masks it there, and the later fork resolves its own history in turn.
#[tokio::test(start_paused = true)]
async fn a_later_fork_from_an_earlier_cut_masks_the_row_its_parent_wrote_and_resolves_its_own() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, root_epoch) = writer_with_history(&cell).await;
    let (mut member, member_epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    assert!(!put_refused(&cell, &mut member, member_epoch, 1, b"inherited", UNIT).await);
    let cut = member.head().cut().system_time;

    end_idle_hold(&member).await;
    let erase = submission(&cell, &root, 1, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    let position = newest_erase(&root, DATABASE).await;
    member.erasure_work().hold_family_closure().await.unwrap();
    let (mut later, later_epoch) = forked_writer(&cell, &mut member, OTHER, ForkFrom::AsOf(cut)).await;
    later.erasure_work().hold_family_closure().await.unwrap();
    assert!(!adapter_rows(&later).await.iter().any(|(id, _)| id == b"inherited"), "the parent's resolution masks the inherited row");
    assert!(resolution_of(&later, OTHER, DATABASE, position).await.is_some(), "the later fork resolves its own history");
    assert!(put_refused(&cell, &mut later, later_epoch, 3, b"late", UNIT).await);
    assert!(!put_refused(&cell, &mut later, later_epoch, 2, b"free", b"unit/other").await);
}

/// R5c: a restore of the root to a cut before its erase keeps the versions the erase named masked in the restored
/// incarnation, and an unrelated unit's row stays.
#[tokio::test]
async fn a_restore_chain_incarnation_keeps_the_erased_versions_masked() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, epoch) = writer_with_history(&cell).await;
    let rows = submission(&cell, &root, 1, vec![], vec![put_unit(b"gone", b"value", UNIT), put_unit(b"kept", b"value", b"unit/other")]);
    let earlier = submit(&mut root, epoch, rows).await;
    let erase = submission(&cell, &root, 2, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));

    root.forks().restore_to(earlier.system_time).await.unwrap();
    root.erasure_work().hold_family_closure().await.unwrap();
    let rows = adapter_rows(&root).await;
    assert!(!rows.iter().any(|(id, _)| id == b"gone"), "the restored incarnation reads the erased version as erased");
    assert!(rows.iter().any(|(id, _)| id == b"kept"));
    assert!(put_refused(&cell, &mut root, epoch, 3, b"late", UNIT).await);
}

/// R5c: a member parked when the root erases resolves the erase when it wakes, before it decides any write, and its
/// own row carrying the unit reads as erased from then on.
#[tokio::test]
async fn a_parked_member_resolves_the_family_erase_when_it_wakes() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, root_epoch) = writer_with_history(&cell).await;
    let (mut fork, fork_epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    assert!(!put_refused(&cell, &mut fork, fork_epoch, 1, b"own", UNIT).await);
    let parked = fork.seat_lifecycle().park_cold().await.unwrap();
    fork.seat_lifecycle().seal_parked(parked).await.unwrap();
    drop(fork);

    let erase = submission(&cell, &root, 1, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    let position = newest_erase(&root, DATABASE).await;
    assert_eq!(resolution_of(&root, CHILD, DATABASE, position).await, None, "a parked member resolves nothing");

    let mut woken = cell.writer(CHILD, 2).await;
    let epoch = woken.writes().adapter_writer().await.unwrap().epoch;
    assert!(!put_refused(&cell, &mut woken, epoch, 2, b"free", b"unit/other").await);
    assert!(resolution_of(&woken, CHILD, DATABASE, position).await.is_some(), "the woken member resolved before it decided");
    assert!(!adapter_rows(&woken).await.iter().any(|(id, _)| id == b"own"));
}

#[tokio::test]
async fn a_legal_hold_captures_a_parked_forks_own_version_before_masking_it() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, epoch) = writer_with_history(&cell).await;
    let (mut child, child_epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    assert!(!put_refused(&cell, &mut child, child_epoch, 1, b"child-only", UNIT).await);
    let parked = child.seat_lifecycle().park_cold().await.unwrap();
    child.seat_lifecycle().seal_parked(parked).await.unwrap();
    drop(child);

    let erase = submission(&cell, &root, 1, vec![], vec![hold_unit_erase()]);
    let applied = submit(&mut root, epoch, erase.clone()).await;
    assert!(matches!(applied.adapter, Some(Evidence::Applied { .. })), "{applied:?}");
    let child = cell.writer_with_grant(CHILD, 2, crate::SeatGrant::default()).await;
    assert!(!adapter_rows(&child).await.iter().any(|(id, _)| id == b"child-only"));
    let replayed = submit(&mut root, epoch, erase).await;
    assert!(replayed.replayed);
    assert_eq!(applied.basis, replayed.basis);
    assert_eq!(applied.adapter, replayed.adapter);

    assert_eq!(legal_hold_sources(&root).await, [Value::Binary(b"child-only".to_vec())]);
}

#[tokio::test(start_paused = true)]
async fn a_legal_hold_captures_an_awake_members_settled_prefix() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, epoch) = writer_with_history(&cell).await;
    let (mut child, child_epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    assert!(!put_refused(&cell, &mut child, child_epoch, 1, b"child-only", UNIT).await);
    let lease = child.seat.phase.writer().unwrap().hold_gate.as_ref().unwrap().clone();
    let erase = submission(&cell, &root, 1, vec![], vec![hold_unit_erase()]);
    let end_idle = async {
        tokio::time::sleep_until(tokio::time::Instant::from_std(lease.idle_deadline().await.unwrap().into_std())).await;
        lease.end_idle().await.unwrap();
    };
    let (receipt, ()) = bijection_effects::join2(submit(&mut root, epoch, erase), end_idle).await;
    assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })));
    assert_eq!(legal_hold_sources(&root).await, [Value::Binary(b"child-only".to_vec())]);
}

#[tokio::test(start_paused = true)]
async fn a_legal_hold_waits_for_an_unresolved_descendant_lease_then_fails_closed() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;
    use rtdb_value::error::{BusyKind, Kind};
    use rtdb_lineage::{lineage::hold_fence::HoldLease, lineage::hold_fence::HoldLeaseState};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, epoch) = writer_with_history(&cell).await;
    let (mut child, child_epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    assert!(!put_refused(&cell, &mut child, child_epoch, 1, b"child-only", UNIT).await);
    let (mut lease, tag) = HoldLease::read(&cell.store, DATABASE, CHILD).await.unwrap().unwrap();
    let head = child.state().head;
    lease.state = HoldLeaseState::Open { fence_seen: 0, sent_through: rtdb_value::coord::Lsn(head.0 + 1) };
    let tag = lease.write(&cell.store, DATABASE, CHILD, Some(&tag)).await.unwrap().unwrap();

    let erase = submission(&cell, &root, 1, vec![], vec![hold_unit_erase()]);
    let refused = root.writes().adapter_submit(epoch, PRINCIPAL, erase.clone(), rtdb_value::labels::DecisionVisibility::unrestricted()).await.unwrap_err();
    assert_eq!(refused.kind, Kind::Busy(BusyKind::ErasureFenced));
    assert!(rtdb_erase_ledger::erase_ledger::listed(root.store.as_ref(), &root.options.domain, DATABASE).await.unwrap().is_empty());
    assert!(adapter_rows(&child).await.iter().any(|(id, _)| id == b"child-only"));
    lease.state = HoldLeaseState::Ended { last: rtdb_value::coord::Lsn(head.0) };
    assert!(lease.write(&cell.store, DATABASE, CHILD, Some(&tag)).await.unwrap().is_some());
    assert!(matches!(submit(&mut root, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    assert_eq!(legal_hold_sources(&root).await, [Value::Binary(b"child-only".to_vec())]);
}

/// §2.10-H.19 G6 (unrun; GUESSED fixture: an `Open` lease of the child's own epoch stands for a crashed writer, and the
/// test pool seats no successor): a stalled lease is never settled by age; past `HOLD_ARM_WAIT` the eraser asks the
/// child's pool for a takeover, and past one takeover the erase is refused retryably, `TakeoverBlocked`.
#[tokio::test(start_paused = true)]
async fn a_stalled_descendant_lease_asks_for_a_takeover_and_never_settles_by_age() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;
    use rtdb_value::error::{BusyKind, Kind};
    use rtdb_lineage::{lineage::hold_fence::HoldLease, lineage::hold_fence::HoldLeaseState};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, epoch) = writer_with_history(&cell).await;
    let dues = std::sync::Arc::new(super::DueItems::default());
    root.options.due_reporter = Some(dues.clone());
    let (mut child, child_epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    assert!(!put_refused(&cell, &mut child, child_epoch, 1, b"child-only", UNIT).await);
    let (mut lease, tag) = HoldLease::read(&cell.store, DATABASE, CHILD).await.unwrap().unwrap();
    lease.state = HoldLeaseState::Open { fence_seen: 0, sent_through: rtdb_value::coord::Lsn(child.state().head.0 + 1) };
    lease.write(&cell.store, DATABASE, CHILD, Some(&tag)).await.unwrap().unwrap();

    let erase = submission(&cell, &root, 1, vec![], vec![hold_unit_erase()]);
    let refused = root.writes().adapter_submit(epoch, PRINCIPAL, erase, rtdb_value::labels::DecisionVisibility::unrestricted()).await.unwrap_err();
    assert_eq!(refused.kind, Kind::Busy(BusyKind::ErasureFenced));
    assert!(refused.message.as_deref().unwrap_or_default().contains("TakeoverBlocked"));
    assert!(dues.report_of(CHILD).is_some(), "the eraser asked the child's pool for a successor seat");
    assert!(adapter_rows(&child).await.iter().any(|(id, _)| id == b"child-only"));
}

async fn append_after_root_unit_erase(written: &[u8], with_hold: bool) -> (Result<Vec<Receipt>>, Vec<Value>) {
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, epoch) = writer_with_history(&cell).await;
    let (mut child, _) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    assert!(!put_refused(&cell, &mut root, epoch, 1, b"before", UNIT).await);
    let put = GuardedWrite::adapter(
        PRINCIPAL, submission(&cell, &child, 1, vec![], vec![put_unit(b"late", b"value", written)]),
    );
    let claims = rtdb_unit_store::crypt::tokens::verify_claims_in(
        CHILD, child.tokens.as_ref(), std::iter::empty(), None,
    ).await;
    let crate::pipeline::writer::Planned::Append(write) =
        child.writes().decide_one(&put, TransactionOrder::Local, &claims, None, rtdb_tx::adapter::FreshPremises::NONE).await.unwrap()
    else { panic!("the child plans its append before the erase"); };

    let mut erase = hold_unit_erase();
    if let adapter::Mutation::Erase(erase) = &mut erase && !with_hold {
        erase.hold = None;
    }
    let erase = submission(&cell, &root, 2, vec![], vec![erase]);
    assert!(matches!(submit(&mut root, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    let writer = child.authority().unwrap();
    let outcome = child.writes().commit_group(writer, vec![write]).await.map(|published| published.receipts());
    if outcome.is_ok() {
        assert!(adapter_rows(&child).await.iter().any(|(id, _)| id == b"late"));
    }
    let sources = if with_hold { legal_hold_sources(&root).await } else { Vec::new() };
    (outcome, sources)
}

#[tokio::test]
async fn a_descendant_append_cannot_reuse_a_decision_from_before_a_completed_hold() {
    let (outcome, sources) = append_after_root_unit_erase(UNIT, true).await;
    assert_eq!(outcome.unwrap_err().code, rtdb_fold_persisted::errors::UNIT_ERASED_SINCE_DECISION);
    assert_eq!(sources, [Value::Binary(b"before".to_vec())]);
}

#[tokio::test]
async fn a_descendant_append_checks_only_its_units_after_an_ordinary_root_erase() {
    let (outcome, _) = append_after_root_unit_erase(UNIT, false).await;
    assert_eq!(outcome.unwrap_err().code, rtdb_fold_persisted::errors::UNIT_ERASED_SINCE_DECISION);
    let (outcome, _) = append_after_root_unit_erase(b"unit/unrelated", false).await;
    assert!(matches!(outcome.unwrap().as_slice(), [Receipt { adapter: Some(Evidence::Applied { .. }), .. }]));
}

#[tokio::test]
async fn a_legal_hold_captures_a_retained_version_after_its_table_is_dropped() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, epoch) = writer_with_history(&cell).await;
    assert!(!put_refused(&cell, &mut root, epoch, 1, b"old-generation", UNIT).await);
    let drop = submission(&cell, &root, 2, vec![], vec![adapter::Mutation::DropTable {
        table: adapter_table(), permit: [7; 32],
    }]);
    assert!(matches!(submit(&mut root, epoch, drop).await.adapter, Some(Evidence::Applied { .. })));
    let erase = submission(&cell, &root, 3, vec![], vec![hold_unit_erase()]);
    assert!(matches!(submit(&mut root, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    assert_eq!(legal_hold_sources(&root).await, [Value::Binary(b"old-generation".to_vec())]);
    let position = newest_erase(&root, DATABASE).await;
    assert_eq!(named_versions(&root, DATABASE, position).await.len(), 1, "the hold copies the version once, and the erase names it");
}

/// The stored versions that carry `unit` in the adapter table, its unit postings or the untyped docs table, read from every page of the files that
/// `writer`'s catalog names, each as it is stored and as its patches leave it. A punctured page opens for nobody.
async fn stored_with_unit(cell: &Cell, writer: &WriterCore, unit: &[u8]) -> usize {
    stored_in(cell, writer, &[adapter_table().table_ref(), rtdb_typed::seek::Index::Units.of(&adapter_table())], unit).await
}

/// [`stored_with_unit`] over `tables`.
async fn stored_in(cell: &Cell, writer: &WriterCore, tables: &[TableRef], unit: &[u8]) -> usize {
    use rtdb_fold_persisted::persisted::held_versions_of;

    let digests = [rtdb_value::unit_digest::UnitDigest::of(unit).0];
    let options = cell.passes.options();
    let head = writer.head();
    let followed = head.catalog().clone();
    let stored = followed.with_successors(Arc::new(rtdb_catalog::NoSuccessors));
    let mut found = 0;
    for table in tables {
        let Some(slug) = followed.table_catalog().entry(table).map(|entry| entry.slug.clone()) else { continue };
        for tries in [followed.erasure_tries(table).await.unwrap(), stored.erasure_tries(table).await.unwrap()] {
            for file in tries.files() {
                let trie = rtdb_catalog::CatalogTrie::published(&file.descriptor).unwrap();
                let buffers = cell.passes.unshared_buffers(options.buffer_bytes);
                let versions = held_versions_of(&buffers, &options.memory, &slug, &trie, table, &digests, None).await.unwrap().versions;
                found += versions.values().map(|marks| marks.len()).sum::<usize>();
            }
        }
    }
    found
}

/// The versions of the adapter table that the erase entry of `database` at `position` names.
/// Runs the compactions that the root offers until none is left, except each that would read a file that is `spared`.
async fn compact_except(cell: &Cell, writer: &mut WriterCore, spared: impl Fn(&rtdb_fold_persisted::catalog::CatalogFile) -> bool) {
    use rtdb_maintenance::jobs::{JobBuilder, JobReply};

    let cancellation = tokio_util::sync::CancellationToken::new();
    for _ in 0..8 {
        let tries = writer.head().catalog().tries(&adapter_table().table_ref()).await.unwrap();
        let spared: BTreeSet<_> = tries.files().iter().filter(|file| spared(file)).map(|file| file.meta.object.name).collect();
        let mut landed = false;
        let root = writer.flush_read().job_root().unwrap();
        for request in cell.jobs.compaction_requests(Uuid::from_bytes(writer.database_id()), root).await.unwrap() {
            let Some(built) = cell.jobs.build(&request, &cancellation).await.unwrap() else { continue };
            if built.publication().inputs.iter().any(|input| spared.contains(input)) { continue; }
            // The root can still offer a job whose files an earlier round replaced.
            landed |= writer.flush_writer().accept_job(&request, JobReply::Built(built)).await.unwrap() == Some(rtdb_catalog::Decision::Applied);
        }
        if !landed { return; }
    }
    panic!("compaction did not run out");
}

/// Erases `UNIT` where a section still names `version` and no stored row does. The audit finds the key by itself before the
/// purge, and the purge takes it.
async fn purges_the_key_of_a_row_that_is_gone(cell: &Cell, root: &mut WriterCore, epoch: u64, retry: u8, version: u64) {
    assert_eq!(stored_with_unit(cell, root, UNIT).await, 0, "a merge left the row out");
    assert!(versions_named_by_sections(cell, root).await.contains(&version), "the retraction stayed beside the other file");
    let erase = submission(cell, root, retry, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(root, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    root.forks().retained_root(None).await.unwrap();

    let position = newest_erase(root, DATABASE).await;
    let audits = rtdb_erasure::ErasureAudit::over(&cell.passes).audit_erasures(DATABASE).await.unwrap();
    assert!(audits[&position].index_sections > 0, "{:?}", audits[&position]);
    purge_newest(cell, root).await;
    assert!(!versions_named_by_sections(cell, root).await.contains(&version), "the retraction's key holds the erased value");
}

fn indexed_by_value() -> rtdb_typed::model::TableDef {
    use rtdb_typed::model::{IndexDef, IndexKind};

    let mut definition = adapter_definition();
    definition.indexes.push(IndexDef { name: "by_value".into(), kind: IndexKind::Ordered { columns: vec!["value".into()] } });
    definition
}

/// Unrun. A merge that does not read the file with the retraction of an undone version keeps the version, whatever the
/// horizon. The purge takes both.
#[tokio::test]
async fn a_merge_that_leaves_a_retraction_unread_keeps_the_undone_version_and_a_purge_takes_both() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut root = cell.writer(DATABASE, 1).await;
    let epoch = root.writes().adapter_writer().await.unwrap().epoch;
    cell.at(1_000_000);
    let kept = submission(&cell, &root, 1, vec![], vec![adapter::Mutation::Define(indexed_by_value()), put_value(b"kept", b"value")]);
    let kept = submit(&mut root, epoch, kept).await;
    let undone = submission(&cell, &root, 2, vec![], vec![put_unit(b"undone", b"secret", UNIT)]);
    let undone = submit(&mut root, epoch, undone).await.basis.position();
    root.flush_writer().flush().await.unwrap().unwrap();
    compact_except(&cell, &mut root, |_| false).await;
    let ended = submission(&cell, &root, 3, vec![], vec![delete(b"undone")]);
    assert!(matches!(submit(&mut root, epoch, ended).await.adapter, Some(Evidence::Applied { .. })));
    root.flush_writer().flush().await.unwrap().unwrap();
    root.forks().restore_to(kept.system_time).await.unwrap();
    root.set_history_window(Duration::from_micros(1)).await.unwrap();

    for (key, at) in [(31, 11_000_000), (32, 12_000_000), (33, 13_000_000), (34, 14_000_000)] {
        cell.at(at);
        publish_root(&mut root, key).await;
        compact_except(&cell, &mut root, |file| file.first.0 > undone).await;
    }
    collect_all(&cell).await;
    assert!(stored_with_unit(&cell, &root, UNIT).await > 0, "the retraction lies in a file that no merge read");
    assert!(versions_named_by_sections(&cell, &root).await.contains(&undone));

    let erase = submission(&cell, &root, 4, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    root.forks().retained_root(None).await.unwrap();
    purge_newest(&cell, &root).await;
    assert_eq!(stored_with_unit(&cell, &root, UNIT).await, 0);
    assert!(!versions_named_by_sections(&cell, &root).await.contains(&undone), "a key holds the erased value");
    assert!(versions_named_by_sections(&cell, &root).await.contains(&kept.basis.position()), "the entry of a row that stands is kept");
}

/// Unrun. A fork at a valid time inherits a row that starts after it, and in another file the retraction of that row. A merge
/// of the fork can leave the row out before the erase and keep the retraction. The erase at the root takes both from the fork.
#[tokio::test(start_paused = true)]
async fn an_erase_takes_the_row_and_the_retraction_that_a_fork_at_a_valid_time_leaves_out() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    // The rows start after every commit here, so the delete reaches the whole of its row.
    const SECOND: i64 = 1_000_000;
    for merged in [false, true] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut root = cell.writer(DATABASE, 1).await;
        let epoch = root.writes().adapter_writer().await.unwrap().epoch;
        let mut definition = indexed_by_value();
        definition.valid_mode = (true).into();
        let slice = |id: &[u8], from, units: &[&[u8]]| {
            let adapter::Mutation::Put { table, mut row } = adapter_put(id, b"secret", units) else { unreachable!() };
            row.valid_from = Some(adapter::Instant::At(from));
            row.valid_to = Some(adapter::Instant::At(500 * SECOND));
            adapter::Mutation::Put { table, row }
        };
        let written = submission(&cell, &root, 1, vec![], vec![
            adapter::Mutation::Define(definition), slice(b"early", 100 * SECOND, &[]), slice(b"late", 300 * SECOND, &[UNIT]),
        ]);
        let written = submit(&mut root, epoch, written).await;
        assert!(matches!(written.adapter, Some(Evidence::Applied { .. })), "{written:?}");
        root.flush_writer().flush().await.unwrap().unwrap();
        compact_except(&cell, &mut root, |_| false).await;
        let ended = submission(&cell, &root, 2, vec![], vec![delete(b"late")]);
        let ended = submit(&mut root, epoch, ended).await;
        assert!(matches!(ended.adapter, Some(Evidence::Applied { .. })), "{ended:?}");
        root.forks().retained_root(None).await.unwrap();

        let from = ForkFrom::Bitemporal { system_time: None, position: None, valid_time: Timestamp(200 * SECOND) };
        let (mut fork, _) = forked_writer(&cell, &mut root, CHILD, from).await;
        fork.forks().retained_root(None).await.unwrap();
        if merged {
            let retraction = ended.basis.position();
            compact_except(&cell, &mut fork, |file| file.first.0 >= retraction).await;
            assert_eq!(stored_with_unit(&cell, &fork, UNIT).await, 0, "the merge left the row out");
        }
        assert!(entries_starting_at(&cell, &fork, 300 * SECOND).await > 0, "the fork inherits an entry past its valid time");

        end_idle_hold(&fork).await;
        let erase = submission(&cell, &root, 3, vec![], vec![erase_unit(UNIT)]);
        assert!(matches!(submit(&mut root, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
        root.forks().retained_root(None).await.unwrap();
        fork.erasure_work().hold_family_closure().await.unwrap();
        fork.forks().retained_root(None).await.unwrap();
        purge_newest(&cell, &root).await;
        for (writer, database) in [(&root, "root"), (&fork, "fork")] {
            assert_eq!(stored_with_unit(&cell, writer, UNIT).await, 0, "{database}, merged: {merged}");
            assert_eq!(entries_starting_at(&cell, writer, 300 * SECOND).await, 0, "{database}, merged: {merged}: a key holds the erased value");
        }
        assert!(entries_starting_at(&cell, &root, 100 * SECOND).await > 0, "the entry of the other row of the commit is kept");
    }
}

/// How many entries of the sections of the adapter table have a valid slice that begins at `from`.
async fn entries_starting_at(cell: &Cell, writer: &WriterCore, from: i64) -> usize {
    section_entries(cell, writer).await.iter()
        .filter(|entry| entry.temporal_bounds().is_some_and(|(slice, _)| slice.from == from)).count()
}

/// Unrun. The row lies in a hot file and the event that ended it in an archived run when the table is dropped. The hot file
/// is rewritten without the row, and no merge rewrites the archived run.
#[tokio::test]
async fn a_purge_takes_the_retraction_of_a_dropped_table_s_row_out_of_an_archived_run() {
    use rtdb_maintenance::jobs::{JobBuilder, JobKind};

    const DAY: i64 = 86_400_000_000;
    let table = adapter_table().table_ref();
    for defined_again in [false, true] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut root = cell.writer(DATABASE, 1).await;
        root.set_history_window(Duration::from_secs(90 * 86_400)).await.unwrap();
        let epoch = root.writes().adapter_writer().await.unwrap().epoch;
        cell.at(10 * DAY);
        let first = submission(&cell, &root, 1, vec![], vec![adapter::Mutation::Define(indexed_by_value()), put_unit(b"row", b"secret", UNIT)]);
        let first = submit(&mut root, epoch, first).await.basis.position();
        for (retry, day, value) in [(2, 11, b"next"), (3, 25, b"last")] {
            cell.at(day * DAY);
            let put = submission(&cell, &root, retry, vec![], vec![put_value(b"row", value)]);
            assert!(matches!(submit(&mut root, epoch, put).await.adapter, Some(Evidence::Applied { .. })));
        }
        root.flush_writer().flush().await.unwrap().unwrap();
        cell.at(60 * DAY);
        let fresh = submission(&cell, &root, 4, vec![], vec![put_value(b"other", b"fresh")]);
        assert!(matches!(submit(&mut root, epoch, fresh).await.adapter, Some(Evidence::Applied { .. })));
        cell.at(60 * DAY + 120_000_000);
        root.flush_writer().flush().await.unwrap().unwrap();

        // The run with the row stays warm, so the archive takes the run with the next version alone.
        let unit = rtdb_value::unit_digest::UnitDigest::of(UNIT);
        compact_except(&cell, &mut root, |file| file.meta.level > 0 && file.descriptor.may_contain_units([unit]).unwrap()).await;
        let request = cell.jobs.cold_offload_requests(DATABASE, root.flush_read().job_root().unwrap()).await.unwrap().into_iter()
            .find(|request| matches!(&request.job, JobKind::ColdOffload { table: offered } if *offered == table)).unwrap();
        let reply = cell.jobs.build_reply(&request, &tokio_util::sync::CancellationToken::new()).await.unwrap();
        assert_eq!(root.flush_writer().accept_job(&request, reply).await.unwrap(), Some(rtdb_catalog::Decision::Applied));
        assert!(stored_with_unit(&cell, &root, UNIT).await > 0, "the row itself is not archived");

        root.set_history_window(Duration::from_micros(1)).await.unwrap();
        cell.at(61 * DAY);
        let drop = submission(&cell, &root, 5, vec![], vec![drop_adapter_table()]);
        assert!(matches!(submit(&mut root, epoch, drop).await.adapter, Some(Evidence::Applied { .. })));
        if defined_again {
            let define = submission(&cell, &root, 6, vec![], vec![adapter::Mutation::Define(indexed_by_value()), put_value(b"row", b"later")]);
            assert!(matches!(submit(&mut root, epoch, define).await.adapter, Some(Evidence::Applied { .. })));
        }
        for (key, seconds) in [(31, 10), (32, 20), (33, 30), (34, 40)] {
            cell.at(61 * DAY + seconds * 1_000_000);
            publish_root(&mut root, key).await;
            compact_except(&cell, &mut root, |_| false).await;
        }
        collect_all(&cell).await;
        purges_the_key_of_a_row_that_is_gone(&cell, &mut root, epoch, 7, first).await;
        if defined_again { assert_eq!(adapter_rows(&root).await, [(b"row".to_vec(), b"later".to_vec())]); }
    }
}

/// Unrun. A fork still shows both versions that a restore undid at the root, so their rows say whose they are: the entry of
/// the erased unit goes and that of the other unit stays.
#[tokio::test(start_paused = true)]
async fn a_purge_keeps_the_entry_of_another_unit_while_a_retained_root_shows_it() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut root = cell.writer(DATABASE, 1).await;
    let epoch = root.writes().adapter_writer().await.unwrap().epoch;
    let kept = submission(&cell, &root, 1, vec![], vec![adapter::Mutation::Define(indexed_by_value()), put_value(b"kept", b"value")]);
    let kept = submit(&mut root, epoch, kept).await;
    let erased = submission(&cell, &root, 2, vec![], vec![put_unit(b"erased", b"secret", UNIT)]);
    let erased = submit(&mut root, epoch, erased).await.basis.position();
    let other = submission(&cell, &root, 3, vec![], vec![put_unit(b"other", b"shown", OTHER_UNIT)]);
    let other = submit(&mut root, epoch, other).await.basis.position();
    let (mut fork, _) = forked_writer(&cell, &mut root, CHILD, rtdb_fold_persisted::persisted::history::ForkFrom::Head).await;
    fork.forks().retained_root(None).await.unwrap();
    end_idle_hold(&fork).await;
    let ended = submission(&cell, &root, 4, vec![], vec![delete(b"erased"), delete(b"other")]);
    assert!(matches!(submit(&mut root, epoch, ended).await.adapter, Some(Evidence::Applied { .. })));
    root.forks().retained_root(None).await.unwrap();
    root.forks().restore_to(kept.system_time).await.unwrap();

    let erase = submission(&cell, &root, 5, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    root.forks().retained_root(None).await.unwrap();
    fork.erasure_work().hold_family_closure().await.unwrap();
    fork.forks().retained_root(None).await.unwrap();
    purge_newest(&cell, &root).await;
    let named = versions_named_by_sections(&cell, &root).await;
    assert!(!named.contains(&erased) && named.contains(&other), "{named:?}");
}

async fn named_versions(writer: &WriterCore, database: Uuid, position: u64) -> Vec<u64> {
    let (_, subjects) = rtdb_erase_ledger::erase_ledger::subjects(writer.store.as_ref(), &writer.options.domain, database, position).await.unwrap();
    subjects.versions_of(&adapter_table().table_ref()).into_iter().flat_map(|rows| rows.values()).flatten().map(|mark| mark.version).collect()
}

/// One erase pass of the root's newest erase, which must report the data gone.
async fn purge_newest(cell: &Cell, root: &WriterCore) {
    let position = newest_erase(root, DATABASE).await;
    let outcomes = rtdb_erasure::Collector::over(&cell.passes, cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    let audit = outcomes[&position].audit.as_ref().expect("the pass reached the root");
    assert!(!audit.failed() && !audit.unfinished, "{audit:?}");
}

fn drop_adapter_table() -> adapter::Mutation { adapter::Mutation::DropTable { table: adapter_table(), permit: [7; 32] } }

#[tokio::test]
async fn a_visibility_that_the_catalog_refuses_is_a_typed_refusal_and_a_deletion_before_a_drop_is_no_row() {
    use rtdb_value::labels::Visibility;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let governed = |column: &str| adapter::Mutation::DefineGoverned {
        def: adapter_definition(), visibility: Visibility { column: column.into() },
    };
    let place = rtdb_typed::model::PLACE;
    let refused = |mutation| Some(Evidence::Unrecorded(Refusal::IncompatibleDefinition { mutation, table: adapter_table() }));
    let steps = [
        (vec![put_value(b"k", b"one"), governed(place)], refused(1)),
        (vec![put_value(b"k", b"one")], None),
        (vec![governed(place)], refused(0)),
        (vec![delete(b"k")], None),
        (vec![governed(place)], refused(0)),
        (vec![drop_adapter_table()], None),
        (vec![governed(place), put_value(b"k", b"two")], None),
        (vec![delete(b"k"), governed("value")], refused(1)),
        (vec![drop_adapter_table()], None),
        (vec![governed("value")], refused(0)),
    ];
    for (retry, (ops, expected)) in (1..).zip(steps) {
        let write = submission(&cell, &writer, retry, vec![], ops);
        let receipt = submit(&mut writer, epoch, write).await;
        match expected {
            None => assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "{retry}: {receipt:?}"),
            expected => assert_eq!(receipt.adapter, expected, "{retry}"),
        }
    }
}

/// Nothing takes a table out of the catalog, so a loss is noticed also where the only table that the erase reached was dropped
/// after it, or dropped and defined again.
#[tokio::test]
async fn a_dropped_table_still_names_its_erase_when_the_ledger_is_lost() {
    use super::erasure::{lose_ledger, silent_erase_of};

    for defined_again in [false, true] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let (mut root, epoch) = writer_with_history(&cell).await;
        // The next root drops sketches, so it owes a pass, and no due item is armed here. A pass needs a covered root.
        root.forks().retained_root(None).await.unwrap();
        let mut steps = vec![put_unit(b"row", b"erase", UNIT), erase_unit(UNIT), drop_adapter_table()];
        if defined_again { steps.push(define()); }
        for (retry, step) in (1..).zip(steps) {
            let step = submission(&cell, &root, retry, vec![], vec![step]);
            assert!(matches!(submit(&mut root, epoch, step).await.adapter, Some(Evidence::Applied { .. })), "{retry}");
        }
        root.forks().retained_root(None).await.unwrap();
        let position = newest_erase(&root, DATABASE).await;
        drop(root);
        lose_ledger(&cell, DATABASE).await;
        cell.writer(DATABASE, 2).await;
        assert_eq!(silent_erase_of(&cell, DATABASE).await, Some(position), "defined again: {defined_again}");
    }
}

/// Unrun. A drop hides the rows of its table and deletes none of them, also where the table is defined again. An erase by
/// unit names them, and the purge leaves no stored copy, although a pin still holds an instant of the old generation.
#[tokio::test]
async fn an_erase_names_and_purges_the_rows_of_a_dropped_table_and_of_an_earlier_generation() {
    for defined_again in [false, true] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let (mut root, epoch) = writer_with_history(&cell).await;
        let old = submission(&cell, &root, 1, vec![], vec![put_unit(b"old", b"erase", UNIT)]);
        let old = submit(&mut root, epoch, old).await;
        root.forks().retained_root(None).await.unwrap();
        let before = root.head().cut().system_time;
        root.forks().pin_time("audit", before, Timestamp(before.0 + 3_600_000_000)).await.unwrap();
        cell.reach(before.0 + 1_000);
        let drop = submission(&cell, &root, 2, vec![], vec![drop_adapter_table()]);
        assert!(matches!(submit(&mut root, epoch, drop).await.adapter, Some(Evidence::Applied { .. })));
        let mut expected = vec![old.basis.position()];
        if defined_again {
            let define = submission(&cell, &root, 3, vec![], vec![define()]);
            assert!(matches!(submit(&mut root, epoch, define).await.adapter, Some(Evidence::Applied { .. })));
            let live = submission(&cell, &root, 4, vec![], vec![put_unit(b"live", b"erase", UNIT)]);
            expected.push(submit(&mut root, epoch, live).await.basis.position());
        }
        root.forks().retained_root(None).await.unwrap();
        assert!(stored_with_unit(&cell, &root, UNIT).await > 0, "a drop deletes no stored row");

        let erase = submission(&cell, &root, 5, vec![], vec![erase_unit(UNIT)]);
        assert!(matches!(submit(&mut root, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
        let mut named = named_versions(&root, DATABASE, newest_erase(&root, DATABASE).await).await;
        named.sort_unstable();
        assert_eq!(named, expected);
        root.forks().retained_root(None).await.unwrap();
        purge_newest(&cell, &root).await;
        assert_eq!(stored_with_unit(&cell, &root, UNIT).await, 0, "defined again: {defined_again}");
    }
}

/// Unrun. An erase of an earlier build named only the rows of the table that stood and took the posting that an earlier row of
/// the same key shares, so the entry of the next erase of the unit names no row. The entry of an erase of another unit,
/// sealed again with this one, stands for it. The purge finds the row in the files of the earlier table and leaves the later
/// one alone.
#[tokio::test]
async fn a_purge_finds_the_row_of_an_earlier_table_that_no_erase_entry_names() {
    use rtdb_erase_ledger::erase_ledger::{Issued, OwedEntry, Rows, written_entry};

    for (defined_again, merged) in [(false, false), (false, true), (true, false), (true, true)] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let (mut root, epoch) = writer_with_history(&cell).await;
        assert!(!put_refused(&cell, &mut root, epoch, 1, b"row", UNIT).await);
        root.forks().retained_root(None).await.unwrap();
        let mut steps = vec![drop_adapter_table()];
        if defined_again { steps.extend([define(), put_value(b"row", b"later")]); }
        steps.push(erase_unit(OTHER_UNIT));
        for (retry, step) in (2..).zip(steps) {
            let step = submission(&cell, &root, retry, vec![], vec![step]);
            assert!(matches!(submit(&mut root, epoch, step).await.adapter, Some(Evidence::Applied { .. })), "{retry}");
        }
        root.forks().retained_root(None).await.unwrap();

        let (domain, position) = (root.options.domain.clone(), newest_erase(&root, DATABASE).await);
        let owed = written_entry(root.store.as_ref(), &domain, DATABASE, position).await.unwrap().unwrap();
        super::erasure::lose_ledger(&cell, DATABASE).await;
        let units = [rtdb_value::unit_digest::UnitDigest::of(UNIT).0];
        let tag = rtdb_unit_store::publication::UploadTag::erase_job(Arc::clone(&root.store), DATABASE, position);
        let (_, sealing) = root.store.as_ref().clone().confined_to(rtdb_keys::names::LineageId(DATABASE.into_bytes())).publication(tag);
        let ledger = root.erase_ledger();
        ledger.write(&sealing, OwedEntry {
            erase_ordinals: owed.erase_ordinals.clone(), held_losses: owed.held_losses.clone(), position, t_e: owed.t_e, erase_by: owed.erase_by,
            requested_at: owed.requested_at, erased: &[], versions: &[], places: &BTreeSet::new(), units: &units, after: None, resolves: &[],
            rows_owed: false, part_of: None, scope: vec![DATABASE], inflight: owed.inflight().unwrap(),
        }).await.unwrap();
        ledger.publish_and_mark(position, None, Issued {
            time: owed.t_e, requested_at: owed.requested_at, ordinals: &owed.erase_ordinals, held_losses: &owed.held_losses, units: &units,
            resolves: &[], rows_owed: false, part_of: None, rows: Rows::NONE,
        }).await.unwrap();

        let rows = [adapter_table().table_ref()];
        assert!(stored_in(&cell, &root, &rows, UNIT).await > 0);
        if merged {
            root.forks().retained_root(None).await.unwrap();
            let dropped = |writer: &WriterCore| writer.head().catalog().table_catalog().metadata(&rows[0]).unwrap().clone();
            assert!(dropped(&root).sketches_dropped.is_some());
            compact_all(&cell, DATABASE, &mut root).await;
            if !defined_again {
                assert!(dropped(&root).hlls.values().flatten().all(|register| *register == 0), "a merge sketches no value of the row");
            }
            root.forks().retained_root(None).await.unwrap();
        }
        purge_newest(&cell, &root).await;
        assert_eq!(stored_in(&cell, &root, &rows, UNIT).await, 0, "defined again: {defined_again}, merged: {merged}");
        if defined_again { assert_eq!(adapter_rows(&root).await, [(b"row".to_vec(), b"later".to_vec())]); }
    }
}

/// Unrun. A drop leaves the rows of its table to reads of earlier instants. Once the history window and the last pin have
/// passed the drop, ordinary compaction leaves the rows out and collection deletes their files. The rows of a later
/// generation stay.
#[tokio::test]
async fn the_rows_of_a_dropped_table_go_once_no_retained_read_shows_them() {
    for defined_again in [false, true] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let (mut root, epoch) = writer_with_history(&cell).await;
        root.set_history_window(Duration::from_micros(1)).await.unwrap();
        cell.at(1_000_000);
        let old = submission(&cell, &root, 1, vec![], vec![put_unit(b"old", b"private", UNIT)]);
        submit(&mut root, epoch, old).await;
        root.flush_writer().flush().await.unwrap().unwrap();
        let old_files = table_files(root.head().catalog(), &adapter_table().table_ref()).await;
        assert!(!old_files.is_empty());
        let before = root.head().cut().system_time;
        root.forks().pin_time("audit", before, Timestamp(3_600_000_000)).await.unwrap();

        cell.at(2_000_000);
        let drop = submission(&cell, &root, 2, vec![], vec![drop_adapter_table()]);
        assert!(matches!(submit(&mut root, epoch, drop).await.adapter, Some(Evidence::Applied { .. })));
        if defined_again {
            let define = submission(&cell, &root, 3, vec![], vec![define(), put_unit(b"live", b"kept", OTHER_UNIT)]);
            assert!(matches!(submit(&mut root, epoch, define).await.adapter, Some(Evidence::Applied { .. })));
        }
        for (key, at) in [(31, 3_000_000), (32, 4_000_000)] {
            cell.at(at);
            publish_root(&mut root, key).await;
        }
        compact_all(&cell, DATABASE, &mut root).await;
        assert!(stored_with_unit(&cell, &root, UNIT).await > 0, "the pin still reads the instant before the drop");
        root.forks().release_pin("audit").await.unwrap();

        for (key, at) in [(33, 11_000_000), (34, 12_000_000)] {
            cell.at(at);
            publish_root(&mut root, key).await;
        }
        compact_all(&cell, DATABASE, &mut root).await;
        assert_eq!(stored_with_unit(&cell, &root, UNIT).await, 0, "defined again: {defined_again}");
        assert_eq!(stored_with_unit(&cell, &root, OTHER_UNIT).await > 0, defined_again, "a later generation keeps its rows");
        for (key, at) in [(35, 13_000_000), (36, 14_000_000)] {
            cell.at(at);
            publish_root(&mut root, key).await;
        }
        compact_all(&cell, DATABASE, &mut root).await;
        collect_all(&cell).await;
        for file in old_files {
            assert!(!cell.stored(&file).await, "defined again: {defined_again}");
        }
    }
}

/// Unrun. The table is dropped, and defined again, after the erase named its row and before any purge ran. The entry names the
/// table and not its generation, so the purge still visits the old files.
#[tokio::test]
async fn a_drop_between_an_erase_and_its_purge_keeps_no_stored_row() {
    for defined_again in [false, true] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let (mut root, epoch) = writer_with_history(&cell).await;
        assert!(!put_refused(&cell, &mut root, epoch, 1, b"old", UNIT).await);
        root.forks().retained_root(None).await.unwrap();
        let erase = submission(&cell, &root, 2, vec![], vec![erase_unit(UNIT)]);
        assert!(matches!(submit(&mut root, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
        let drop = submission(&cell, &root, 3, vec![], vec![drop_adapter_table()]);
        assert!(matches!(submit(&mut root, epoch, drop).await.adapter, Some(Evidence::Applied { .. })));
        if defined_again {
            let define = submission(&cell, &root, 4, vec![], vec![define()]);
            assert!(matches!(submit(&mut root, epoch, define).await.adapter, Some(Evidence::Applied { .. })));
        }
        root.forks().retained_root(None).await.unwrap();
        purge_newest(&cell, &root).await;
        assert_eq!(stored_with_unit(&cell, &root, UNIT).await, 0, "defined again: {defined_again}");
    }
}

/// Unrun. A fork wrote a row with the unit and dropped the table before the root erased the unit. The fork's resolution names
/// the row, and settles nothing for it, since the fork shows no row of the table.
#[tokio::test(start_paused = true)]
async fn a_forks_resolution_names_the_rows_of_a_table_the_fork_dropped() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    for defined_again in [false, true] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let (mut root, root_epoch) = writer_with_history(&cell).await;
        let (mut fork, fork_epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
        let own = submission(&cell, &fork, 1, vec![], vec![put_unit(b"own", b"erase", UNIT)]);
        let own = submit(&mut fork, fork_epoch, own).await;
        let drop = submission(&cell, &fork, 2, vec![], vec![drop_adapter_table()]);
        assert!(matches!(submit(&mut fork, fork_epoch, drop).await.adapter, Some(Evidence::Applied { .. })));
        if defined_again {
            let define = submission(&cell, &fork, 3, vec![], vec![define()]);
            assert!(matches!(submit(&mut fork, fork_epoch, define).await.adapter, Some(Evidence::Applied { .. })));
        }
        fork.forks().retained_root(None).await.unwrap();
        end_idle_hold(&fork).await;
        let erase = submission(&cell, &root, 1, vec![], vec![erase_unit(UNIT)]);
        assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
        let position = newest_erase(&root, DATABASE).await;

        fork.erasure_work().hold_family_closure().await.unwrap();
        let resolved = resolution_of(&fork, CHILD, DATABASE, position).await.expect("holding the closure resolves the erase");
        assert_eq!(named_versions(&fork, CHILD, resolved).await, [own.basis.position()], "defined again: {defined_again}");
        root.forks().retained_root(None).await.unwrap();
        fork.forks().retained_root(None).await.unwrap();
        rtdb_erasure::Collector::over(&cell.passes, cell.keeper_time(CHILD)).run_erasures(CHILD).await.unwrap();
        assert_eq!(stored_with_unit(&cell, &fork, UNIT).await, 0, "defined again: {defined_again}");
    }
}

/// Unrun. A restore in place undid the row before the erase, so no entry names it and no read finds it. Its file stays in the
/// catalog under the restore's cap. The purge finds the row and its posting there by their unit, and reports the data
/// gone only then.
#[tokio::test]
async fn a_purge_finds_the_version_a_restore_undid_that_no_erase_entry_names() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, epoch) = writer_with_history(&cell).await;
    let kept = submission(&cell, &root, 1, vec![], vec![put_value(b"kept", b"value")]);
    let kept = submit(&mut root, epoch, kept).await;
    assert!(!put_refused(&cell, &mut root, epoch, 2, b"undone", UNIT).await);
    root.forks().retained_root(None).await.unwrap();
    let sketches = {
        let head = root.head();
        let oid = head.catalog().table_catalog().entry(&adapter_table().table_ref()).unwrap().oid;
        head.catalog().sketch_page_key(oid).unwrap().expect("the root names a sketch page with the row's values")
    };
    root.forks().restore_to(kept.system_time).await.unwrap();
    assert!(stored_with_unit(&cell, &root, UNIT).await > 0, "the restore caps the file and rewrites nothing");

    let erase = submission(&cell, &root, 3, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    assert!(named_versions(&root, DATABASE, newest_erase(&root, DATABASE).await).await.is_empty(), "the decision reads the history that stands");
    root.forks().retained_root(None).await.unwrap();
    purge_newest(&cell, &root).await;
    assert_eq!(stored_with_unit(&cell, &root, UNIT).await, 0);
    assert!(adapter_rows(&root).await.iter().any(|(id, _)| id == b"kept"), "the rows that stand are kept");
    assert!(cell.units().read_object(&sketches, rtdb_store::ObjectRead::Whole).await.is_err(), "the sketch page opens for no reader");
    assert!(root.head().catalog().table_catalog().metadata(&adapter_table().table_ref()).unwrap().sketches_dropped.is_some());
}

/// Flushes the live rows of the docs table as a build stored them that let an untyped row carry units. `units` gives each row
/// its unit, by the text of the row.
async fn flush_docs_with_units(writer: &mut WriterCore, units: &[(&str, &[u8])]) {
    let units: Vec<_> = units.iter().map(|(text, unit)| (Value::Utf8((*text).into()), *unit)).collect();
    flush_with_units(writer, &table(), "text", &units).await;
}

/// Flushes the live rows of `target`, each that holds a value of `units` in `column` with the unit beside it. No unit index
/// posts it.
async fn flush_with_units(writer: &mut WriterCore, target: &TableRef, column: &str, units: &[(Value, &[u8])]) {
    use rtdb_fold_persisted::live::{IndexBatch, LiveTable, RowSource, TableWrite};
    use rtdb_format::{event::StoredOperation, trie::TrieConfig};

    let head = writer.head();
    let memory = rtdb_budget::memory::MemoryBudget::new(64 << 20);
    let mut rows = LiveTable::new(target.clone(), TrieConfig::default());
    let segments = head.live().table_segments(target).cloned().collect::<Vec<_>>();
    for batch in segments.iter().rev().flat_map(|segment| segment.batches()) {
        let mut events = (0..batch.len()).map(|row| RowSource { batch: Arc::clone(batch), row }.event().unwrap()).collect::<Vec<_>>();
        for event in &mut events {
            let StoredOperation::Put(cells) = &mut event.operation else { continue };
            let Some((_, unit)) = units.iter().find(|(value, _)| cells.get(column) == Some(value)) else { continue };
            cells.insert(rtdb_typed::model::UNITS.into(), Value::list(vec![Value::Binary(unit.to_vec())]));
        }
        let written = IndexBatch::copy_events(&events, &StructFields::new(), &memory).unwrap();
        rows = rows.append(&TableWrite::new(StructFields::new(), Some(written)), events[0].system_from).unwrap();
    }

    let authority = writer.authority().unwrap();
    let upload = writer.flush_writer().begin_cut(authority, super::super::flush::Trigger::Park).await.unwrap().unwrap();
    let mut uploaded = upload.upload().await.unwrap();
    let oid = head.snapshot().shared_table_catalog().require_entry(target).unwrap().oid;
    let (record, objects) = uploaded.publications.iter_mut().find(|(record, _)| record.publication().table_oid == oid).unwrap();
    let mut wire = record.wire().clone();
    let through = Version(wire.tail.as_ref().unwrap().upper.unwrap());
    let publication = writer.flush_read().publications().unwrap().publication();
    let reserved = publication.store.object_allocator().unwrap().reserve_file().unwrap();
    let mut stored = rtdb_fold_persisted::durable_roots::publication::InStore::default();
    let (file, _) = crate::flush_cut::write_l0(
        &rows, Vec::new(), through, &publication.store, &memory, head.snapshot().stats_seed(), reserved, &mut stored,
    ).await.unwrap();
    assert_eq!(file.trie_key, wire.outputs[0].trie_key);
    wire.outputs = vec![file];
    *record = rtdb_catalog::PublishRecord::try_from(wire).unwrap();
    *objects = stored;
    uploaded.keys.push(publication.keys);
    writer.flush_writer().finish_cut(authority, uploaded).await.unwrap().unwrap();
}

/// Unrun. An earlier build stored a unit on a row of an untyped table, which no unit index posts. The erase of the unit names
/// no row there. The purge finds the row by its unit, and the receipt settles only over a pass that rewrote the database.
#[tokio::test]
async fn a_receipt_counts_the_row_of_an_untyped_table_that_an_earlier_build_stored_with_a_unit() {
    use rtdb_erasure::{progress::EraseProgressRecords, receipt::{Position, settle}};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, epoch) = writer_with_history(&cell).await;
    assert_eq!(root.apply_transaction(&put(20, 20, "erased")).await.unwrap().outcome, Outcome::Then);
    assert_eq!(root.apply_transaction(&put(21, 21, "kept")).await.unwrap().outcome, Outcome::Then);
    flush_docs_with_units(&mut root, &[("erased", UNIT), ("kept", OTHER_UNIT)]).await;
    root.forks().retained_root(None).await.unwrap();
    let docs = [table()];
    assert!(stored_in(&cell, &root, &docs, UNIT).await > 0);

    let erase = submission(&cell, &root, 1, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    let position = newest_erase(&root, DATABASE).await;
    let (_, subjects) = rtdb_erase_ledger::erase_ledger::subjects(root.store.as_ref(), &root.options.domain, DATABASE, position).await.unwrap();
    assert!(subjects.versions_of(&docs[0]).is_none_or(|rows| rows.is_empty()), "no index posts the unit");
    root.forks().retained_root(None).await.unwrap();

    purge_newest(&cell, &root).await;
    assert_eq!(stored_in(&cell, &root, &docs, UNIT).await, 0);
    assert!(stored_in(&cell, &root, &docs, OTHER_UNIT).await > 0, "a row of another unit is kept");
    let evidence = EraseProgressRecords::new(root.store.as_ref(), &root.options.domain).evidence(DATABASE, position).await.unwrap();
    let units = [rtdb_value::unit_digest::UnitDigest::of(UNIT).0].into();
    let receipt = settle(position, &[(position, Position { units: &units, evidence: &evidence })].into()).unwrap();
    assert!(receipt.discharged.is_empty(), "the window of the erase is its issuer alone: {receipt:?}");
    assert!(!receipt.passes.is_empty(), "{receipt:?}");
    assert!(receipt.work.patched > 0, "{receipt:?}");
    assert!(evidence.searched.is_some_and(|through| through >= position), "the pass read a root past the erase");
}

/// Unrun. A row of a typed table carries a unit that the unit index does not post, as after a fault of the index. The erase of
/// the unit names no row, so no pass takes this one. The audit reads the rows themselves and holds the erase open. Negative
/// control: without `unnamed_files` the audit passes, and the erase is reported purged while the row still shows.
#[tokio::test]
async fn the_audit_of_an_erase_finds_a_row_that_the_unit_index_missed() {
    use rtdb_erasure::{EraseAudit, ErasureAudit};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, epoch) = writer_with_history(&cell).await;
    let rows = submission(&cell, &root, 1, vec![], vec![put_value(b"missed", b"secret"), put_value(b"kept", b"value")]);
    submit(&mut root, epoch, rows).await;
    let adapter = adapter_table().table_ref();
    let secret = [(Value::Binary(b"secret".to_vec()), UNIT), (Value::Binary(b"value".to_vec()), OTHER_UNIT)];
    flush_with_units(&mut root, &adapter, "value", &secret).await;
    root.forks().retained_root(None).await.unwrap();
    assert!(stored_in(&cell, &root, std::slice::from_ref(&adapter), UNIT).await > 0);

    let erase = submission(&cell, &root, 2, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    let position = newest_erase(&root, DATABASE).await;
    assert!(named_versions(&root, DATABASE, position).await.is_empty(), "no index posts the unit");
    root.forks().retained_root(None).await.unwrap();

    let refused = rtdb_erasure::Collector::over(&cell.passes, cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap_err();
    assert_eq!(refused.code, rtdb_erasure::errors::ERASE_AUDIT_FAILED);
    let audit = ErasureAudit::over(&cell.passes).audit_erasures(DATABASE).await.unwrap().remove(&position).unwrap();
    assert_eq!(audit, EraseAudit { unnamed_files: 1, ..EraseAudit::default() });
}

/// Unrun. The usual order: the job runs right after the erase, and the root past the erase comes with a later flush. The first
/// pass finds no root that could show the miss, so it leaves the search owed, and the pass over the next root fails. Negative
/// control: where the first pass counts as a search, the erase can be reported purged and nobody reads the row again.
#[tokio::test]
async fn an_erase_is_searched_only_over_a_root_past_it() {
    use rtdb_erasure::{Collector, errors::ERASE_AUDIT_FAILED, progress::EraseProgressRecords, settlement::ErasureRecords};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, epoch) = writer_with_history(&cell).await;
    let row = submission(&cell, &root, 1, vec![], vec![put_value(b"missed", b"secret")]);
    submit(&mut root, epoch, row).await;
    flush_with_units(&mut root, &adapter_table().table_ref(), "value", &[(Value::Binary(b"secret".to_vec()), UNIT)]).await;
    root.forks().retained_root(None).await.unwrap();

    let erase = submission(&cell, &root, 2, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    let position = newest_erase(&root, DATABASE).await;
    let evidence = async || EraseProgressRecords::new(root.store.as_ref(), &root.options.domain).evidence(DATABASE, position).await.unwrap();
    for _ in 0..2 {
        let outcomes = Collector::over(&cell.passes, cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
        assert!(outcomes[&position].unsearched, "{outcomes:?}");
        assert_eq!(evidence().await.searched, None);
    }
    let records = ErasureRecords::new(root.store.as_ref(), &root.options.domain, DATABASE, cell.storage.masking_marks());
    assert!(!records.purge_landed(position).await.unwrap());

    root.forks().retained_root(None).await.unwrap();
    let refused = Collector::over(&cell.passes, cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap_err();
    assert_eq!(refused.code, ERASE_AUDIT_FAILED);
    let evidence = EraseProgressRecords::new(root.store.as_ref(), &root.options.domain).evidence(DATABASE, position).await.unwrap();
    assert!(evidence.searched.is_none() && evidence.audits.still_reached());
}

/// Unrun. A row under two units is named by the erase of the first alone, since the second finds nothing that still shows. Its
/// file is stored until a pass runs, and that is no fault of the index.
#[tokio::test]
async fn a_row_that_another_erase_named_is_none_that_the_unit_index_missed() {
    use rtdb_erasure::ErasureAudit;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, epoch) = writer_with_history(&cell).await;
    let put = submission(&cell, &root, 1, vec![], vec![adapter_put(b"both", b"secret", &[UNIT, OTHER_UNIT])]);
    submit(&mut root, epoch, put).await;
    root.forks().retained_root(None).await.unwrap();
    for (key, unit) in [(2, UNIT), (3, OTHER_UNIT)] {
        let erase = submission(&cell, &root, key, vec![], vec![erase_unit(unit)]);
        assert!(matches!(submit(&mut root, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    }
    let position = newest_erase(&root, DATABASE).await;
    assert!(named_versions(&root, DATABASE, position).await.is_empty());
    root.forks().retained_root(None).await.unwrap();
    assert!(stored_with_unit(&cell, &root, OTHER_UNIT).await > 0);
    let audit = ErasureAudit::over(&cell.passes).audit_erasures(DATABASE).await.unwrap().remove(&position).unwrap();
    assert_eq!(audit.unnamed_files, 0, "{audit:?}");
}

/// The versions that the index sections of the adapter table name, over each file that the head reads.
async fn versions_named_by_sections(cell: &Cell, writer: &WriterCore) -> BTreeSet<u64> {
    section_entries(cell, writer).await.iter().map(|entry| entry.version.version).collect()
}

/// The entries of the index sections of the adapter table, over each file that the head reads.
async fn section_entries(cell: &Cell, writer: &WriterCore) -> Vec<rtdb_index::section::SignedEntry> {
    let mut named = Vec::new();
    for file in writer.head().catalog().erasure_tries(&adapter_table().table_ref()).await.unwrap().files() {
        for held in &file.descriptor.sections {
            let name = held.object.as_ref().unwrap().name.clone().unwrap().try_into().unwrap();
            let key = rtdb_blob::key::ObjectKey::new(rtdb_value::object::published_object_key(name).unwrap()).unwrap();
            let bytes = cell.units().read_object(&key, rtdb_store::ObjectRead::Whole).await.unwrap();
            named.extend(rtdb_index::section::Section::decode(&bytes).unwrap().entries().iter().cloned());
        }
    }
    named
}

/// Unrun. The retraction of a version lies beside the event that ends it. Here that is another file, which carries no unit,
/// and the restore leaves no entry that names the version.
#[tokio::test]
async fn a_purge_takes_the_retraction_of_an_undone_version_out_of_another_file_s_section() {
    use rtdb_typed::model::{IndexDef, IndexKind};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut root = cell.writer(DATABASE, 1).await;
    let epoch = root.writes().adapter_writer().await.unwrap().epoch;
    let mut definition = adapter_definition();
    definition.indexes.push(IndexDef { name: "by_value".into(), kind: IndexKind::Ordered { columns: vec!["value".into()] } });
    let kept = submission(&cell, &root, 1, vec![], vec![adapter::Mutation::Define(definition), put_value(b"kept", b"value")]);
    let kept = submit(&mut root, epoch, kept).await;
    let undone = submission(&cell, &root, 2, vec![], vec![put_unit(b"undone", b"secret", UNIT)]);
    let undone = submit(&mut root, epoch, undone).await.basis.position();
    root.forks().retained_root(None).await.unwrap();
    let ended = submission(&cell, &root, 3, vec![], vec![delete(b"undone")]);
    assert!(matches!(submit(&mut root, epoch, ended).await.adapter, Some(Evidence::Applied { .. })));
    root.forks().retained_root(None).await.unwrap();
    root.forks().restore_to(kept.system_time).await.unwrap();
    assert!(versions_named_by_sections(&cell, &root).await.contains(&undone));

    let erase = submission(&cell, &root, 4, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    root.forks().retained_root(None).await.unwrap();
    purge_newest(&cell, &root).await;
    assert!(!versions_named_by_sections(&cell, &root).await.contains(&undone), "the retraction's key holds the erased value");
}

/// Unrun. The row of an undone version was emptied by its purge, and a file written later names the version in its section
/// all the same. No ledger entry names the version and no row carries its unit, so only the search from the stored rows
/// fails. Negative control: without `named_without_image` the audit passes over the planted key.
#[tokio::test]
async fn the_audit_of_the_stored_rows_alone_finds_a_key_whose_row_holds_no_image() {
    use crate::flush_cut::write_sections;
    use rtdb_erasure::{EraseAudit, ErasureAudit};
    use rtdb_index::section::{Section, SectionKey};
    use rtdb_typed::model::{IndexDef, IndexKind};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut root = cell.writer(DATABASE, 1).await;
    let epoch = root.writes().adapter_writer().await.unwrap().epoch;
    let mut definition = adapter_definition();
    definition.indexes.push(IndexDef { name: "by_value".into(), kind: IndexKind::Ordered { columns: vec!["value".into()] } });
    let kept = submission(&cell, &root, 1, vec![], vec![adapter::Mutation::Define(definition), put_value(b"kept", b"value")]);
    let kept = submit(&mut root, epoch, kept).await;
    let undone = submission(&cell, &root, 2, vec![], vec![put_unit(b"undone", b"secret", UNIT)]);
    let undone = submit(&mut root, epoch, undone).await.basis.position();
    root.forks().retained_root(None).await.unwrap();
    let table = adapter_table().table_ref();
    let mut planted = None;
    for file in root.head().catalog().erasure_tries(&table).await.unwrap().files() {
        for held in &file.descriptor.sections {
            let identity: [u8; 32] = held.identity.as_deref().unwrap().try_into().unwrap();
            let key = SectionKey { table: table.clone(), identity, generation: held.generation.unwrap() };
            if rtdb_index::occupancy::is_occupancy(&key) { continue; }
            let name = held.object.as_ref().unwrap().name.clone().unwrap().try_into().unwrap();
            let object = rtdb_blob::key::ObjectKey::new(rtdb_value::object::published_object_key(name).unwrap()).unwrap();
            let bytes = cell.units().read_object(&object, rtdb_store::ObjectRead::Whole).await.unwrap();
            let section = Section::decode(&bytes).unwrap();
            if let Some(entry) = section.entries().iter().find(|entry| entry.version.version == undone) {
                planted = Some((key, entry.clone()));
            }
        }
    }
    let (key, entry) = planted.expect("the index names the row before its erase");
    root.forks().restore_to(kept.system_time).await.unwrap();
    let erase = submission(&cell, &root, 3, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    root.forks().retained_root(None).await.unwrap();
    purge_newest(&cell, &root).await;
    let position = newest_erase(&root, DATABASE).await;
    let audit = async || ErasureAudit::over(&cell.passes).audit_erasures(DATABASE).await.unwrap().remove(&position).unwrap();
    assert_eq!(audit().await, EraseAudit::default());

    let later = submission(&cell, &root, 4, vec![], vec![put_value(b"later", b"value")]);
    assert!(matches!(submit(&mut root, epoch, later).await.adapter, Some(Evidence::Applied { .. })));
    let authority = root.authority().unwrap();
    let upload = root.flush_writer().begin_cut(authority, super::super::flush::Trigger::Park).await.unwrap().unwrap();
    let mut uploaded = upload.upload().await.unwrap();
    let publication = root.flush_read().publications().unwrap().publication();
    let mut stored = rtdb_fold_persisted::durable_roots::publication::InStore::default();
    let mut sections = write_sections(
        vec![(key.clone(), Section::new(vec![entry]))], &publication.store, &publication.store.object_allocator().unwrap(), &mut stored,
    ).await.unwrap();
    uploaded.keys.push(publication.keys);
    for (record, objects) in &mut uploaded.publications {
        let mut wire = record.wire().clone();
        for section in wire.outputs.iter_mut().flat_map(|file| &mut file.sections) {
            if section.identity.as_deref() == Some(key.identity.as_slice()) {
                *section = sections.pop().unwrap();
                objects.join(stored.clone());
            }
        }
        *record = rtdb_catalog::PublishRecord::try_from(wire).unwrap();
    }
    assert!(sections.is_empty(), "the later file carries the index");
    root.flush_writer().finish_cut(authority, uploaded).await.unwrap().unwrap();
    assert_eq!(audit().await, EraseAudit { index_sections: 1, ..EraseAudit::default() });
}

#[tokio::test]
async fn a_legal_hold_captures_an_undone_descendant_version() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, epoch) = writer_with_history(&cell).await;
    let (mut child, child_epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    let kept = submission(&cell, &child, 1, vec![], vec![put_value(b"kept", b"value")]);
    let kept = submit(&mut child, child_epoch, kept).await;
    assert!(!put_refused(&cell, &mut child, child_epoch, 2, b"undone", UNIT).await);
    child.forks().restore_to(kept.system_time).await.unwrap();
    assert!(!adapter_rows(&child).await.iter().any(|(id, _)| id == b"undone"));

    end_idle_hold(&child).await;
    let erase = submission(&cell, &root, 1, vec![], vec![hold_unit_erase()]);
    assert!(matches!(submit(&mut root, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    assert_eq!(legal_hold_sources(&root).await, [Value::Binary(b"undone".to_vec())]);
}

/// §2.10-H.19 G10 (unrun; GUESSED fixture: the child's second restore after the hold's close reuses the first's cut): the
/// held version a descendant's rewind undid before the fence is in the copies, and a later restore of the descendant
/// takes nothing from them.
#[tokio::test]
async fn a_legal_hold_keeps_a_descendants_undone_version_through_a_later_restore() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, epoch) = writer_with_history(&cell).await;
    let (mut child, child_epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    let kept = submission(&cell, &child, 1, vec![], vec![put_value(b"kept", b"value")]);
    let kept = submit(&mut child, child_epoch, kept).await;
    assert!(!put_refused(&cell, &mut child, child_epoch, 2, b"undone", UNIT).await);
    child.forks().restore_to(kept.system_time).await.unwrap();

    end_idle_hold(&child).await;
    let erase = submission(&cell, &root, 1, vec![], vec![hold_unit_erase()]);
    assert!(matches!(submit(&mut root, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    child.forks().restore_to(kept.system_time).await.unwrap();
    assert_eq!(legal_hold_sources(&root).await, [Value::Binary(b"undone".to_vec())]);
}

/// Unrun. The fold keeps only the newest restores whole, so nothing in the head names the root the oldest one went back over. A hold was
/// refused until the floor passed that restore's marker. The root of the oldest restore the head keeps names it.
#[tokio::test]
async fn a_legal_hold_reads_what_every_restore_of_the_window_undid_whatever_their_number() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, epoch) = writer_with_history(&cell).await;
    cell.at(1_000_000);
    let kept = submission(&cell, &root, 1, vec![], vec![put_value(b"kept", b"value")]);
    let kept = submit(&mut root, epoch, kept).await;
    assert!(!put_refused(&cell, &mut root, epoch, 2, b"undone", UNIT).await);
    for step in 0..=2 * rtdb_fold_persisted::history::MAX_RESTORES as i64 {
        cell.at(2_000_000 + step * 1_000_000);
        root.forks().restore_to(kept.system_time).await.unwrap();
    }
    let head = root.head();
    assert!(head.meta.restore_links().count() > 2 * head.meta.restores().len(), "the oldest restore is two pages back");

    let erase = submission(&cell, &root, 3, vec![], vec![hold_unit_erase()]);
    assert!(matches!(submit(&mut root, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    assert_eq!(legal_hold_sources(&root).await, [Value::Binary(b"undone".to_vec())]);
}

/// Unrun. A restore to a cut before an erase under a hold undoes no erase, so the copy, which is all that is left of the
/// source, stays readable after it, after a rewrite of its files and in the census. A hold released before a restore gives
/// nothing back.
#[tokio::test]
async fn a_restore_keeps_a_held_copy_until_its_release_and_brings_none_back() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, epoch) = writer_with_history(&cell).await;
    cell.at(1_000_000);
    let write = submission(&cell, &root, 1, vec![], vec![put_unit(b"source", b"value", UNIT)]);
    let kept = submit(&mut root, epoch, write).await;
    cell.at(2_000_000);
    let erase = submission(&cell, &root, 2, vec![], vec![hold_unit_erase()]);
    assert!(matches!(submit(&mut root, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    let copy = [Value::Binary(b"source".to_vec())];
    assert_eq!(legal_hold_sources(&root).await, copy);

    cell.at(3_000_000);
    root.forks().restore_to(kept.system_time).await.unwrap();
    assert!(!adapter_rows(&root).await.iter().any(|(id, _)| id == b"source"), "the erase stays applied");
    assert_eq!(legal_hold_sources(&root).await, copy);
    let head = root.head();
    let recounted = rtdb_fold_persisted::persisted::rebuild_census(
        &head, &root.buffers, &root.options.memory, head.cut(), head.meta.census_register().clone(),
    ).await.unwrap();
    assert_eq!(head.meta.census_aggregate().ungrouped().values(), recounted.aggregate().ungrouped().values(), "the marker's census counts the copy");
    compact_all(&cell, DATABASE, &mut root).await;
    assert_eq!(legal_hold_sources(&root).await, copy, "a rewrite takes its cap from the same function");

    cell.at(4_000_000);
    let release = submission(&cell, &root, 3, vec![], vec![erase_unit(&rtdb_typed::erase::hold_unit(b"legal-hold"))]);
    assert!(matches!(submit(&mut root, epoch, release).await.adapter, Some(Evidence::Applied { .. })));
    let table = rtdb_typed::model::legal_hold_definition().table.table_ref();
    assert!(stored_table_rows_at(&root, table.clone(), root.head().cut()).await.is_empty());
    cell.at(5_000_000);
    root.forks().restore_to(kept.system_time).await.unwrap();
    assert!(stored_table_rows_at(&root, table, root.head().cut()).await.is_empty(), "a release is final");
}

/// Unrun. A row of two people, one held and one not: a commit that erases both leaves no copy of it, in either order of its
/// erases, and is never refused for the copy. An erase that names the second person's plain unit alone leaves the copy.
#[tokio::test]
async fn a_commit_that_erases_a_held_and_an_unheld_person_leaves_no_copy_of_their_row() {
    use rtdb_value::unit_digest::held_unit;

    const OTHER: &[u8] = b"unit/other";
    let taking = || adapter::Mutation::Erase(adapter::EraseUnits {
        units: [OTHER.to_vec(), held_unit(OTHER)].into(), permit: [2; 32], hold: None,
        requested_at: None,
    });
    for (erases, kept) in [
        (vec![hold_unit_erase(), taking()], false),
        (vec![taking(), hold_unit_erase()], false),
        (vec![hold_unit_erase(), erase_unit(OTHER)], true),
    ] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let (mut root, epoch) = writer_with_history(&cell).await;
        let mut shared = put_unit(b"shared", b"value", UNIT);
        let adapter::Mutation::Put { row, .. } = &mut shared else { unreachable!("a put") };
        row.units.insert(OTHER.to_vec());
        let write = submission(&cell, &root, 1, vec![], vec![shared, put_unit(b"own", b"value", UNIT)]);
        assert!(matches!(submit(&mut root, epoch, write).await.adapter, Some(Evidence::Applied { .. })));
        let erase = submission(&cell, &root, 2, vec![], erases);
        let receipt = submit(&mut root, epoch, erase).await;
        assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })));
        let entry = rtdb_erase_ledger::erase_ledger::entry(
            root.store.as_ref(), &root.options.domain, DATABASE, receipt.basis.position(),
        ).await.unwrap();
        assert_eq!(entry.held_losses.keys().copied().collect::<std::collections::BTreeSet<_>>(), entry.erase_ordinals);
        let lost: Vec<_> = entry.held_losses.values().flat_map(|losses| losses.lines()).map(|line| (line.kind, line.versions)).collect();
        assert_eq!(lost, if kept { Vec::new() } else { vec![(rtdb_typed::held_losses::LossKind::NotCopied, 1)] });
        let sources = legal_hold_sources(&root).await;
        assert!(sources.contains(&Value::Binary(b"own".to_vec())), "the held person's own row keeps its copy");
        assert_eq!(sources.contains(&Value::Binary(b"shared".to_vec())), kept);
    }
}

async fn legal_hold_sources(root: &WriterCore) -> Vec<Value> {
    use rtdb_fold_persisted::persisted::{ReadKey, read_with_limit};
    use rtdb_format::event::StoredOperation;

    let table = rtdb_typed::model::legal_hold_definition().table.table_ref();
    let head = root.head();
    let range = ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() };
    let read = read_with_limit(&head, &root.buffers, &[range].into_iter().collect(), head.cut(), 1 << 20).await.unwrap();
    read.range(&table, &[], &[]).unwrap().iter().flat_map(|(_, events)| events).filter_map(|event| {
        let StoredOperation::Put(cells) = &event.operation else { return None };
        cells.get("source_id").cloned()
    }).collect()
}

/// §2.10-H.19 G4, H.15.8 (unrun; GUESSED: no other instance of the family is added or removed during the erase): an N = 1 hold
/// erase's instance becomes its mark's publication in one CAS after the local commit, so the family slot sees exactly three
/// gating changes (the hold added, replaced by its publication, the publication removed), never a separate publication beside a
/// hold removed after publishing.
#[tokio::test(start_paused = true)]
async fn an_n1_hold_erase_publishes_through_its_own_instance() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;
    use rtdb_lineage::lineage::hold_fence::SlotRecord;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, epoch) = writer_with_history(&cell).await;
    let (mut child, child_epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    assert!(!put_refused(&cell, &mut child, child_epoch, 1, b"child-only", UNIT).await);
    let parked = child.seat_lifecycle().park_cold().await.unwrap();
    child.seat_lifecycle().seal_parked(parked).await.unwrap();
    drop(child);
    let before = SlotRecord::current(cell.store.as_ref(), DATABASE).await.unwrap().gating_gen;
    let erase = submission(&cell, &root, 1, vec![], vec![hold_unit_erase()]);
    assert!(matches!(submit(&mut root, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    let slot = SlotRecord::current(cell.store.as_ref(), DATABASE).await.unwrap();
    assert!(slot.instances.is_empty());
    assert_eq!(slot.gating_gen, before + 3, "hold added, replaced by its publication, publication removed (H.19 G4)");
    assert_eq!(legal_hold_sources(&root).await, [Value::Binary(b"child-only".to_vec())]);
}

/// Unrun. The writer dies after its hold became the publication of the committed erase and before the entry of that erase is
/// stored. The publication gates the descendants and names the units of the hold. The next writer stores the entry, frees the
/// slot, and keeps the copy that the hold took. From then on the entry refuses the unit.
#[tokio::test(start_paused = true)]
async fn a_writer_that_dies_between_the_publication_of_its_hold_and_the_ledger_entry_is_finished_by_the_next() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;
    use rtdb_lineage::lineage::hold_fence::{FencePhase, SlotRecord};
    use rtdb_value::{error::BusyKind, unit_digest::UnitDigest};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, epoch) = writer_with_history(&cell).await;
    assert!(!put_refused(&cell, &mut root, epoch, 1, b"before", UNIT).await);
    let (mut child, child_epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    let entries = async || rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", DATABASE).await.unwrap();

    let (reached, stopped) = tokio::sync::oneshot::channel();
    cell.faults.before_next_create("/erase-ledger/", async move {
        let _ = reached.send(());
        std::future::pending::<()>().await;
    });
    let erase = submission(&cell, &root, 2, vec![], vec![hold_unit_erase()]);
    {
        let mut writes = root.writes();
        tokio::select! {
            answer = writes.adapter_submit(epoch, PRINCIPAL, erase, DecisionVisibility::unrestricted()) => panic!("nothing stopped it: {answer:?}"),
            reached = stopped => reached.unwrap(),
        }
    }
    drop(root);

    assert!(entries().await.is_empty());
    let slot = SlotRecord::current(cell.store.as_ref(), DATABASE).await.unwrap();
    let [instance] = slot.instances.as_slice() else { panic!("one instance stands: {:?}", slot.instances) };
    let FencePhase::Publishing { mark } = instance.phase else { panic!("the hold became a publication: {instance:?}") };
    assert!(instance.is_of_hold());
    assert_eq!(instance.hold_units(), [UnitDigest::of(UNIT).0].into());
    let put = submission(&cell, &child, 1, vec![], vec![put_unit(b"racing", b"row", UNIT)]);
    let gated = child.writes().adapter_submit(child_epoch, PRINCIPAL, put, DecisionVisibility::unrestricted()).await;
    assert_eq!(gated.unwrap_err().kind, Kind::Busy(BusyKind::ErasureFenced));

    let next = cell.writer(DATABASE, 2).await;
    assert_eq!(entries().await, [mark]);
    assert!(SlotRecord::current(cell.store.as_ref(), DATABASE).await.unwrap().instances.is_empty());
    assert_eq!(legal_hold_sources(&next).await, [Value::Binary(b"before".to_vec())]);
    tokio::time::sleep(child.options().hold_lease).await;
    assert!(put_refused(&cell, &mut child, child_epoch, 2, b"late", UNIT).await);
}

/// The erase is stored when its apply fails, so the answer may not name another refusal, and the family stays gated.
#[tokio::test]
async fn a_hold_erase_that_landed_and_could_not_be_applied_is_answered_as_unknown_and_keeps_its_instance() {
    use rtdb_lineage::lineage::hold_fence::{FencePhase, SlotRecord};
    use rtdb_value::error::{Anomaly, Code, FaultKind};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, epoch) = writer_with_history(&cell).await;
    let erase = submission(&cell, &root, 1, vec![], vec![hold_unit_erase()]);
    root.apply_fault = Some(Anomaly::from_code(Code::new("test/apply", Kind::Fault(FaultKind::Internal)), "The entry does not apply"));

    let unknown = root.writes().adapter_submit(epoch, PRINCIPAL, erase, DecisionVisibility::unrestricted()).await.unwrap_err();

    assert_eq!(unknown.code, crate::errors::WRITE_OUTCOME_UNKNOWN);
    assert_eq!(unknown.effect(), OutcomeEffect::MayHaveApplied);
    assert_eq!(unknown.context["cause"], "test/apply");
    let slot = SlotRecord::current(cell.store.as_ref(), DATABASE).await.unwrap();
    assert_eq!(slot.instances.iter().map(|instance| instance.phase).collect::<Vec<_>>(), [FencePhase::Captured]);
}

/// §2.10-H.19 G2 (unrun; GUESSED: the fork's gate renews within one lease after the instance is added): a fork's own hold instance
/// never gates the fork's own writes, while its descendant's write of a held unit is refused until the instance closes.
#[tokio::test]
async fn a_fork_issuers_own_instance_gates_only_its_descendants() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;
    use rtdb_format::log_record::scope::{FreezeAttempt};
    use rtdb_lineage::{lineage::hold_fence::HoldFence, lineage::hold_fence::HoldOpen};
    use rtdb_value::{error::{BusyKind, Kind}, unit_digest::UnitDigest};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, _) = writer_with_history(&cell).await;
    let (mut child, child_epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    let (mut grandchild, grandchild_epoch) = forked_writer(&cell, &mut child, OTHER, ForkFrom::Head).await;
    let attempt = FreezeAttempt { coordinator: HOME_OWNER, epoch: child_epoch, h: 0 };
    let fence = HoldFence::hold(DATABASE, CHILD, [4; 32], attempt, [(b"legal-hold".to_vec(), [UnitDigest::of(UNIT).0].into())].into());
    let HoldOpen::Opened(_) = fence.open_hold(cell.store.as_ref(), Vec::new(), None, None, || 0).await.unwrap() else { panic!("the slot is empty") };
    tokio::time::sleep(child.options().hold_lease).await;

    assert!(!put_refused(&cell, &mut child, child_epoch, 1, b"issuer-own", UNIT).await,
        "the issuer is never gated by its own instance (H.19 G2, HG5)");
    let put = submission(&cell, &grandchild, 1, vec![], vec![put_unit(b"racing", b"row", UNIT)]);
    let write = grandchild.writes().adapter_submit(grandchild_epoch, PRINCIPAL, put, rtdb_value::labels::DecisionVisibility::unrestricted()).await;
    assert_eq!(write.unwrap_err().kind, Kind::Busy(BusyKind::ErasureFenced), "a strict descendant of the issuer is gated");
    fence.close(cell.store.as_ref()).await.unwrap();
}

fn hold_unit_erase() -> adapter::Mutation {
    adapter::Mutation::Erase(adapter::EraseUnits {
        units: [UNIT.to_vec()].into(),
        permit: [1; 32],
        hold: Some(adapter::Hold { id: b"legal-hold".to_vec(), at: adapter::HoldAt::Source, on: [(UNIT.to_vec(), adapter::HeldUnit::MayBeGone)].into(), rows: [].into() }),
        requested_at: None,
    })
}

/// What readers find in `sys.held`.
async fn held_rows(database: &WriterCore) -> Vec<(Vec<u8>, StructFields<Value>)> {
    stored_table_rows_at(database, rtdb_typed::model::legal_hold_definition().table.table_ref(), database.head().cut()).await
}

/// This many rows of one person have copies that one record does not carry.
const HELD_ROWS: u8 = 9;

async fn put_held_rows(cell: &Cell, writer: &mut WriterCore, epoch: u64) {
    for i in 0..HELD_ROWS {
        let put = submission(cell, writer, i + 1, vec![], vec![put_unit(&[i], &noise(i.into(), 1 << 19), UNIT)]);
        assert!(matches!(submit(writer, epoch, put).await.adapter, Some(Evidence::Applied { .. })));
    }
}

/// Commits one record of two copies for each of `parts`, as a writer does that stops before the record that closes the unit.
/// Answers the digest of the unit that marks them.
async fn write_unfinished_copies(writer: &mut WriterCore, preparation: [u8; 32], parts: std::ops::Range<u64>) -> [u8; 32] {
    use rtdb_tx::request::{HeldCopies, HeldCopiesWork};
    use rtdb_value::unit_digest::{UnitDigest, held_preparation};

    let mark = held_preparation(&preparation);
    let unit = UnitDigest::of(&mark).0;
    let hold = adapter::Hold { id: b"legal-hold".to_vec(), at: adapter::HoldAt::Source, on: [(UNIT.to_vec(), adapter::HeldUnit::MayBeGone)].into(), rows: [].into() };
    for part in parts {
        let mut copies = Vec::new();
        for copy in 0..2u8 {
            let id = [b"copied-".to_vec(), vec![part as u8, copy]].concat();
            let adapter::Mutation::Put { table, row: put } = put_unit(&id, b"value", UNIT) else { unreachable!("a put") };
            let row = rtdb_typed::model::Row {
                id: put.id, place: put.place, units: put.units, valid: rtdb_typed::model::ValidTime::ALWAYS, expires: None,
                columns: put.columns.into_iter().map(|(name, term)| match term {
                    adapter::Term::Value(value) => (name, value),
                    other => unreachable!("a constant, not {other:?}"),
                }).collect(),
            };
            let source = adapter::UnitVersion {
                table, key: row.key(), version: adapter::VersionAt { system_from: Timestamp(1), version: 1, ordinal: 0 },
                units: row.units.clone(), row: None, origin: 1,
            };
            let closing = std::collections::BTreeSet::from([UNIT.to_vec()]);
            let mut copy = rtdb_typed::judge::held_copy(&hold, &source, &row, &closing, Some(rtdb_value::coord::DatabaseId::from_uuid(DATABASE)));
            copy.units.insert(mark.clone());
            copies.push(copy);
        }
        let record = HeldCopies { member: *DATABASE.as_bytes(), unit, part, work: HeldCopiesWork::Write { copies, custody_edep: None } };
        let (_, left) = writer.writes().apply_held_copies(record).await.unwrap();
        assert!(left.is_empty(), "one record carries two small copies");
    }
    unit
}

/// How many copies the database stores, those that no reader is shown included.
async fn stored_copies(writer: &WriterCore) -> usize { copy_positions(writer).await.len() }

/// The position of the record that wrote each stored copy.
async fn copy_positions(writer: &WriterCore) -> Vec<u64> {
    use rtdb_fold_persisted::persisted::{ReadKey, read_with_limit};
    use rtdb_format::event::StoredOperation;

    let table = rtdb_typed::model::legal_hold_definition().table.table_ref();
    let head = writer.durable_transactions().unwrap().head();
    let range = ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() };
    let read = read_with_limit(head, &writer.buffers, &[range].into_iter().collect(), head.cut(), 16 << 20).await.unwrap();
    read.range(&table, &[], &[]).unwrap().iter()
        .filter_map(|(_, events)| events.iter().find(|event| matches!(event.operation, StoredOperation::Put(_))))
        .map(|event| u64::try_from(event.position.expect("a stored copy has its position").transaction.0).unwrap()).collect()
}

/// Unrun. The copies go in records of their own. The record that closes the unit is one decision and says how many stand.
#[tokio::test]
async fn a_held_erase_of_more_copies_than_one_record_carries_writes_them_ahead_and_closes_once() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    put_held_rows(&cell, &mut writer, epoch).await;
    let before = writer.head().cut().basis;

    let erase = submission(&cell, &writer, 20, vec![], vec![hold_unit_erase()]);
    let receipt = submit(&mut writer, epoch, erase.clone()).await;
    assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "{receipt:?}");
    let position = receipt.basis.position();
    assert!(position > before.position() + 2, "records of copies lie before the erase");
    assert!(stored_rows(&writer).await.is_empty());
    let held = held_rows(&writer).await;
    let sources: std::collections::BTreeSet<_> = held.iter().map(|(_, cells)| format!("{:?}", cells.get("source_id"))).collect();
    assert_eq!((held.len(), sources.len()), (HELD_ROWS.into(), HELD_ROWS.into()), "each row has one copy");
    assert_eq!(writer.head().meta.open_held_copies(), None);
    // The answer came with every copy. Their positions lie above each commit that was answered before the request.
    let positions = copy_positions(&writer).await;
    assert_eq!(positions.len(), usize::from(HELD_ROWS));
    assert!(positions.iter().all(|at| (before.position() + 1..=position).contains(at)), "{positions:?}");
    assert!(positions.iter().any(|at| *at < position), "a copy that went ahead does not have the position of the erase");

    let entry = rtdb_erase_ledger::erase_ledger::entry(writer.store.as_ref(), &writer.options.domain, DATABASE, position).await.unwrap();
    let counted: Vec<_> = entry.held_losses.values().map(|losses| (losses.copies(), losses.lines().len())).collect();
    assert_eq!(counted, [(u64::from(HELD_ROWS), 0)], "each copy counts once, whichever record wrote it");

    let head = writer.head().cut();
    let again = submit(&mut writer, epoch, erase).await;
    assert!(again.replayed && again.basis == receipt.basis);
    assert_eq!(writer.head().cut(), head, "a retry of a committed erase copies nothing");

    // A reader that stood between two parts was shown no copy, and no later record names those below it.
    let shown_after = |position| writer.head().meta.held_copies_shown_after(rtdb_value::coord::Version(position)).map(|shown| shown.0);
    assert_eq!(shown_after(before.position() + 1), Some(position));
    assert_eq!(shown_after(before.position()), None, "every copy is a change after this one");
    assert_eq!(shown_after(position), None);

    // A read of an older position has the copies hidden there together, and is told nothing. No other position is touched.
    let hidden = |position| {
        let head = writer.head();
        let seen = head.read_at(rtdb_value::coord::Version(position));
        let closed = |head: &rtdb_fold_persisted::HeadState| head.snapshot().lineage_erasures().closed_units().count();
        closed(&seen) - closed(&head)
    };
    for between in before.position() + 1..position { assert_eq!(hidden(between), 1, "one unit is on every copy"); }
    for whole in [before.position(), position] { assert_eq!(hidden(whole), 0); }
}

/// Unrun. The ledger has room for the record of the erase and not for the removal of its copies as well. The erase is refused
/// before the first copy, so no repeat adds a subject to a ledger that is short of room.
#[tokio::test]
async fn a_held_erase_without_room_to_remove_its_copies_writes_none_however_often_it_is_repeated() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    put_held_rows(&cell, &mut writer, epoch).await;
    let default = writer.options.erase_ledger_bytes;
    // GUESSED: a row of one version with one posting is five subjects, and so is the removal of its copy at the least.
    writer.options.erase_ledger_bytes = 7 * u64::from(HELD_ROWS) * rtdb_erase_ledger::erase_ledger::SUBJECT_BYTES;
    let head = writer.head().cut();
    let erase = submission(&cell, &writer, 20, vec![], vec![hold_unit_erase()]);
    for _ in 0..2 {
        let refused = writer.writes().adapter_submit(epoch, PRINCIPAL, erase.clone(), DecisionVisibility::unrestricted()).await.unwrap_err();
        assert_eq!(refused.overload(), Some(rtdb_value::error::Overload::Erase), "{refused:?}");
        assert_eq!(writer.head().cut(), head, "nothing was recorded");
        assert_eq!(stored_copies(&writer).await, 0);
    }
    assert!(cell.incidents.count(crate::incidents::ERASE_LEDGER_FULL_TOTAL) > 0, "the operator is told");
    writer.options.erase_ledger_bytes = default;
    assert!(matches!(submit(&mut writer, epoch, erase).await.adapter, Some(Evidence::Applied { .. })), "the same request, with room");
}

/// Unrun. The due that removes unfinished copies stands before the first of them. Where it cannot be armed, none is written.
#[tokio::test]
async fn a_held_erase_whose_due_cannot_be_armed_writes_no_copy() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    put_held_rows(&cell, &mut writer, epoch).await;
    let due = Arc::new(DueItems::default());
    due.failing.store(true, Ordering::SeqCst);
    writer.options.due_reporter = Some(due);
    let head = writer.head().cut();
    let erase = submission(&cell, &writer, 20, vec![], vec![hold_unit_erase()]);
    writer.writes().adapter_submit(epoch, PRINCIPAL, erase, DecisionVisibility::unrestricted()).await.unwrap_err();
    assert_eq!(writer.head().cut(), head);
    assert_eq!(stored_copies(&writer).await, 0);
}

/// Unrun. Copies that go ahead would change what a guard on the held table read. The erase carries them itself, and is
/// refused whole where they do not fit.
#[tokio::test]
async fn a_held_erase_that_guards_the_held_table_sends_no_copy_ahead() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    put_held_rows(&cell, &mut writer, epoch).await;
    let head = writer.head().cut();
    let mut predicate = ids_between(b"", &[0xff]);
    predicate.table = rtdb_typed::model::legal_hold_definition().table;
    let guard = Guard::Unchanged { predicate, since: head.basis.position() };
    let erase = submission(&cell, &writer, 20, vec![guard], vec![hold_unit_erase()]);
    let refused = writer.writes().adapter_submit(epoch, PRINCIPAL, erase, DecisionVisibility::unrestricted()).await.unwrap_err();
    assert_eq!(refused.code, rtdb_log::errors::RECORD_TOO_LARGE);
    assert_eq!(writer.head().cut(), head);
    assert_eq!(stored_copies(&writer).await, 0);
}

/// Unrun. A guard on the held table, taken where copies stood that no reader was shown, conflicts with the record that
/// showed them. One taken after it holds.
#[tokio::test]
async fn a_guard_from_between_two_parts_of_copies_conflicts_with_the_record_that_shows_them() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    put_held_rows(&cell, &mut writer, epoch).await;
    let between = writer.head().cut().basis.position() + 1;
    let erase = submission(&cell, &writer, 20, vec![], vec![hold_unit_erase()]);
    let shown = submit(&mut writer, epoch, erase).await.basis.position();
    for (retry, since, holds) in [(21, between, false), (22, shown, true)] {
        // No copy has an id below this one, so nothing but the record that showed them can conflict.
        let mut predicate = ids_between(b"", &[0]);
        predicate.table = rtdb_typed::model::legal_hold_definition().table;
        let guarded = submission(&cell, &writer, retry, vec![Guard::Unchanged { predicate, since }], vec![put_unit(&[retry], b"row", OTHER_UNIT)]);
        let receipt = submit(&mut writer, epoch, guarded).await;
        assert_eq!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), holds, "{receipt:?}");
    }
}

/// Unrun. The log holds copies and no closing record. No reader is shown one, and the next writer takes all of them away
/// before it serves, also when the writer before it stopped in the middle of that. The erase then starts over and is whole.
#[tokio::test]
async fn the_next_writer_removes_the_copies_of_an_erase_that_never_closed_and_goes_on_after_a_crash() {
    use rtdb_fold_persisted::history::held_copies_step::HeldCopies as Phase;
    use rtdb_tx::request::{HeldCopies, HeldCopiesWork};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    put_held_rows(&cell, &mut writer, epoch).await;
    let before = writer.head().cut().basis.position();
    let unit = write_unfinished_copies(&mut writer, [7; 32], 0..3).await;
    assert_eq!(stored_copies(&writer).await, 6);
    assert!(held_rows(&writer).await.is_empty(), "no reader takes one as held");
    assert_eq!(writer.head().meta.held_copies_settled(), before, "a feed waits below the first copy");
    assert_eq!(writer.head().meta.open_held_copies().unwrap().state, Phase::Writing { copies: 6 });
    let (_, due) = writer.erasure().due_report(false, crate::due::Disposition::Parked).await.unwrap();
    assert!(due.by_key().contains_key(&crate::due::DueKey::HeldCopies), "a parked database is woken for them");

    // The smallest budget names one copy and leaves the others.
    let remove = HeldCopies { member: *DATABASE.as_bytes(), unit, part: 0, work: HeldCopiesWork::Remove { budget: 1 } };
    writer.writes().apply_held_copies(remove).await.unwrap();
    assert_eq!(writer.head().meta.open_held_copies().unwrap().state, Phase::Removing { parts: 1 });
    assert!(held_rows(&writer).await.is_empty());
    drop(writer);

    let mut writer = cell.writer(DATABASE, 2).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    writer.erasure_work().hold_family_closure().await.unwrap();
    assert_eq!(writer.head().meta.open_held_copies(), None);
    let (_, due) = writer.erasure().due_report(false, crate::due::Disposition::Serving).await.unwrap();
    assert!(!due.by_key().contains_key(&crate::due::DueKey::HeldCopies));
    assert_eq!(stored_copies(&writer).await, 0);
    assert_eq!(stored_rows(&writer).await.len(), usize::from(HELD_ROWS), "nothing of the person was erased");
    let settled = writer.head().cut();
    writer.erasure_work().hold_family_closure().await.unwrap();
    assert_eq!(writer.head().cut(), settled, "it is done once");

    let erase = submission(&cell, &writer, 20, vec![], vec![hold_unit_erase()]);
    assert!(matches!(submit(&mut writer, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    assert_eq!(held_rows(&writer).await.len(), usize::from(HELD_ROWS));
}

/// Unrun. The guards of the request are judged before the first copy too. One that fails there writes none.
#[tokio::test]
async fn a_held_erase_whose_guard_already_fails_writes_no_copy() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let since = writer.head().cut().basis.position();
    put_held_rows(&cell, &mut writer, epoch).await;
    let before = writer.head().cut().basis.position();
    let changed = Guard::Unchanged { predicate: ids_between(&[0], &[0xff]), since };
    let erase = submission(&cell, &writer, 20, vec![changed], vec![hold_unit_erase()]);
    let refused = submit(&mut writer, epoch, erase).await;
    assert!(!matches!(refused.adapter, Some(Evidence::Applied { .. })), "{refused:?}");
    assert!(writer.head().cut().basis.position() <= before + 1, "nothing but the refusal itself is recorded");
    assert_eq!(writer.head().meta.open_held_copies(), None);
    assert_eq!(stored_copies(&writer).await, 0);
    assert_eq!(stored_rows(&writer).await.len(), usize::from(HELD_ROWS));
}

/// Unrun. A fork cut between two parts of copies holds copies without a closing record, whatever its parent did next. Its
/// first writer removes them, and the parent keeps its own.
#[tokio::test]
async fn a_fork_cut_between_two_parts_of_copies_starts_without_them() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, epoch) = writer_with_history(&cell).await;
    put_held_rows(&cell, &mut root, epoch).await;
    let between = root.head().cut().basis.position() + 1;
    let erase = submission(&cell, &root, 20, vec![], vec![hold_unit_erase()]);
    assert!(submit(&mut root, epoch, erase).await.basis.position() > between + 1);

    let (mut child, _) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Position(between)).await;
    child.erasure_work().hold_family_closure().await.unwrap();
    assert_eq!(child.head().meta.open_held_copies(), None);
    assert_eq!(stored_copies(&child).await, 0);
    assert!(held_rows(&child).await.is_empty());
    assert_eq!(held_rows(&root).await.len(), usize::from(HELD_ROWS));
}

/// Unrun. A restore in place leaves the copies of an erase that closed, and none of one that never did.
#[tokio::test]
async fn a_restore_keeps_the_copies_of_a_closed_erase_alone() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, epoch) = writer_with_history(&cell).await;
    cell.at(1_000_000);
    put_held_rows(&cell, &mut root, epoch).await;
    let kept = root.head().cut();
    cell.at(2_000_000);
    let erase = submission(&cell, &root, 20, vec![], vec![hold_unit_erase()]);
    assert!(matches!(submit(&mut root, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    write_unfinished_copies(&mut root, [8; 32], 0..2).await;
    cell.at(3_000_000);
    root.forks().restore_to(kept.system_time).await.unwrap();
    root.erasure_work().hold_family_closure().await.unwrap();
    assert_eq!(root.head().meta.open_held_copies(), None);
    assert_eq!((held_rows(&root).await.len(), stored_copies(&root).await), (HELD_ROWS.into(), HELD_ROWS.into()));
}

/// Unrun. The mark of a preparation says that the writer may take the row away, so no client writes or erases by it.
#[tokio::test]
async fn no_client_names_the_mark_of_a_preparation() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let mark = rtdb_value::unit_digest::held_preparation(&[7; 32]);
    for (retry, op) in [(1, put_unit(b"marked", b"row", &mark)), (2, erase_unit(&mark))] {
        let write = submission(&cell, &writer, retry, vec![], vec![op]);
        let answer = writer.writes().adapter_submit(epoch, PRINCIPAL, write, DecisionVisibility::unrestricted()).await;
        assert!(answer.map_or(true, |receipt| !matches!(receipt.adapter, Some(Evidence::Applied { .. }))));
    }
    assert!(stored_rows(&writer).await.is_empty());
}

/// Unrun. A writer that dies while its hold stands leaves a timer that wakes the issuer. Without the timer no hold is taken.
#[tokio::test]
async fn a_legal_hold_opens_its_fence_only_after_the_timer_that_ends_it_is_stored() {
    use crate::due::{DueKey, HoldFenceClose, ScopeJobDue};
    use rtdb_lineage::lineage::hold_fence::SlotRecord;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let put = submission(&cell, &writer, 1, vec![], vec![put_unit(b"held", b"row", UNIT)]);
    assert!(matches!(
        submit(&mut writer, epoch, put).await.adapter,
        Some(Evidence::Applied { .. }),
    ));
    let timers = Arc::new(DueItems::default());
    writer.options.due_reporter = Some(timers.clone());
    let family = writer.family_lineage();
    let hold = adapter::Mutation::Erase(adapter::EraseUnits {
        units: [UNIT.to_vec()].into(), permit: [1; 32], requested_at: None,
        hold: Some(adapter::Hold { id: b"legal-hold".to_vec(), at: adapter::HoldAt::Source, on: [(UNIT.to_vec(), adapter::HeldUnit::MayBeGone)].into(), rows: [].into() }),
    });
    let hold = GuardedWrite::adapter(PRINCIPAL, submission(&cell, &writer, 2, vec![], vec![hold]));

    timers.failing.store(true, Ordering::SeqCst);
    assert!(writer.prepare_family_hold(&hold).await.is_err());
    assert!(SlotRecord::current(cell.store.as_ref(), family).await.unwrap().instances.is_empty());

    timers.failing.store(false, Ordering::SeqCst);
    assert!(writer.prepare_family_hold(&hold).await.unwrap().is_some());
    assert_eq!(SlotRecord::current(cell.store.as_ref(), family).await.unwrap().instances.len(), 1);
    assert!(timers.has(DATABASE, &DueKey::ScopeJob(ScopeJobDue::HoldFenceClose(HoldFenceClose(DATABASE)))));
}

/// §2.10-H.19 G7 (unrun): a standing hold instance gates a descendant's write of a held unit, and a birth during its
/// capture is never refused; the post-create scan or the birth's own ancestry covers it.
#[tokio::test]
async fn an_open_legal_hold_instance_gates_descendant_writes_and_never_refuses_a_birth() {
    use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, persisted::history::ForkFrom, durable_roots::put_birth_root};
    use rtdb_format::log_record::scope::{FreezeAttempt};
    use rtdb_lineage::lineage::hold_fence::HoldFence;
    use rtdb_value::{error::{BusyKind, Kind}, unit_digest::UnitDigest};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, epoch) = writer_with_history(&cell).await;
    let (mut child, child_epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    let point = root.forks().fork_root(OTHER, ForkFrom::Head).await.unwrap();
    let birth = root.forks().shared_birth(OTHER, &point, DEFAULT_HISTORY_WINDOW, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
    let attempt = FreezeAttempt { coordinator: HOME_OWNER, epoch, h: 0 };
    let fence = HoldFence::hold(DATABASE, DATABASE, [1; 32], attempt, [(b"legal-hold".to_vec(), [UnitDigest::of(UNIT).0].into())].into());
    fence.open_hold(cell.store.as_ref(), Vec::new(), None, None, || 0).await.unwrap();

    let put = submission(&cell, &child, 1, vec![], vec![put_unit(b"racing", b"row", UNIT)]);
    let write = child.writes().adapter_submit(child_epoch, PRINCIPAL, put.clone(), rtdb_value::labels::DecisionVisibility::unrestricted()).await;
    assert_eq!(write.unwrap_err().kind, Kind::Busy(BusyKind::ErasureFenced));
    let unheld = submission(&cell, &child, 2, vec![], vec![put_unit(b"other", b"row", b"unit/unrelated")]);
    assert!(matches!(submit(&mut child, child_epoch, unheld).await.adapter, Some(Evidence::Applied { .. })));
    put_birth_root(cell.store.as_ref(), OTHER, &birth, None).await.unwrap();
    fence.seal_capture(cell.store.as_ref()).await.unwrap();

    fence.close(cell.store.as_ref()).await.unwrap();
    tokio::time::sleep(child.options().hold_lease).await;
    assert!(matches!(submit(&mut child, child_epoch, put).await.adapter, Some(Evidence::Applied { .. })));
}

#[tokio::test]
async fn the_committed_family_mask_precedes_local_unsharded_resolutions() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, root_epoch) = writer_with_history(&cell).await;
    let (mut first, _) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
    let (mut second, _) = forked_writer(&cell, &mut root, OTHER, ForkFrom::Head).await;
    let erase = submission(&cell, &root, 1, vec![], vec![erase_unit(UNIT)]);
    assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    let position = newest_erase(&root, DATABASE).await;
    let (store, domain) = (std::sync::Arc::clone(&root.store), root.options.domain.clone());
    let family = || {
        let (store, domain) = (std::sync::Arc::clone(&store), domain.clone());
        async move {
            let mut resolved = Vec::new();
            for member in [CHILD, OTHER] {
                let at = rtdb_erase_ledger::erase_ledger::resolution(store.as_ref(), &domain, member, DATABASE, position).await?.last;
                resolved.push((member, at));
            }
            Ok::<_, rtdb_value::error::Anomaly>(resolved)
        }
    };

    let unresolved = family().await.unwrap();
    assert_eq!(unresolved.len(), 2);
    assert!(unresolved.iter().all(|(_, resolved)| resolved.is_none()));
    let unit = rtdb_value::unit_digest::UnitDigest::of(UNIT).0;
    for member in [&first, &second] {
        let before = member.state().head;
        assert!(member.erasure().read_masks().await.unwrap().closes_in_memory(&unit));
        assert_eq!(member.state().head, before);
    }
    assert_eq!(family().await.unwrap(), unresolved);

    first.erasure_work().hold_family_closure().await.unwrap();
    let partial = family().await.unwrap();
    assert!(partial.iter().any(|(member, resolved)| *member == CHILD && resolved.is_some()));
    assert!(partial.iter().any(|(member, resolved)| *member == OTHER && resolved.is_none()));
    assert!(second.erasure().read_masks().await.unwrap().closes_in_memory(&unit));
    second.erasure_work().hold_family_closure().await.unwrap();
    assert!(family().await.unwrap().iter().all(|(_, resolved)| resolved.is_some()));
}

#[tokio::test]
async fn the_ordered_owner_append_sets_one_reaction_wake_for_matching_rows() {
    use crate::due::{DueReporter, DueSet, ReportPosition, RowDeadlineDue};
    use rtdb_row_deadlines::RowDeadlineIndex;
    use rtdb_history::row_deadline::{REACTION_PURPOSE, Slot};
    use rtdb_log::deadline::RowDeadlineHead;
    use rtdb_store::register::Db;
    use rtdb_typed::submit::reaction::{ReactionAddress, ReactionInterest, ReactionMutation};
    use rtdb_value::place::Selector;

    #[derive(Default)]
    struct Timers(std::sync::Mutex<Vec<RowDeadlineDue>>);
    impl DueReporter for Timers {
        fn report<'a>(&'a self, _: Uuid, _: ReportPosition, _: &'a DueSet) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn arm_row_deadline<'a>(&'a self, _: Uuid, timer: &'a RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async move { self.0.lock().unwrap().push(timer.clone()); Ok(()) })
        }
        fn record_fired_row_deadline<'a>(&'a self, _: Uuid, _: &'a crate::due::RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn reconcile_row_deadlines<'a>(&'a self, _: Uuid, _: crate::due::HeadRead<'a, crate::due::HeldDeadlines>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn row_deadlines_ended<'a>(&'a self, _: Uuid, _: &'a [crate::due::RowDeadlineDue], _: crate::due::HeadRead<'a, std::collections::BTreeSet<Uuid>>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn clear_ended_row_deadlines<'a>(
            &'a self, _: &'a str, _: Uuid, _: Option<&'a rtdb_log::DatabaseLog>,
            _: rtdb_log::deadline::CopyBasis<&'a rtdb_row_deadlines::ErasedPlaces>, _: &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
        ) -> futures::future::BoxFuture<'a, Result<rtdb_log::deadline::ReviewedCopies>> {
            Box::pin(async { Ok(rtdb_log::deadline::ReviewedCopies { left: rtdb_log::deadline::EndedCopies::Cleared, damaged: Default::default() }) })
        }
    }

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let timers = Arc::new(Timers::default());
    writer.options.due_reporter = Some(timers.clone());
    let objects = writer.options.row_deadline_store.clone().unwrap();
    let memory = Arc::clone(&writer.options.memory);
    let log = cell.logs.observer(DATABASE);
    let index = RowDeadlineIndex::new(&objects, &memory, log.db.cell.as_str(), Db(DATABASE));
    let id = Uuid::from_u128(73);
    let table = adapter_table();
    let interest = ReactionInterest::new(id, table.clone(),
        Some(Selector::Places([ADAPTER_PLACE.to_vec()].into())), None).unwrap();
    let address = ReactionAddress::new(table.table_ref(), ADAPTER_PLACE, id).unwrap();

    let write = submission(&cell, &writer, 73, vec![], vec![
        put_value(b"a", b"first"), put_value(b"b", b"second"),
        adapter::Mutation::Reaction(ReactionMutation::Enroll(interest)),
    ]);
    let first = submit(&mut writer, epoch, write.clone()).await;
    assert!(!first.replayed);
    let head = log.head().await.unwrap();
    let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&head).await.unwrap() else { panic!("expected an open head"); };
    assert_eq!(index.reaction_enrollment(roots, id).await.unwrap().unwrap().enrolled_at, first.basis.version());
    let slots = index.all_slots(roots).await.unwrap();
    assert_eq!(slots.len(), 1);
    let Some(Slot::Armed(armed)) = slots[address.row()].get(REACTION_PURPOSE) else { panic!("expected an armed reaction"); };

    assert!(submit(&mut writer, epoch, write).await.replayed);
    let second = submission(&cell, &writer, 74, vec![], vec![put_value(b"c", b"third")]);
    assert!(!submit(&mut writer, epoch, second).await.replayed);
    {
        let timers = timers.0.lock().unwrap();
        assert_eq!(timers.len(), 1);
        assert_eq!(timers[0].event_id, armed.event_id);
    }

    let withdraw = submission(&cell, &writer, 75, vec![], vec![
        adapter::Mutation::Reaction(ReactionMutation::Withdraw { id, owed: rtdb_typed::submit::reaction::OwedWork::GiveUp }), put_value(b"d", b"fourth"),
    ]);
    assert!(matches!(submit(&mut writer, epoch, withdraw).await.adapter, Some(Evidence::Applied { .. })));
    let after = log.head().await.unwrap();
    let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&after).await.unwrap() else { panic!("expected an open head"); };
    assert!(index.reaction_enrollment(roots, id).await.unwrap().is_none());
    assert!(index.all_slots(roots).await.unwrap().is_empty());
    assert_eq!(timers.0.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn never_placed_declared_enrollment_indexes_and_wakes_its_own_committing_put() {
    use crate::due::{DueReporter, DueSet, ReportPosition, RowDeadlineDue};
    use rtdb_row_deadlines::RowDeadlineIndex;
    use rtdb_history::row_deadline::{REACTION_PURPOSE, Slot};
    use rtdb_log::deadline::RowDeadlineHead;
    use rtdb_store::register::Db;
    use rtdb_typed::{
        changes::{KeySelector, lanes::{LaneCount, LaneGuard}},
        submit::reaction::{ReactionAddress, ReactionInterest, ReactionMutation},
    };
    use rtdb_value::error::IncorrectKind;

    struct Timers;
    impl DueReporter for Timers {
        fn report<'a>(&'a self, _: Uuid, _: ReportPosition, _: &'a DueSet) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn arm_row_deadline<'a>(&'a self, _: Uuid, _: &'a RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn record_fired_row_deadline<'a>(&'a self, _: Uuid, _: &'a crate::due::RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn reconcile_row_deadlines<'a>(&'a self, _: Uuid, _: crate::due::HeadRead<'a, crate::due::HeldDeadlines>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn row_deadlines_ended<'a>(&'a self, _: Uuid, _: &'a [crate::due::RowDeadlineDue], _: crate::due::HeadRead<'a, std::collections::BTreeSet<Uuid>>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn clear_ended_row_deadlines<'a>(
            &'a self, _: &'a str, _: Uuid, _: Option<&'a rtdb_log::DatabaseLog>,
            _: rtdb_log::deadline::CopyBasis<&'a rtdb_row_deadlines::ErasedPlaces>, _: &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
        ) -> futures::future::BoxFuture<'a, Result<rtdb_log::deadline::ReviewedCopies>> {
            Box::pin(async { Ok(rtdb_log::deadline::ReviewedCopies { left: rtdb_log::deadline::EndedCopies::Cleared, damaged: Default::default() }) })
        }
    }

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    writer.options.due_reporter = Some(Arc::new(Timers));
    let objects = writer.options.row_deadline_store.clone().unwrap();
    let memory = Arc::clone(&writer.options.memory);
    let log = cell.logs.observer(DATABASE);
    let index = RowDeadlineIndex::new(&objects, &memory, log.db.cell.as_str(), Db(DATABASE))
        .with_lineage(writer.head().snapshot().lineage_keys());
    let table = adapter_table();
    let id = Uuid::from_u128(74);
    let key = KeySelector::DeclaredColumn("value".into());
    let count = LaneCount::ONE;
    let range = count.covering(0);
    let interest = ReactionInterest::new_keyed(id, table.clone(), None, key.clone(), count).unwrap();
    let write = submission(&cell, &writer, 73, vec![], vec![
        put_value(b"a", b"first"), adapter::Mutation::Reaction(ReactionMutation::Enroll(interest)),
    ]);
    let committed = submit(&mut writer, epoch, write).await;
    assert!(matches!(committed.adapter, Some(Evidence::Applied { .. })));
    let head = writer.head();
    let protected = committed.basis.version().0 - 1;
    let clamp = writer.floor_clamp(&head).await.unwrap().unwrap();
    assert_eq!((clamp.at, clamp.holder), (protected, rtdb_history::history_pin::FloorHolder::Hold));
    assert!(writer.fork_history().retention_floor(None).await.unwrap().position <= protected);
    let protected_time = writer.fork_history().restore_cap_time(Version(protected)).await.unwrap()
        .unwrap_or(Timestamp::MIN);
    writer.set_history_window(std::time::Duration::from_micros(1)).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let root = writer.state().newest_root().unwrap();
    assert!(root.root_publish.writer_history_floor <= protected);
    assert!(root.root_publish.reader_lease_floor <= protected_time);
    assert!(writer.flush_read().compaction_horizon().unwrap() <= protected_time);
    let table = table.table_ref();
    let place = head.snapshot().lineage_keys().change_place(&table, ADAPTER_PLACE);
    assert_eq!(head.meta.index().keyed_row_addresses(&table, place, range, &key, std::ops::Bound::Unbounded, committed.basis.version())
        .map(|(at, _)| at).collect::<Vec<_>>(), [committed.basis.version()]);
    let observed = log.head().await.unwrap();
    let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed).await.unwrap() else { panic!("expected an open head"); };
    let address = ReactionAddress::new(table, ADAPTER_PLACE, id).unwrap();
    assert!(matches!(index.slots(roots, address.lane(committed.basis.version(), 0).row()).await.unwrap().get(REACTION_PURPOSE), Some(Slot::Armed(_))));
    let changed = submission(&cell, &writer, 74, vec![], vec![put_value(b"a", b"second")]);
    let refusal = submit(&mut writer, epoch, changed).await.adapter;
    assert!(matches!(refusal, Some(Evidence::Unrecorded(Refusal::Reaction(error)) | Evidence::Refused(Refusal::Reaction(error)))
        if error.kind == Kind::Incorrect(IncorrectKind::KeyColumnChanged)));

    let generation = committed.basis.version();
    let guard = LaneGuard { start: 0, revised_at: generation, layout_generation: generation };
    let (observed_key, lane) = index.open_reaction_lane(roots, &address, PRINCIPAL, generation, guard).await.unwrap();
    assert_eq!(observed_key, key);
    assert_eq!(lane.range(), range);
    assert_eq!(index.reaction_layout(roots, id, PRINCIPAL).await.unwrap().count, count);
}

/// The author names the key column of the put that the newest version hides. A reopen takes it from the entry.
#[tokio::test]
async fn a_writer_reopens_after_a_change_whose_coordinates_lie_below_the_standing_version() {
    use crate::due::{DueReporter, DueSet, ReportPosition, RowDeadlineDue};
    use rtdb_typed::{changes::{KeySelector, lanes::LaneCount}, submit::reaction::{ReactionInterest, ReactionMutation}};

    struct Timers;
    impl DueReporter for Timers {
        fn report<'a>(&'a self, _: Uuid, _: ReportPosition, _: &'a DueSet) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn arm_row_deadline<'a>(&'a self, _: Uuid, _: &'a RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn record_fired_row_deadline<'a>(&'a self, _: Uuid, _: &'a crate::due::RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn reconcile_row_deadlines<'a>(&'a self, _: Uuid, _: crate::due::HeadRead<'a, crate::due::HeldDeadlines>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn row_deadlines_ended<'a>(&'a self, _: Uuid, _: &'a [crate::due::RowDeadlineDue], _: crate::due::HeadRead<'a, std::collections::BTreeSet<Uuid>>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn clear_ended_row_deadlines<'a>(
            &'a self, _: &'a str, _: Uuid, _: Option<&'a rtdb_log::DatabaseLog>,
            _: rtdb_log::deadline::CopyBasis<&'a rtdb_row_deadlines::ErasedPlaces>, _: &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
        ) -> futures::future::BoxFuture<'a, Result<rtdb_log::deadline::ReviewedCopies>> {
            Box::pin(async { Ok(rtdb_log::deadline::ReviewedCopies { left: rtdb_log::deadline::EndedCopies::Cleared, damaged: Default::default() }) })
        }
    }

    for [change, last] in [[erase_unit(UNIT), delete(b"a")], [delete(b"a"), erase_unit(UNIT)]] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let (mut writer, epoch) = writer_with_history(&cell).await;
        writer.options.due_reporter = Some(Arc::new(Timers));
        let interest = ReactionInterest::new_keyed(
            Uuid::from_u128(74), adapter_table(), None, KeySelector::DeclaredColumn("value".into()), LaneCount::ONE,
        ).unwrap();
        let first = vec![put_unit(b"a", b"first", UNIT), adapter::Mutation::Reaction(ReactionMutation::Enroll(interest))];
        for (retry, ops) in (73..).zip([first, vec![change], vec![last]]) {
            if retry == 75 { writer.flush_writer().flush().await.unwrap(); }
            let write = submission(&cell, &writer, retry, vec![], ops);
            let receipt = submit(&mut writer, epoch, write).await;
            assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "{receipt:?}");
        }
        let (cut, rows) = (writer.head().cut(), stored_rows(&writer).await);
        drop(writer);
        let reopened = cell.writer(DATABASE, 2).await;
        assert_eq!(reopened.head().cut(), cut);
        assert_eq!(stored_rows(&reopened).await, rows);
    }
}

#[tokio::test]
async fn staged_reaction_edits_settle_only_at_publish() {
    use crate::{due::{DueReporter, DueSet, ReportPosition, RowDeadlineDue}, publication::PublicationAdmission};
    use rtdb_row_deadlines::RowDeadlineIndex;
    use rtdb_history::row_deadline::{REACTION_PURPOSE, Slot};
    use rtdb_log::deadline::RowDeadlineHead;
    use rtdb_store::register::Db;
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
    use rtdb_typed::submit::{reaction::{OwedWork, ReactionAddress, ReactionInterest, ReactionMutation}};

    struct Timers;
    impl DueReporter for Timers {
        fn report<'a>(&'a self, _: Uuid, _: ReportPosition, _: &'a DueSet) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn arm_row_deadline<'a>(&'a self, _: Uuid, _: &'a RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn record_fired_row_deadline<'a>(&'a self, _: Uuid, _: &'a crate::due::RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn reconcile_row_deadlines<'a>(&'a self, _: Uuid, _: crate::due::HeadRead<'a, crate::due::HeldDeadlines>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn row_deadlines_ended<'a>(&'a self, _: Uuid, _: &'a [crate::due::RowDeadlineDue], _: crate::due::HeadRead<'a, std::collections::BTreeSet<Uuid>>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn clear_ended_row_deadlines<'a>(
            &'a self, _: &'a str, _: Uuid, _: Option<&'a rtdb_log::DatabaseLog>,
            _: rtdb_log::deadline::CopyBasis<&'a rtdb_row_deadlines::ErasedPlaces>, _: &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
        ) -> futures::future::BoxFuture<'a, Result<rtdb_log::deadline::ReviewedCopies>> {
            Box::pin(async { Ok(rtdb_log::deadline::ReviewedCopies { left: rtdb_log::deadline::EndedCopies::Cleared, damaged: Default::default() }) })
        }
    }

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut core, _) = writer_with_history(&cell).await;
    core.options.due_reporter = Some(Arc::new(Timers));
    core.options.staging_stock_bytes = 1 << 20;
    let objects = core.options.row_deadline_store.clone().unwrap();
    let memory = Arc::clone(&core.options.memory);
    let lease = rtdb_tx::publication::StageLease::Requested { until: core.longest_lease().await };
    let writer = WriterHandle::new(core);
    let binding = writer.adapter_writer().await.unwrap();
    let admission = PublicationAdmission { writer: binding, grant: None, request: None };
    let stage = async |retry: u8, ops| {
        let publication = PublicationId { database: binding.db_log, principal: PRINCIPAL, key: rtdb_value::retry_identity::RetryIdentity::perpetual([(retry).max(1); 16]).unwrap() };
        let key = PartKey { cell: PartCell::HOME, name: b"reaction".to_vec() };
        let part = Part::new(Vec::new(), ops, None).unwrap().with_stage_lease(Some(lease));
        let staged = writer.stage_publication_part(admission, publication.clone(), key, None, part, DecisionVisibility::unrestricted()).await.unwrap();
        (publication, staged.manifest)
    };
    let publish = async |(publication, manifest)| {
        writer.publish_publication(admission, publication, manifest, None, None,
            DecisionVisibility::unrestricted()).await
    };
    let log = cell.logs.observer(DATABASE);
    let index = RowDeadlineIndex::new(&objects, &memory, log.db.cell.as_str(), Db(DATABASE));
    let root = async || {
        let head = log.head().await.unwrap();
        let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&head).await.unwrap() else { panic!("expected an open head"); };
        (head, roots)
    };

    let id = Uuid::from_u128(73);
    let table = adapter_table();
    let interest = ReactionInterest::new(id, table.clone(), None, None).unwrap();
    let row = ReactionAddress::new(table.table_ref(), ADAPTER_PLACE, id).unwrap().row().clone();
    let enrolled = stage(1, vec![put_value(b"first", b"value"), adapter::Mutation::Reaction(ReactionMutation::Enroll(interest))]).await;
    assert!(index.reaction_enrollment(root().await.1, id).await.unwrap().is_none());
    cell.reach(100);
    let (receipt, _) = publish(enrolled.clone()).await.unwrap();
    assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })));
    assert!(publish(enrolled).await.unwrap().0.replayed);
    let (head, roots) = root().await;
    let Some(Slot::Armed(armed)) = index.slots(roots, &row).await.unwrap().get(REACTION_PURPOSE) else { panic!("expected an armed reaction"); };
    let (roots, _) = index.stage_fire(roots, row.clone(), REACTION_PURPOSE, armed.event_id, 100).await.unwrap().unwrap();
    log.publish_row_deadline_fire(head, roots).await.unwrap();

    let advance = |event| adapter::Mutation::Reaction(ReactionMutation::Advance {
        interest: id, place: ADAPTER_PLACE.to_vec(), event, through: receipt.basis.version(), lost: None,
    });
    let stale = stage(2, vec![put_value(b"refused", b"value"), advance(Uuid::from_u128(1))]).await;
    cell.reach(200);
    let error = publish(stale).await.unwrap_err();
    assert!(error.is(&rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::Conflict)));
    assert_eq!(root().await.1, roots);
    assert_eq!(writer.adapter_writer().await.unwrap().epoch, binding.epoch);

    // The fired wake is not consumed, so the enrollment stays.
    let owed = stage(5, vec![adapter::Mutation::Reaction(ReactionMutation::Withdraw { id, owed: OwedWork::Refuse })]).await;
    let error = publish(owed).await.unwrap_err();
    assert!(error.is(&rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::Conflict)));
    assert_eq!(root().await.1, roots);
    assert_eq!(writer.adapter_writer().await.unwrap().epoch, binding.epoch);

    let cursor = stage(3, vec![advance(armed.event_id)]).await;
    cell.reach(300);
    assert!(matches!(publish(cursor).await.unwrap().0.adapter, Some(Evidence::Applied { .. })));
    assert!(index.slots(root().await.1, &row).await.unwrap().is_empty());
    let withdraw = stage(4, vec![adapter::Mutation::Reaction(ReactionMutation::Withdraw { id, owed: OwedWork::Refuse })]).await;
    assert!(index.reaction_enrollment(root().await.1, id).await.unwrap().is_some());
    cell.reach(400);
    assert!(matches!(publish(withdraw).await.unwrap().0.adapter, Some(Evidence::Applied { .. })));
    assert!(index.reaction_enrollment(root().await.1, id).await.unwrap().is_none());
}

#[tokio::test]
async fn a_gated_non_keyed_firing_is_refused_recorded_over_a_refused_source_and_a_bare_consume_passes_it() {
    use crate::due::{DueReporter, DueSet, ReportPosition, RowDeadlineDue};
    use crate::writer::firing_gate::{SourceClass, test_support::Answering};
    use rtdb_domain::admission::{AuthorityPosition, PermitOrigin, PermitProvenance};
    use rtdb_domain::{names::CellName, tenant::TenantSelector};
    use rtdb_history::row_deadline::{REACTION_PURPOSE, Slot};
    use rtdb_log::deadline::RowDeadlineHead;
    use rtdb_row_deadlines::RowDeadlineIndex;
    use rtdb_store::register::Db;
    use rtdb_tx::transaction_api::settlement::Outcome;
    use rtdb_typed::submit::reaction::{ReactionAddress, ReactionInterest, ReactionMutation};
    use rtdb_value::error::{ConflictKind, Kind};

    struct Timers;
    impl DueReporter for Timers {
        fn report<'a>(&'a self, _: Uuid, _: ReportPosition, _: &'a DueSet) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn arm_row_deadline<'a>(&'a self, _: Uuid, _: &'a RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn record_fired_row_deadline<'a>(&'a self, _: Uuid, _: &'a crate::due::RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn reconcile_row_deadlines<'a>(&'a self, _: Uuid, _: crate::due::HeadRead<'a, crate::due::HeldDeadlines>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn row_deadlines_ended<'a>(&'a self, _: Uuid, _: &'a [crate::due::RowDeadlineDue], _: crate::due::HeadRead<'a, std::collections::BTreeSet<Uuid>>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn clear_ended_row_deadlines<'a>(
            &'a self, _: &'a str, _: Uuid, _: Option<&'a rtdb_log::DatabaseLog>,
            _: rtdb_log::deadline::CopyBasis<&'a rtdb_row_deadlines::ErasedPlaces>, _: &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
        ) -> futures::future::BoxFuture<'a, Result<rtdb_log::deadline::ReviewedCopies>> {
            Box::pin(async { Ok(rtdb_log::deadline::ReviewedCopies { left: rtdb_log::deadline::EndedCopies::Cleared, damaged: Default::default() }) })
        }
    }

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    writer.options.due_reporter = Some(Arc::new(Timers));
    let objects = writer.options.row_deadline_store.clone().unwrap();
    let memory = Arc::clone(&writer.options.memory);
    let log = cell.logs.observer(DATABASE);
    let index = RowDeadlineIndex::new(&objects, &memory, log.db.cell.as_str(), Db(DATABASE))
        .with_lineage(writer.head().snapshot().lineage_keys());
    let id = Uuid::from_u128(91);
    let table = adapter_table();
    let address = ReactionAddress::new(table.table_ref(), ADAPTER_PLACE, id).unwrap();
    let enroll = submission(&cell, &writer, 91, vec![], vec![
        adapter::Mutation::Reaction(ReactionMutation::Enroll(ReactionInterest::new(id, table.clone(), None, None).unwrap())),
    ]);
    assert!(matches!(submit(&mut writer, epoch, enroll).await.adapter, Some(Evidence::Applied { .. })));
    // The source carries no recorded admission: legacy bytes, which the gate retires.
    let source = submission(&cell, &writer, 92, vec![], vec![put_value(b"a", b"source")]);
    let first = submit(&mut writer, epoch, source).await.basis.version();

    let observed = log.head().await.unwrap();
    let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed).await.unwrap() else { panic!("expected an open head"); };
    let Some(Slot::Armed(armed)) = index.slots(roots, address.row()).await.unwrap().get(REACTION_PURPOSE) else { panic!("expected an armed reaction"); };
    let (roots, _) = index.stage_fire(roots, address.row().clone(), REACTION_PURPOSE, armed.event_id, 10_000).await.unwrap().unwrap();
    log.publish_row_deadline_fire(observed, roots).await.unwrap();

    let advance = adapter::Mutation::Reaction(ReactionMutation::Advance {
        interest: id, place: ADAPTER_PLACE.to_vec(), event: armed.event_id, through: first, lost: None,
    });
    let realm = CellName::try_from("cell".to_owned()).unwrap();
    let provenance = PermitProvenance::recorded(&realm, PermitProvenance::VERSION,
        AuthorityPosition::from_coordinates(1, [1; 32], [2; 16], 12).unwrap(),
        PermitOrigin::Configured { actor: TenantSelector::Local { realm: realm.clone(), subject: "handler".into(), incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) }, grant: [3; 32] },
    ).unwrap();
    let admitted = |submit: adapter::Submit| GuardedWrite::adapter_admitted(PRINCIPAL, submit, DecisionVisibility::unrestricted())
        .with_fence_actor(Some(FENCE_ACTOR)).with_permit_provenance(Some(provenance.clone())).unwrap();
    let gated = admitted(submission(&cell, &writer, 93, vec![], vec![put_value(b"derived", b"effect"), advance.clone()]));

    let unported = writer.apply_serial_transaction(&gated, TransactionOrder::Bound { epoch }, rtdb_tx::adapter::FreshPremises::NONE).await.err()
        .expect("a writer without the cell's authority withholds every gated arm");
    assert_eq!(unported.code, crate::errors::FIRING_AUTHORITY);

    writer.options.firing_authority = Some(Arc::new(Answering(SourceClass::Live)));
    let refused = writer.apply_serial_transaction(&gated, TransactionOrder::Bound { epoch }, rtdb_tx::adapter::FreshPremises::NONE).await.unwrap().into_receipt();
    assert!(matches!(&refused.outcome, Outcome::Refused { error } if error.is(&Kind::Conflict(ConflictKind::ReactionSourcesRetired))));
    assert!(refused.adapter.is_none(), "the frameless refusal records no adapter evidence");
    assert!(!refused.replayed);
    assert_eq!(adapter_rows(&writer).await, [(b"a".to_vec(), b"source".to_vec())], "no effect derived from a refused source publishes");
    let observed = log.head().await.unwrap();
    let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed).await.unwrap() else { panic!("expected an open head"); };
    assert!(index.slots(roots, address.row()).await.unwrap().get(REACTION_PURPOSE).is_some_and(|slot| slot.is_pending_event(armed.event_id)),
        "a non-keyed refusal leaves the wake pending");

    let replayed = writer.apply_serial_transaction(&gated, TransactionOrder::Bound { epoch }, rtdb_tx::adapter::FreshPremises::NONE).await.unwrap().into_receipt();
    assert!(replayed.replayed, "an exact retry replays the recorded refusal and never gates again");
    assert_eq!(replayed.outcome, refused.outcome);
    assert_eq!(replayed.basis, refused.basis);
    let rewritten = admitted(submission(&cell, &writer, 93, vec![], vec![put_value(b"other", b"effect"), advance.clone()]));
    let conflict = writer.apply_serial_transaction(&rewritten, TransactionOrder::Bound { epoch }, rtdb_tx::adapter::FreshPremises::NONE).await.unwrap().into_receipt();
    assert!(matches!(conflict.adapter, Some(Evidence::Unrecorded(Refusal::KeyConflict))),
        "another body under the refused key conflicts: {conflict:?}");

    let consumed = submission(&cell, &writer, 94, vec![], vec![advance]);
    assert!(matches!(submit(&mut writer, epoch, consumed).await.adapter, Some(Evidence::Applied { .. })),
        "a bare consume is not gated and passes the refused source");
    let observed = log.head().await.unwrap();
    let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed).await.unwrap() else { panic!("expected an open head"); };
    assert_eq!(index.member_progress(roots, &address).await.unwrap().map(|progress| progress.after()), Some(first),
        "the consume passes the member progress in its own commit");
}

#[tokio::test]
async fn a_gated_non_keyed_firing_over_admitted_sources_applies_only_when_every_source_is_live() {
    non_keyed_firing(false).await;
}

#[tokio::test]
async fn a_gated_non_keyed_firing_cannot_publish_after_its_source_is_erased() {
    non_keyed_firing(true).await;
}

async fn non_keyed_firing(erase_source: bool) {
    use crate::due::{DueReporter, DueSet, ReportPosition, RowDeadlineDue};
    use crate::writer::firing_gate::{SourceClass, test_support::Answering};
    use rtdb_domain::admission::{AuthorityPosition, PermitOrigin, PermitProvenance};
    use rtdb_domain::{names::CellName, tenant::TenantSelector};
    use rtdb_history::row_deadline::{REACTION_PURPOSE, Slot};
    use rtdb_log::deadline::RowDeadlineHead;
    use rtdb_row_deadlines::RowDeadlineIndex;
    use rtdb_store::register::Db;
    use rtdb_tx::transaction_api::settlement::Outcome;
    use rtdb_typed::submit::reaction::{ReactionAddress, ReactionInterest, ReactionMutation};
    use rtdb_value::error::{ConflictKind, Kind};

    struct Timers;
    impl DueReporter for Timers {
        fn report<'a>(&'a self, _: Uuid, _: ReportPosition, _: &'a DueSet) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn arm_row_deadline<'a>(&'a self, _: Uuid, _: &'a RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn record_fired_row_deadline<'a>(&'a self, _: Uuid, _: &'a crate::due::RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn reconcile_row_deadlines<'a>(&'a self, _: Uuid, _: crate::due::HeadRead<'a, crate::due::HeldDeadlines>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn row_deadlines_ended<'a>(&'a self, _: Uuid, _: &'a [crate::due::RowDeadlineDue], _: crate::due::HeadRead<'a, std::collections::BTreeSet<Uuid>>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn clear_ended_row_deadlines<'a>(
            &'a self, _: &'a str, _: Uuid, _: Option<&'a rtdb_log::DatabaseLog>,
            _: rtdb_log::deadline::CopyBasis<&'a rtdb_row_deadlines::ErasedPlaces>, _: &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
        ) -> futures::future::BoxFuture<'a, Result<rtdb_log::deadline::ReviewedCopies>> {
            Box::pin(async { Ok(rtdb_log::deadline::ReviewedCopies { left: rtdb_log::deadline::EndedCopies::Cleared, damaged: Default::default() }) })
        }
    }

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    writer.options.due_reporter = Some(Arc::new(Timers));
    let objects = writer.options.row_deadline_store.clone().unwrap();
    let memory = Arc::clone(&writer.options.memory);
    let log = cell.logs.observer(DATABASE);
    let index = RowDeadlineIndex::new(&objects, &memory, log.db.cell.as_str(), Db(DATABASE))
        .with_lineage(writer.head().snapshot().lineage_keys());
    let id = Uuid::from_u128(95);
    let table = adapter_table();
    let address = ReactionAddress::new(table.table_ref(), ADAPTER_PLACE, id).unwrap();
    let realm = CellName::try_from("cell".to_owned()).unwrap();
    let provenance = PermitProvenance::recorded(&realm, PermitProvenance::VERSION,
        AuthorityPosition::from_coordinates(1, [1; 32], [2; 16], 12).unwrap(),
        PermitOrigin::Configured { actor: TenantSelector::Local { realm: realm.clone(), subject: "handler".into(), incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) }, grant: [3; 32] },
    ).unwrap();
    let admitted = |submit: adapter::Submit| GuardedWrite::adapter_admitted(PRINCIPAL, submit, DecisionVisibility::unrestricted())
        .with_fence_actor(Some(FENCE_ACTOR)).with_permit_provenance(Some(provenance.clone())).unwrap();
    let enroll = submission(&cell, &writer, 95, vec![], vec![
        adapter::Mutation::Reaction(ReactionMutation::Enroll(ReactionInterest::new(id, table.clone(), None, None).unwrap())),
    ]);
    assert!(matches!(submit(&mut writer, epoch, enroll).await.adapter, Some(Evidence::Applied { .. })));
    let source = admitted(submission(&cell, &writer, 96, vec![], vec![put_unit(b"a", b"source", UNIT)]));
    let first = writer.apply_serial_transaction(&source, TransactionOrder::Bound { epoch }, rtdb_tx::adapter::FreshPremises::NONE).await.unwrap().into_receipt().basis.version();

    let observed = log.head().await.unwrap();
    let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed).await.unwrap() else { panic!("expected an open head"); };
    assert_eq!(index.member_progress(roots, &address).await.unwrap().map(|progress| progress.after()), Some(Version(first.0 - 1)),
        "a slot created fresh starts its member progress at the commit that created it");
    let Some(Slot::Armed(armed)) = index.slots(roots, address.row()).await.unwrap().get(REACTION_PURPOSE) else { panic!("expected an armed reaction"); };
    let (roots, _) = index.stage_fire(roots, address.row().clone(), REACTION_PURPOSE, armed.event_id, 10_000).await.unwrap().unwrap();
    log.publish_row_deadline_fire(observed, roots).await.unwrap();
    let advance = adapter::Mutation::Reaction(ReactionMutation::Advance {
        interest: id, place: ADAPTER_PLACE.to_vec(), event: armed.event_id, through: first, lost: None,
    });

    writer.options.firing_authority = Some(Arc::new(Answering(SourceClass::Withhold)));
    let withheld = admitted(submission(&cell, &writer, 97, vec![], vec![put_value(b"derived", b"effect"), advance.clone()]));
    let refusal = writer.apply_serial_transaction(&withheld, TransactionOrder::Bound { epoch }, rtdb_tx::adapter::FreshPremises::NONE).await.err()
        .expect("a lagging authority withholds");
    assert!(matches!(refusal.kind, Kind::Unavailable(_)), "a transient wait is never Forbidden: {refusal:?}");
    assert_eq!(adapter_rows(&writer).await, [(b"a".to_vec(), b"source".to_vec())]);

    writer.options.firing_authority = Some(Arc::new(Answering(SourceClass::Retire)));
    let revoked = admitted(submission(&cell, &writer, 98, vec![], vec![put_value(b"derived", b"effect"), advance.clone()]));
    let refused = writer.apply_serial_transaction(&revoked, TransactionOrder::Bound { epoch }, rtdb_tx::adapter::FreshPremises::NONE).await.unwrap().into_receipt();
    assert!(matches!(&refused.outcome, Outcome::Refused { error } if error.is(&Kind::Conflict(ConflictKind::ReactionSourcesRetired))));

    writer.options.firing_authority = Some(Arc::new(Answering(SourceClass::Live)));
    if erase_source {
        let erase = submission(&cell, &writer, 42, vec![], vec![erase_unit(UNIT)]);
        assert!(matches!(submit(&mut writer, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
    }
    let live = admitted(submission(&cell, &writer, 99, vec![], vec![put_value(b"derived", b"effect"), advance]));
    let applied = writer.apply_serial_transaction(&live, TransactionOrder::Bound { epoch }, rtdb_tx::adapter::FreshPremises::NONE).await.unwrap().into_receipt();
    if erase_source {
        assert!(matches!(&applied.outcome, Outcome::Refused { error } if error.is(&Kind::Conflict(ConflictKind::ReactionSourcesRetired))));
        assert!(adapter_rows(&writer).await.is_empty());
        return;
    }
    assert!(matches!(applied.adapter, Some(Evidence::Applied { .. })), "an all-live prefix judges the arm exactly as ungated");
    assert_eq!(adapter_rows(&writer).await,
        [(b"a".to_vec(), b"source".to_vec()), (b"derived".to_vec(), b"effect".to_vec())]);
}

/// A database whose place [`ADAPTER_PLACE`] one non-keyed reaction follows, with an authority that admits every source.
struct FollowedPlace {
    cell: Cell,
    writer: WriterCore,
    epoch: u64,
    commits: u128,
    table: rtdb_typed::model::TableName,
}

impl FollowedPlace {
    const REACTION: Uuid = Uuid::from_u128(121);

    async fn open() -> Self { Self::open_on(adapter_table(), Vec::new()).await }

    /// Follows the place in `table`, which `definition` defines first.
    async fn open_on(table: rtdb_typed::model::TableName, definition: Vec<adapter::Mutation>) -> Self {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let (writer, epoch) = writer_with_history(&cell).await;
        Self::follow(cell, writer, epoch, table, definition).await
    }

    /// As [`Self::open_on`], in the database that `writer` writes.
    async fn follow(
        cell: Cell, mut writer: WriterCore, epoch: u64, table: rtdb_typed::model::TableName, definition: Vec<adapter::Mutation>,
    ) -> Self {
        use crate::due::{DueReporter, DueSet, ReportPosition, RowDeadlineDue};
        use rtdb_typed::submit::reaction::{ReactionInterest, ReactionMutation};

        struct Timers;
        impl DueReporter for Timers {
            fn report<'a>(&'a self, _: Uuid, _: ReportPosition, _: &'a DueSet) -> futures::future::BoxFuture<'a, Result<()>> {
                Box::pin(async { Ok(()) })
            }
            fn arm_row_deadline<'a>(&'a self, _: Uuid, _: &'a RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> {
                Box::pin(async { Ok(()) })
            }
            fn record_fired_row_deadline<'a>(&'a self, _: Uuid, _: &'a crate::due::RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
            fn reconcile_row_deadlines<'a>(&'a self, _: Uuid, _: crate::due::HeadRead<'a, crate::due::HeldDeadlines>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
            fn row_deadlines_ended<'a>(&'a self, _: Uuid, _: &'a [crate::due::RowDeadlineDue], _: crate::due::HeadRead<'a, std::collections::BTreeSet<Uuid>>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
            fn clear_ended_row_deadlines<'a>(
                &'a self, _: &'a str, _: Uuid, _: Option<&'a rtdb_log::DatabaseLog>,
                _: rtdb_log::deadline::CopyBasis<&'a rtdb_row_deadlines::ErasedPlaces>, _: &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
            ) -> futures::future::BoxFuture<'a, Result<rtdb_log::deadline::ReviewedCopies>> {
                Box::pin(async { Ok(rtdb_log::deadline::ReviewedCopies { left: rtdb_log::deadline::EndedCopies::Cleared, damaged: Default::default() }) })
            }
        }

        writer.options.due_reporter = Some(Arc::new(Timers));
        writer.options.firing_authority = Some(Arc::new(
            crate::writer::firing_gate::test_support::Answering(crate::writer::firing_gate::SourceClass::Live)));
        let mut followed = Self { cell, writer, epoch, commits: 1_000, table };
        if !definition.is_empty() { followed.write(definition).await.unwrap(); }
        let enroll = ReactionMutation::Enroll(ReactionInterest::new(Self::REACTION, followed.table.clone(), None, None).unwrap());
        followed.write(vec![adapter::Mutation::Reaction(enroll)]).await.unwrap();
        followed
    }

    /// Orders `ops` under their own recorded admission and a fresh key, and answers the version that applied them.
    async fn write(&mut self, ops: Vec<adapter::Mutation>) -> Result<Version> {
        let submit = submission(&self.cell, &self.writer, 1, vec![], ops);
        let receipt = self.order(submit).await?;
        assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "{receipt:?}");
        Ok(receipt.basis.version())
    }

    /// Orders `submit` under its own recorded admission and a fresh key.
    async fn order(&mut self, mut submit: adapter::Submit) -> Result<Receipt> {
        use rtdb_domain::{admission::{AuthorityPosition, PermitOrigin, PermitProvenance}, names::CellName, tenant::{AccountIncarnation, TenantSelector}};

        self.commits += 1;
        submit.retry_key = rtdb_value::retry_identity::RetryIdentity::perpetual(self.commits.to_be_bytes()).unwrap();
        let realm = CellName::try_from("cell".to_owned())?;
        let actor = TenantSelector::Local { realm: realm.clone(), subject: "handler".into(), incarnation: AccountIncarnation::from_bytes([1; 16]) };
        let provenance = PermitProvenance::recorded(&realm, PermitProvenance::VERSION,
            AuthorityPosition::from_coordinates(1, [1; 32], [2; 16], 12)?, PermitOrigin::Configured { actor, grant: [3; 32] })?;
        let request = GuardedWrite::adapter_admitted(PRINCIPAL, submit, DecisionVisibility::unrestricted())
            .with_fence_actor(Some(FENCE_ACTOR)).with_permit_provenance(Some(provenance))?;
        let order = TransactionOrder::Bound { epoch: self.epoch };
        Ok(self.writer.apply_serial_transaction(&request, order, rtdb_tx::adapter::FreshPremises::NONE).await?.into_receipt())
    }

    /// Commits `count` changes of `place`, and answers the version of the last one.
    async fn change(&mut self, place: &[u8], count: usize) -> Version {
        let mut last = Version(0);
        for _ in 0..count {
            let mut put = put_value(b"a", b"source");
            let adapter::Mutation::Put { row, .. } = &mut put else { panic!("a put") };
            row.place = place.to_vec();
            last = self.write(vec![put]).await.unwrap();
        }
        last
    }

    /// Fires the armed wake of the followed place, and answers its event and the consumed position of the place.
    async fn fire(&self) -> (Uuid, Option<Version>) {
        use rtdb_typed::submit::reaction::ReactionAddress;

        self.fire_at(&ReactionAddress::new(self.table.table_ref(), ADAPTER_PLACE, Self::REACTION).unwrap()).await
    }

    /// As [`Self::fire`], for the wake at `address`. That of a whole enrollment has consumed no position.
    async fn fire_at(&self, address: &rtdb_typed::submit::reaction::ReactionAddress) -> (Uuid, Option<Version>) {
        use rtdb_history::row_deadline::{REACTION_PURPOSE, Slot};
        use rtdb_log::deadline::RowDeadlineHead;
        use rtdb_row_deadlines::RowDeadlineIndex;
        use rtdb_store::register::Db;
        use rtdb_typed::submit::reaction::ReactionAddress;

        let database = self.writer.options.database;
        let log = self.cell.logs.observer(database);
        let objects = self.writer.options.row_deadline_store.clone().unwrap();
        let index = RowDeadlineIndex::new(&objects, &self.writer.options.memory, log.db.cell.as_str(), Db(database))
            .with_lineage(self.writer.head().snapshot().lineage_keys());
        let observed = log.head().await.unwrap();
        let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed).await.unwrap() else { panic!("expected an open head"); };
        let after = if ReactionAddress::is_of_enrollment(&address.row().row_key) { None } else {
            index.member_progress(roots, address).await.unwrap().map(|progress| progress.after())
        };
        let Some(Slot::Armed(armed)) = index.slots(roots, address.row()).await.unwrap().get(REACTION_PURPOSE) else { panic!("expected an armed reaction"); };
        let (roots, _) = index.stage_fire(roots, address.row().clone(), REACTION_PURPOSE, armed.event_id, 1 << 40).await.unwrap().unwrap();
        log.publish_row_deadline_fire(observed, roots).await.unwrap();
        (armed.event_id, after)
    }

    /// Where the host of the pending `event` starts, if its cursor is complete through `host`.
    async fn start(&self, event: Uuid, host: Version) -> MemberStart {
        use rtdb_typed::{changes::WriterChangeCursor, submit::reaction::{MemberWake, ReactionAddress}};

        let address = ReactionAddress::new(self.table.table_ref(), ADAPTER_PLACE, Self::REACTION).unwrap();
        self.writer.member_start(&MemberWake { address, event, host: WriterChangeCursor::commit(host) }, PRINCIPAL).await.unwrap()
    }

    /// Consumes the place through `through` under the pending `event`, together with an effect, so the gate judges it.
    async fn consume(&mut self, event: Uuid, through: Version) -> Result<Version> {
        let mut effect = put_value(b"derived", b"effect");
        let adapter::Mutation::Put { row, .. } = &mut effect else { panic!("a put") };
        row.place = b"derived".to_vec();
        let advance = rtdb_typed::submit::reaction::ReactionMutation::Advance {
            interest: Self::REACTION, place: ADAPTER_PLACE.to_vec(), event, through, lost: None,
        };
        self.write(vec![effect, adapter::Mutation::Reaction(advance)]).await
    }
}

/// A keyed reaction over two lanes of the column `value`, whose row had a value of the lower lane, was deleted and has one of the
/// upper lane.
struct TwoValues(FollowedPlace);

impl TwoValues {
    const REACTION: Uuid = Uuid::from_u128(122);
    const UPPER: u32 = 1 << 31;

    async fn open() -> Self {
        use rtdb_typed::{changes::{KeySelector, lanes::LaneCount}, submit::reaction::{ReactionInterest, ReactionMutation}};

        let mut followed = FollowedPlace::open().await;
        let [lower, upper] = Self::values(&followed.writer);
        let interest = ReactionInterest::new_keyed(
            Self::REACTION, adapter_table(), None, KeySelector::DeclaredColumn("value".into()), LaneCount::try_from(2).unwrap(),
        ).unwrap();
        followed.write(vec![adapter::Mutation::Reaction(ReactionMutation::Enroll(interest))]).await.unwrap();
        followed.write(vec![put_unit(b"a", &lower, UNIT)]).await.unwrap();
        followed.write(vec![delete(b"a")]).await.unwrap();
        followed.write(vec![put_unit(b"a", &upper, OTHER_UNIT)]).await.unwrap();
        Self(followed)
    }

    /// A value of the column with a coordinate in the lower half of the hash range, and one with a coordinate in the upper half.
    fn values(writer: &WriterCore) -> [Vec<u8>; 2] {
        use rtdb_typed::{changes::DeclaredReactionKey, model::{Row, ValidTime, Value as Cell}};

        let key = DeclaredReactionKey::bind(&adapter_definition(), "value").unwrap();
        let head = writer.head();
        let coordinate = |value: &[u8]| {
            let row = Row {
                place: ADAPTER_PLACE.to_vec(), id: b"a".to_vec(), units: Default::default(), valid: ValidTime::ALWAYS, expires: None,
                columns: [("value".to_owned(), Cell::Binary(value.to_vec()))].into(),
            };
            head.snapshot().lineage_keys().change_column_coordinate(&adapter_table().table_ref(), "value", &key.encode_row(&row).unwrap())
        };
        [false, true].map(|upper| (0..=u8::MAX).map(|byte| vec![byte])
            .find(|value| (coordinate(value) >= Self::UPPER) == upper).expect("a value in each half"))
    }

    /// Fires every armed wake, and gives the pending lanes by the start of their range, each with the version it stands at.
    async fn firings(&self) -> Vec<(rtdb_typed::changes::lanes::LaneGuard, Uuid, Version)> {
        use rtdb_history::row_deadline::{REACTION_PURPOSE, Slot};
        use rtdb_log::deadline::RowDeadlineHead;
        use rtdb_row_deadlines::RowDeadlineIndex;
        use rtdb_store::register::Db;
        use rtdb_typed::submit::reaction::ReactionFiring;

        let writer = &self.0.writer;
        let database = writer.options.database;
        let log = self.0.cell.logs.observer(database);
        let objects = writer.options.row_deadline_store.clone().unwrap();
        let index = RowDeadlineIndex::new(&objects, &writer.options.memory, log.db.cell.as_str(), Db(database))
            .with_lineage(writer.head().snapshot().lineage_keys());
        let observed = log.head().await.unwrap();
        let RowDeadlineHead::Open(before) = log.read_row_deadline_head(&observed).await.unwrap() else { panic!("expected an open head"); };
        let (mut roots, mut pending) = (before, Vec::new());
        for (row, slots) in index.all_slots(roots).await.unwrap() {
            let Some(slot) = slots.get(REACTION_PURPOSE) else { continue };
            let event = slot.schedule().event_id;
            let Some(firing) = ReactionFiring::new(row.table.clone(), &row.row_key, event) else { continue };
            if matches!(slot, Slot::Armed(_)) {
                roots = index.stage_fire(roots, row, REACTION_PURPOSE, event, 1 << 40).await.unwrap().unwrap().0;
            }
            pending.push(firing);
        }
        if roots != before { log.publish_row_deadline_fire(observed, roots).await.unwrap(); }
        let at = writer.head().cut().basis.version();
        let mut lanes = Vec::new();
        for firing in pending {
            let lane = index.reaction_firing_lane(roots, &firing, PRINCIPAL, at).await.unwrap().lane;
            lanes.push((lane.guard(), firing.event(), lane.retained_after().version()));
        }
        lanes.sort_by_key(|(guard, ..)| guard.start);
        lanes
    }

    async fn woken(&self) -> Vec<u32> { self.firings().await.into_iter().map(|(guard, ..)| guard.start).collect() }

    /// A table that no reaction follows.
    fn quiet_table() -> rtdb_typed::model::TableName { rtdb_typed::model::TableName::new("app", "quiet").unwrap() }

    /// Both lanes with every change consumed, and the last version that they consumed.
    async fn consumed() -> (Self, Version) {
        let mut rows = Self::open().await;
        let quiet = rtdb_typed::model::TableDef { table: Self::quiet_table(), ..adapter_definition() };
        let written = rows.0.write(vec![adapter::Mutation::Define(quiet)]).await.unwrap();
        rows.advance(0, written).await;
        rows.advance(Self::UPPER, written).await;
        assert!(rows.woken().await.is_empty());
        (rows, written)
    }

    /// Commits `count` rows of [`Self::quiet_table`], and answers the last version.
    async fn quiet(&mut self, count: u8) -> Version {
        let mut last = self.0.writer.head().cut().basis.version();
        for id in 0..count {
            let mut put = put_value(&[b'q', id], b"quiet");
            let adapter::Mutation::Put { table, .. } = &mut put else { panic!("a put") };
            *table = Self::quiet_table();
            last = self.0.write(vec![put]).await.unwrap();
        }
        last
    }

    async fn advance(&mut self, start: u32, through: Version) {
        use rtdb_typed::{changes::{WriterChangeCursor, lanes::LaneCommit}, submit::reaction::{ReactionLaneMutation, ReactionMutation}};

        let (lane, firing, _) = self.firings().await.into_iter().find(|(guard, ..)| guard.start == start).expect("a pending wake");
        let commit = LaneCommit::Advance { lane, firing, through: WriterChangeCursor::commit(through), lost: None };
        self.0.write(vec![adapter::Mutation::Reaction(ReactionMutation::Lane(ReactionLaneMutation {
            reaction: Self::REACTION, place: ADAPTER_PLACE.to_vec(), commit,
        }))]).await.unwrap();
    }
}

#[tokio::test]
async fn an_erase_of_a_row_that_had_two_key_values_wakes_each_lane_until_its_frontier_passes_it() {
    let mut rows = TwoValues::open().await;
    let written = rows.0.writer.head().cut().basis.version();
    assert_eq!(rows.woken().await, [0, TwoValues::UPPER]);
    rows.advance(0, written).await;
    assert_eq!(rows.woken().await, [TwoValues::UPPER]);

    let erased = rows.0.write(vec![erase_unit(UNIT)]).await.unwrap();
    assert_eq!(rows.woken().await, [0, TwoValues::UPPER], "one lane had consumed the delete and the other had not");
    rows.advance(TwoValues::UPPER, written).await;
    assert_eq!(rows.woken().await, [0, TwoValues::UPPER], "the lane consumed its change, and the erase is still to be told");
    rows.advance(0, erased).await;
    rows.advance(TwoValues::UPPER, erased).await;
    assert!(rows.woken().await.is_empty(), "nothing is owed past the erase");
}

#[tokio::test]
async fn an_erase_of_a_row_that_kept_its_key_value_wakes_its_lane_alone() {
    let mut rows = TwoValues::open().await;
    let written = rows.0.writer.head().cut().basis.version();
    rows.advance(0, written).await;
    rows.advance(TwoValues::UPPER, written).await;
    rows.0.write(vec![erase_unit(OTHER_UNIT)]).await.unwrap();
    assert_eq!(rows.woken().await, [TwoValues::UPPER]);
}

/// An idle lane held the history from its last change on, so the floor of a busy database never passed it.
#[tokio::test]
async fn the_floor_passes_a_quiet_reaction_and_its_next_wake_sees_exactly_its_own_change() {
    let (mut rows, written) = TwoValues::consumed().await;
    let quiet = rows.quiet(5).await;
    let raised = rows.0.writer.raise_floor(quiet.0).await.unwrap();
    assert!(quiet > written);
    assert_eq!((raised.raised_to, raised.clamp), (quiet.0, None), "a reaction that is owed nothing holds nothing");

    let [_, upper] = TwoValues::values(&rows.0.writer);
    let changed = rows.0.write(vec![put_unit(b"a", &upper, OTHER_UNIT)]).await.unwrap();
    let pending = rows.firings().await;
    assert_eq!(pending.iter().map(|(guard, _, after)| (guard.start, *after)).collect::<Vec<_>>(),
        [(TwoValues::UPPER, Version(changed.0 - 1))]);
    let later = rows.quiet(2).await;
    let held = rows.0.writer.raise_floor(later.0).await.unwrap();
    assert_eq!(held.raised_to, changed.0 - 1, "the woken lane holds from its own change on");
    // No history is lost to it, so it states no loss.
    rows.advance(TwoValues::UPPER, changed).await;
    assert!(rows.woken().await.is_empty());
}

#[tokio::test]
async fn a_second_change_leaves_a_woken_lane_before_the_first_one() {
    let (mut rows, _) = TwoValues::consumed().await;
    rows.quiet(2).await;
    let [_, upper] = TwoValues::values(&rows.0.writer);
    let first = rows.0.write(vec![put_unit(b"a", &upper, OTHER_UNIT)]).await.unwrap();
    rows.quiet(2).await;
    rows.0.write(vec![put_unit(b"b", &upper, OTHER_UNIT)]).await.unwrap();
    let pending = rows.firings().await;
    assert_eq!(pending.iter().map(|(_, _, after)| *after).collect::<Vec<_>>(), [Version(first.0 - 1)]);
}

#[tokio::test]
async fn a_restore_between_two_wakes_leaves_the_lane_where_it_stood() {
    let (mut rows, written) = TwoValues::consumed().await;
    let time = rows.0.writer.head().cut().system_time;
    rows.quiet(2).await;
    rows.0.cell.reach(time.0 + 10_000);
    rows.0.writer.forks().restore_to(time).await.unwrap();
    let [_, upper] = TwoValues::values(&rows.0.writer);
    rows.0.write(vec![put_unit(b"a", &upper, OTHER_UNIT)]).await.unwrap();
    let pending = rows.firings().await;
    assert_eq!(pending.iter().map(|(guard, _, after)| (guard.start, *after)).collect::<Vec<_>>(), [(TwoValues::UPPER, written)]);
}

/// The restore undoes the wake that the erase gave, and the erase stays, so the lanes would keep what they derived from the row.
#[tokio::test]
async fn a_restore_below_an_erase_wakes_each_lane_that_consumed_the_row() {
    for erases in [false, true] {
        let (mut rows, written) = TwoValues::consumed().await;
        let time = rows.0.writer.head().cut().system_time;
        if erases {
            let erased = rows.0.write(vec![erase_unit(UNIT)]).await.unwrap();
            rows.advance(0, erased).await;
            rows.advance(TwoValues::UPPER, erased).await;
        } else {
            rows.quiet(2).await;
        }
        assert!(rows.woken().await.is_empty());
        rows.0.cell.reach(time.0 + 10_000);
        rows.0.writer.forks().restore_to(time).await.unwrap();

        let pending = rows.firings().await;
        let expected = if erases { vec![(0, written), (TwoValues::UPPER, written)] } else { Vec::new() };
        assert_eq!(pending.iter().map(|(guard, _, after)| (guard.start, *after)).collect::<Vec<_>>(), expected);
    }
}

/// The same for a reaction without a key, where the restore finds the database parked.
#[tokio::test]
async fn a_parked_restore_below_an_erase_wakes_the_reaction_of_the_row() {
    use rtdb_history::{lineage::restore::RestoreScopeChange, row_deadline::{REACTION_PURPOSE, Slot}};
    use rtdb_log::deadline::RowDeadlineHead;
    use rtdb_row_deadlines::RowDeadlineIndex;
    use rtdb_store::register::Db;
    use rtdb_typed::submit::reaction::ReactionAddress;
    use rtdb_value::coord::TerminalCut;

    let cell = Cell::new();
    let (log, mut writer, _) = super::seated::restorable(&cell).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    cell.at(1_000);
    let first = vec![adapter::Mutation::Define(adapter_definition()), put_unit(b"a", b"private", UNIT)];
    // The reaction is enrolled after the row was written, so nothing is pending at the cut.
    let mut followed = FollowedPlace::follow(cell, writer, epoch, adapter_table(), first).await;
    let kept = followed.writer.head().cut();
    followed.write(vec![erase_unit(UNIT)]).await.unwrap();
    let FollowedPlace { cell, mut writer, table, .. } = followed;
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let base = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    drop(writer);

    let observed = log.observe_head().await.unwrap();
    let scope = RestoreScopeChange {
        database: DATABASE.into_bytes(), retry_digest: [7; 32], kept_database: None,
        predecessor_epoch: observed.writer_epoch.0, successor_epoch: base.version.0 + 1,
        pool: log.db.pool.name.as_str().into(), cell: log.db.cell.as_str().into(), cut_time_micros: None, proof: None,
    };
    let to = TerminalCut { position: kept.basis.position(), time_micros: Some(kept.system_time.0) };
    let mut restorer = cell.storage.recorded_reader_state_at_head(log.clone(), base.clone()).await.unwrap();
    restorer.options.due_reporter = Some(Arc::new(SilentTimers));
    let (shown, _) = restorer.forks().restore_cold_cut(&log, to, base.version, scope, None, None).await.unwrap();

    let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&shown).await.unwrap() else { panic!("expected an open head"); };
    let index = RowDeadlineIndex::new(restorer.options.row_deadline_store.as_ref().unwrap(), &restorer.options.memory, log.db.cell.as_str(), Db(DATABASE));
    let address = ReactionAddress::new(table.table_ref(), ADAPTER_PLACE, FollowedPlace::REACTION).unwrap();
    let slots = index.slots(roots, address.row()).await.unwrap();
    assert!(matches!(slots.get(REACTION_PURPOSE), Some(Slot::Armed(_))), "the erase took the row that the reaction could see at the cut");
}

/// The place has no series left after the erase, so the restore cannot name it. It tells the enrollment, whose host learns the
/// version from the lookup and settles exactly that, beside what it rebuilt.
#[tokio::test]
async fn a_restore_below_an_erase_tells_the_enrollment_of_a_place_that_nothing_names() {
    use rtdb_typed::{
        changes::{LossReason, LostHistory, WriterChangeCursor}, instant::{Edit, Op, Sample},
        model::{ColumnDef, ColumnType, TableDef, TableName, ValidMode},
        submit::reaction::{MemberWake, ReactionAddress, ReactionMutation},
    };

    let samples = TableName::new("app", "samples").unwrap();
    let define = adapter::Mutation::Define(TableDef {
        table: samples.clone(), valid_mode: ValidMode::Instant, expires: true,
        columns: ["value", "label"].map(|name| ColumnDef {
            name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
        }).into(), indexes: vec![], place_by: None, domain: None,
    });
    let mut followed = FollowedPlace::open_on(samples.clone(), vec![define]).await;
    let sample = followed.write(vec![adapter::Mutation::InstantSeries(Edit {
        table: samples.clone(), place: ADAPTER_PLACE.to_vec(), series_id: b"s".to_vec(), label: ADAPTER_PLACE.to_vec(), key_payload: vec![],
        op: Op::Put(Sample {
            at_micros: 4, accepted_micros: None, expires_after_micros: None, expires_micros: None, value: b"v".to_vec(),
            label: ADAPTER_PLACE.to_vec(), units: [UNIT.to_vec()].into(),
        }),
    })]).await.unwrap();
    let (event, _) = followed.fire().await;
    followed.consume(event, sample).await.unwrap();
    let time = followed.writer.head().cut().system_time;
    followed.write(vec![erase_unit(UNIT)]).await.unwrap();
    followed.cell.reach(time.0 + 10_000);
    followed.writer.forks().restore_to(time).await.unwrap();

    let address = ReactionAddress::of_enrollment(samples.table_ref(), FollowedPlace::REACTION).unwrap();
    let (event, _) = followed.fire_at(&address).await;
    let wake = MemberWake { address, event, host: WriterChangeCursor::commit(sample) };
    let refused = followed.writer.member_start(&wake, PRINCIPAL).await.unwrap_err();
    let owed = LostHistory::of_anomaly(&refused).expect("the lookup names the loss");
    assert_eq!(owed.reason, LossReason::Erased);
    let settle = |through| vec![put_value(b"derived", b"rebuilt"), adapter::Mutation::Reaction(ReactionMutation::Advance {
        interest: FollowedPlace::REACTION, place: Vec::new(), event, through,
        lost: Some(LostHistory { through, reason: LossReason::Erased }),
    })];
    let refused = followed.write(settle(Version(owed.through.0 - 1))).await.unwrap_err();
    assert_eq!(LostHistory::of_anomaly(&refused), Some(owed), "another version settles nothing");
    followed.write(settle(owed.through)).await.unwrap();
    assert!(followed.write(settle(owed.through)).await.is_err(), "a loss is settled once");
}

/// The gate counted the versions of the whole database, so the next change of a quiet place was refused on every retry.
#[tokio::test]
async fn a_firing_passes_after_more_quiet_versions_than_the_gate_takes_changes() {
    let mut followed = FollowedPlace::open().await;
    let first = followed.change(ADAPTER_PLACE, 1).await;
    let (event, _) = followed.fire().await;
    followed.consume(event, first).await.unwrap();

    let limit = rtdb_typed::changes::ChangeLimits::default().event_limit();
    let quiet = followed.change(b"elsewhere", limit + 1).await;
    let second = followed.change(ADAPTER_PLACE, 1).await;
    let (event, after) = followed.fire().await;
    assert_eq!(after, Some(first));
    // A page can end before the change that woke the place. It holds no source, and the wake is armed again.
    followed.consume(event, quiet).await.unwrap();
    let (event, after) = followed.fire().await;
    assert_eq!(after, Some(quiet));
    let stale = followed.consume(event, quiet).await.unwrap_err();
    assert_eq!(stale.code, crate::errors::ROW_DEADLINE_EDIT, "a cursor that consumes no version stays refused");
    assert_eq!(stale.remedy(), None);
    let ahead = followed.consume(event, Version(quiet.0 + 1_000)).await.unwrap_err();
    assert_eq!(ahead.code, crate::errors::ROW_DEADLINE_EDIT);
    assert_eq!(ahead.remedy(), Some(rtdb_value::error::Remedy::CutPastHead { greatest: None }));
    followed.consume(event, second).await.unwrap();
}

#[tokio::test]
async fn a_firing_over_more_changes_than_the_limit_passes_in_parts() {
    let mut followed = FollowedPlace::open().await;
    let limit = rtdb_typed::changes::ChangeLimits::default().event_limit();
    let full = followed.change(ADAPTER_PLACE, limit).await;
    let last = followed.change(ADAPTER_PLACE, 1).await;
    let (event, _) = followed.fire().await;
    let refused = followed.consume(event, last).await.unwrap_err();
    assert!(refused.is(&Kind::Incorrect(rtdb_value::error::IncorrectKind::LimitExceeded(rtdb_value::error::LimitKind::RowCount))), "{refused:?}");
    followed.consume(event, full).await.unwrap();
    let (event, after) = followed.fire().await;
    assert_eq!(after, Some(full), "the next part starts where this one ended");
    followed.consume(event, last).await.unwrap();
}

/// No series edit is a row effect, so the reaction never woke, and the gate refused every firing over the table.
#[tokio::test]
async fn a_reaction_on_an_instant_series_wakes_and_its_firing_passes_until_an_erase_takes_a_sample() {
    use rtdb_typed::{instant::{Edit, Op, Sample}, model::{ColumnDef, ColumnType, TableDef, TableName, ValidMode}};

    let samples = TableName::new("app", "samples").unwrap();
    let define = adapter::Mutation::Define(TableDef {
        table: samples.clone(), valid_mode: ValidMode::Instant, expires: true,
        columns: ["value", "label"].map(|name| ColumnDef {
            name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
        }).into(), indexes: vec![], place_by: None, domain: None,
    });
    let edit = |place: &[u8], op| vec![adapter::Mutation::InstantSeries(Edit {
        table: samples.clone(), place: place.to_vec(), series_id: b"s".to_vec(), label: place.to_vec(), key_payload: vec![], op,
    })];
    let put = |place: &[u8], at_micros| edit(place, Op::Put(Sample {
        at_micros, accepted_micros: None, expires_after_micros: None, expires_micros: None, value: b"v".to_vec(),
        label: place.to_vec(), units: [UNIT.to_vec()].into(),
    }));
    let mut followed = FollowedPlace::open_on(samples.clone(), vec![define]).await;
    let first = followed.write(put(ADAPTER_PLACE, 4)).await.unwrap();
    followed.write(put(b"elsewhere", 4)).await.unwrap();
    let last = followed.write(edit(ADAPTER_PLACE, Op::Span { from: 1, to: Some(3) })).await.unwrap();
    let (event, after) = followed.fire().await;
    assert_eq!(after, Some(Version(first.0 - 1)));
    followed.consume(event, last).await.unwrap();

    let next = followed.write(put(ADAPTER_PLACE, 5)).await.unwrap();
    let (event, after) = followed.fire().await;
    assert_eq!(after, Some(last));
    followed.write(vec![erase_unit(UNIT)]).await.unwrap();
    let head = followed.writer.head();
    let consume = submission(&followed.cell, &followed.writer, 1, vec![], vec![
        put_value(b"derived", b"late"),
        adapter::Mutation::Reaction(rtdb_typed::submit::reaction::ReactionMutation::Advance {
            interest: FollowedPlace::REACTION, place: ADAPTER_PLACE.to_vec(), event, through: next, lost: None,
        }),
    ]);
    let receipt = followed.order(consume).await.unwrap();
    assert!(matches!(&receipt.outcome, Outcome::Refused { error } if error.is(&Kind::Conflict(ConflictKind::ReactionSourcesRetired))),
        "nothing derived from an erased sample publishes: {receipt:?}");
    assert!(head.meta.instant_series().events.contains_key(&next));
}

/// The erase edits no series, so the place slept until its next edit and kept what it had derived from the sample.
#[tokio::test]
async fn an_erase_of_a_consumed_sample_wakes_the_reaction_and_the_next_firing_passes() {
    use rtdb_typed::{instant::{Edit, Op, Sample}, model::{ColumnDef, ColumnType, TableDef, TableName, ValidMode}};

    let samples = TableName::new("app", "samples").unwrap();
    let define = adapter::Mutation::Define(TableDef {
        table: samples.clone(), valid_mode: ValidMode::Instant, expires: true,
        columns: ["value", "label"].map(|name| ColumnDef {
            name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
        }).into(), indexes: vec![], place_by: None, domain: None,
    });
    let put = |at_micros| vec![adapter::Mutation::InstantSeries(Edit {
        table: samples.clone(), place: ADAPTER_PLACE.to_vec(), series_id: b"s".to_vec(), label: ADAPTER_PLACE.to_vec(), key_payload: vec![],
        op: Op::Put(Sample {
            at_micros, accepted_micros: None, expires_after_micros: None, expires_micros: None, value: b"v".to_vec(),
            label: ADAPTER_PLACE.to_vec(), units: [UNIT.to_vec()].into(),
        }),
    })];
    let mut followed = FollowedPlace::open_on(samples.clone(), vec![define]).await;
    let sample = followed.write(put(4)).await.unwrap();
    let (event, _) = followed.fire().await;
    followed.consume(event, sample).await.unwrap();

    let erase = followed.write(vec![erase_unit(UNIT)]).await.unwrap();
    let (event, after) = followed.fire().await;
    assert_eq!(after, Some(sample));
    // The range holds no edit, so the handler may write what it rebuilt.
    followed.consume(event, erase).await.unwrap();
}

/// transaction.allium: a batch names the label of every sample that it erases, or the position that a reader of the label
/// counts would name two snapshots. (Unrun.)
#[tokio::test]
async fn an_erase_names_the_labels_of_the_samples_that_it_removes() {
    use rtdb_typed::{instant::{Edit, Op, Sample}, model::{ColumnDef, ColumnType, TableDef, TableName, ValidMode}};

    let samples = TableName::new("app", "samples").unwrap();
    let define = adapter::Mutation::Define(TableDef {
        table: samples.clone(), valid_mode: ValidMode::Instant, expires: true,
        columns: ["value", "label"].map(|name| ColumnDef {
            name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
        }).into(), indexes: vec![], place_by: None, domain: None,
    });
    let put = |series: &[u8], label: &[u8], unit: &[u8]| adapter::Mutation::InstantSeries(Edit {
        table: samples.clone(), place: ADAPTER_PLACE.to_vec(), series_id: series.to_vec(), label: label.to_vec(), key_payload: vec![],
        op: Op::Put(Sample {
            at_micros: 4, accepted_micros: None, expires_after_micros: None, expires_micros: None, value: b"v".to_vec(),
            label: label.to_vec(), units: [unit.to_vec()].into(),
        }),
    });
    let mut followed = FollowedPlace::open_on(samples.clone(), vec![define]).await;
    followed.write(vec![put(b"a", b"left", UNIT), put(b"b", b"right", UNIT), put(b"c", b"kept", b"unit/of-another-subject")]).await.unwrap();
    let erase = followed.write(vec![erase_unit(UNIT)]).await.unwrap();
    assert_eq!(batch_labels(&followed.writer).await[&erase.0], named_labels(&followed.writer, [b"left".to_vec(), b"right".to_vec()]));
}

/// A reaction of the fork copied a row that the fork inherits, and the parent erases it. No record of the fork names the
/// row, so the mask of the erase wakes the reaction. The mask writes no batch, and the woken reaction still consumes it, on a
/// fork where nothing else happens.
#[tokio::test(start_paused = true)]
async fn an_erase_that_a_fork_inherits_wakes_its_reaction_and_the_next_firing_passes() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    for changed in [false, true] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let (mut root, root_epoch) = writer_with_history(&cell).await;
        let inherited = submission(&cell, &root, 1, vec![], vec![put_unit(b"subject", b"erased", UNIT)]);
        submit(&mut root, root_epoch, inherited).await;
        let (fork, epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
        let mut followed = FollowedPlace::follow(cell, fork, epoch, adapter_table(), Vec::new()).await;
        if changed {
            // The erased version is no longer the visible one, and the reaction may still keep it.
            let ended = followed.write(vec![delete(b"subject")]).await.unwrap();
            let (event, _) = followed.fire().await;
            followed.consume(event, ended).await.unwrap();
        }

        end_idle_hold(&followed.writer).await;
        let erase = submission(&followed.cell, &root, 2, vec![], vec![erase_unit(UNIT)]);
        assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
        let position = newest_erase(&root, DATABASE).await;
        assert!(followed.writer.apply_lineage_masks().await.unwrap());
        let mask = followed.writer.head().meta.erase_on_history(DATABASE.into_bytes(), position).expect("the mask is recorded");
        assert!(followed.writer.head().cut().basis.version() < mask, "the mask writes no batch");

        let (event, _) = followed.fire().await;
        followed.consume(event, mask).await.unwrap();
        assert!(!followed.writer.apply_lineage_masks().await.unwrap(), "one mask wakes once");
    }
}

/// Retires the entry of the erase at `position` of the root [`DATABASE`], as the collection does once the receipt has settled.
async fn retire_erase(cell: &Cell, domain: &str, position: u64) {
    use std::{collections::BTreeMap, time::Duration};
    use rtdb_erase_ledger::{erase_ledger, purge_archive::ArchivedPurge, retirement::{self, EnabledRetirement, Windows}};
    use rtdb_typed::purge::{DurableSettlement, MemberDischarge, PurgeEvidence, StoreSurface, SurfaceLine, SurfaceState, destroyed_log_line};
    use rtdb_value::coord::{Cut, DatabaseId, TimedCut};

    let (entry, subjects) = erase_ledger::subjects(&cell.store, domain, DATABASE, position).await.unwrap();
    let erased = TimedCut { basis: Cut::new(DATABASE.into_bytes(), position), system_time: entry.t_e };
    let issuer = DatabaseId::from_uuid(DATABASE);
    let mut members: BTreeMap<_, _> = entry.scope().into_iter()
        .map(|member| (DatabaseId::from_uuid(member), MemberDischarge::ClearAt(position))).collect();
    members.insert(issuer, MemberDischarge::CoveredThrough(position));
    let databases: Vec<_> = [issuer].into_iter().chain(members.keys().copied().filter(|member| *member != issuer)).collect();
    let settled = entry.t_e;
    let surfaces = StoreSurface::BASE.into_iter().map(|surface| match surface {
        StoreSurface::Log => destroyed_log_line(erased, [5; 32], [4; 32], &databases, settled),
        StoreSurface::Objects | StoreSurface::Backups => SurfaceLine {
            surface, state: SurfaceState::Punctured, deleted: 0, punctured: u64::from(surface == StoreSurface::Objects), digest: [3; 32],
            settled: Some(settled),
        },
        _ => SurfaceLine { surface, state: SurfaceState::Deleted, deleted: 0, punctured: 0, digest: [3; 32], settled: Some(settled) },
    }).collect();
    let archive = ArchivedPurge {
        recovery_bucket: entry.recovery_bucket.clone(), erase_ordinals: entry.erase_ordinals.clone(),
        held_losses: entry.held_losses.clone(), erased, requested_at: entry.requested_at,
        observed: settled, target: settled, erase_by: entry.erase_by,
        evidence: PurgeEvidence {
            surfaces, key_posture: [4; 32], databases, held: 0, audit: [5; 32], kept_totals: entry.kept_totals.clone(),
            durable_settlement: Some(DurableSettlement { members, key_shredded_positions: [position].into() }),
            family_mask_digest: Some(erase_ledger::family_mask_digest(DATABASE, &entry.units, &subjects)),
            log_holds: Vec::new(), lost_regions: Vec::new(), key_home: None, retired: None,
        },
    };
    let second = Duration::from_secs(1);
    let enabled = EnabledRetirement::for_test(Windows { witness: second, decision: second, skew: second });
    let late = entry.inflight().unwrap().duration() + 10 * second;
    cell.reach(entry.t_e.0 + i64::try_from(late.as_micros()).unwrap());
    let now = cell.keeper_time(DATABASE).witness().await.unwrap();
    let previous = retirement::frontier(&cell.store, domain, DATABASE).await.unwrap();
    let eligible = retirement::retire_through(DATABASE, position, &entry, &subjects, Some(&archive), enabled, now, previous)
        .expect("the erase has settled and its windows are over");
    retirement::publish(&cell.store, domain, eligible).await.unwrap();
}

/// A root that was restored to a cut before two erases of 64 units each. It holds no marker of them, so once an entry has retired
/// only the runs of closed units know its units.
struct ClosedBehind {
    cell: Cell,
    root: WriterCore,
    epoch: u64,
    /// The entries of both erases, by number.
    erases: [u64; 2],
}

impl ClosedBehind {
    fn unit(erase: usize, number: usize) -> Vec<u8> { format!("unit/{erase}/{number}").into_bytes() }

    async fn open() -> Self {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let (mut root, epoch) = writer_with_history(&cell).await;
        let kept = submission(&cell, &root, 1, vec![], vec![put_value(b"kept", b"value")]);
        let kept = submit(&mut root, epoch, kept).await;
        let mut erases = [0; 2];
        for (erase, position) in erases.iter_mut().enumerate() {
            let units = (0..64).map(|number| Self::unit(erase, number)).collect();
            let erased = adapter::Mutation::Erase(adapter::EraseUnits { units, permit: [7; 32], hold: None, requested_at: None });
            let erased = submission(&cell, &root, 2 + u8::try_from(erase).unwrap(), vec![], vec![erased]);
            assert!(matches!(submit(&mut root, epoch, erased).await.adapter, Some(Evidence::Applied { .. })));
            *position = newest_erase(&root, DATABASE).await;
        }
        root.forks().restore_to(kept.system_time).await.unwrap();
        Self { cell, root, epoch, erases }
    }

    /// Writes the units of the first erases, through `erase`, into a run and retires its entry, as the collection does.
    async fn retire(&mut self, erase: usize) {
        use rtdb_erase_ledger::{closed_units, settled::Settled};

        let (store, domain, position) = (&self.cell.store, self.root.options.domain.clone(), self.erases[erase]);
        let keys = Arc::new(rtdb_unit_store::keyrings::PublicationKeys::new(
            Arc::clone(store.keys()), rtdb_keys::names::LineageId(DATABASE.into_bytes())));
        let marking = store.sealing(Arc::clone(&keys), rtdb_unit_store::publication::UploadTag::erase_job(Arc::clone(store), DATABASE, 0));
        let settled = Settled { through: position, entries: erase as u64 + 1 };
        closed_units::close(store, &keys, &marking, &domain, DATABASE, settled, true).await.unwrap();
        retire_erase(&self.cell, &domain, position).await;
        self.root.erasure_work().refresh_ledgers_now().await.unwrap();
    }

    fn masks(&self) -> Arc<rtdb_fold_core::erasure::LineageErasures> {
        Arc::clone(self.root.erasure_reader.reading().unwrap().erasures())
    }

    /// Units that no erase closed and that a filter admits all the same.
    fn admitted_by_mistake(&self) -> impl Iterator<Item = Vec<u8>> + use<> {
        let masks = self.masks();
        (0_u64..).map(|number| format!("unit/open/{number}").into_bytes()).filter(move |unit| {
            masks.closes(&rtdb_value::unit_digest::UnitDigest::of(unit).0) == rtdb_fold_core::erasure::Closes::Ask
        })
    }

    async fn attempt(&mut self, request: &adapter::Submit) -> Result<Receipt> {
        self.root.writes().adapter_submit(self.epoch, PRINCIPAL, request.clone(), DecisionVisibility::unrestricted()).await
    }

    /// Sends `request` until it is decided, as a caller does who is told to come back.
    async fn repeat(&mut self, request: &adapter::Submit) -> Receipt {
        for _ in 0..1_000 {
            match self.attempt(request).await {
                Err(refused) if refused.code == rtdb_erase_ledger::errors::ERASES_NOT_KNOWN => tokio::task::yield_now().await,
                decided => return decided.unwrap(),
            }
        }
        panic!("the repeats never end");
    }

    fn put(&self, retry: u8, guards: Vec<Guard>, unit: &[u8]) -> adapter::Submit {
        submission(&self.cell, &self.root, retry, guards, vec![put_unit(&[retry], b"late", unit)])
    }
}

/// Unrun. No decision reads the page in its turn. The first refusal is the same for a closed unit and for one that the filter
/// admits by mistake, and the repeat of the same request is decided.
#[tokio::test]
async fn a_write_whose_unit_is_looked_up_is_refused_once_and_its_repeat_is_decided() {
    let mut behind = ClosedBehind::open().await;
    behind.retire(0).await;

    let closed = ClosedBehind::unit(0, 7);
    let mistaken = behind.admitted_by_mistake().next().unwrap();
    let (late, free) = (behind.put(10, vec![], &closed), behind.put(11, vec![], &mistaken));
    let (first, other) = (behind.attempt(&late).await.unwrap_err(), behind.attempt(&free).await.unwrap_err());
    assert_eq!(first.code, rtdb_erase_ledger::errors::ERASES_NOT_KNOWN);
    assert_eq!((&first.code, first.to_string(), first.effect()), (&other.code, other.to_string(), OutcomeEffect::NotApplied));

    let refused = behind.repeat(&late).await;
    assert!(matches!(&refused.adapter, Some(Evidence::Unrecorded(Refusal::Erased { unit, .. })) if *unit == closed), "{refused:?}");
    assert!(matches!(behind.repeat(&free).await.adapter, Some(Evidence::Applied { .. })));

    // Whoever fails a guard hears of the guard, and not that his unit has to be looked up.
    let guarded = behind.put(12, vec![absent(b"kept")], &ClosedBehind::unit(0, 8));
    let refused = behind.attempt(&guarded).await.unwrap();
    assert!(matches!(refused.adapter, Some(Evidence::Unrecorded(Refusal::AssertFailed { .. }))), "{refused:?}");
}

/// Unrun. The second entry retires between the first question and the repeat. The answers of the old runs are not used, and
/// nothing is lost: the new runs hold the units of both.
#[tokio::test]
async fn a_write_is_decided_although_the_runs_change_before_its_repeat() {
    let mut behind = ClosedBehind::open().await;
    behind.retire(0).await;
    let mistaken = behind.admitted_by_mistake().next().unwrap();
    let writes = [behind.put(10, vec![], &ClosedBehind::unit(0, 7)), behind.put(11, vec![], &mistaken)];
    for write in &writes {
        assert_eq!(behind.attempt(write).await.unwrap_err().code, rtdb_erase_ledger::errors::ERASES_NOT_KNOWN);
    }

    behind.retire(1).await;
    let [closed, open] = [behind.repeat(&writes[0]).await, behind.repeat(&writes[1]).await];
    assert!(matches!(closed.adapter, Some(Evidence::Unrecorded(Refusal::Erased { .. }))), "{closed:?}");
    assert!(matches!(open.adapter, Some(Evidence::Applied { .. })), "{open:?}");
    let later = behind.put(12, vec![], &ClosedBehind::unit(1, 7));
    assert!(matches!(behind.repeat(&later).await.adapter, Some(Evidence::Unrecorded(Refusal::Erased { .. }))));
}

/// Unrun. Others hold every place and stand in the line. A write that needs one more is refused, never admitted, and is decided
/// once their places are free again.
#[tokio::test]
async fn a_write_waits_its_turn_where_every_place_is_taken() {
    use rtdb_value::unit_digest::UnitDigest;

    let mut behind = ClosedBehind::open().await;
    behind.retire(0).await;
    let mut mistaken = behind.admitted_by_mistake();
    // The node of the test has 384 places.
    let others: Vec<_> = mistaken.by_ref().take(400).map(|unit| UnitDigest::of(&unit).0).collect();
    let ask = |behind: &ClosedBehind| rtdb_erase_ledger::erase_ledger::closes_one(&behind.masks(), None, others.iter().copied());
    assert_eq!(ask(&behind).unwrap_err().code, rtdb_erase_ledger::errors::ERASES_NOT_KNOWN);

    let writes = [behind.put(10, vec![], &ClosedBehind::unit(0, 7)), behind.put(11, vec![], &mistaken.next().unwrap())];
    for _ in 0..50 {
        for write in &writes {
            assert_eq!(behind.attempt(write).await.unwrap_err().code, rtdb_erase_ledger::errors::ERASES_NOT_KNOWN);
        }
        tokio::task::yield_now().await;
    }
    behind.cell.past_lease();
    // The answers of the others were kept long enough, and nobody stands in the line any more.
    assert!(matches!(behind.repeat(&writes[0]).await.adapter, Some(Evidence::Unrecorded(Refusal::Erased { .. }))));
    assert!(matches!(behind.repeat(&writes[1]).await.adapter, Some(Evidence::Applied { .. })));
}

/// Unrun. The write lacks more units than there are places. It looks them up itself between its turns and keeps the answers, so
/// one call of its sender decides it.
#[tokio::test]
async fn a_write_with_more_units_to_look_up_than_places_is_decided() {
    let mut behind = ClosedBehind::open().await;
    behind.retire(0).await;
    // The node of the test has 384 places.
    let rows: Vec<_> = behind.admitted_by_mistake().take(1_000).enumerate()
        .map(|(number, unit)| put_unit(format!("late/{number}").as_bytes(), b"late", &unit)).collect();
    let open = submission(&behind.cell, &behind.root, 10, vec![], rows.clone());
    let closed = [rows, vec![put_unit(b"closed", b"late", &ClosedBehind::unit(0, 7))]].concat();
    let closed = submission(&behind.cell, &behind.root, 11, vec![], closed);
    let ClosedBehind { cell: _cell, root, epoch, .. } = behind;
    let handle = crate::WriterHandle::new(root);
    let (refused, _) = handle.adapter_submit(epoch, PRINCIPAL, closed, None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(matches!(refused.adapter, Some(Evidence::Unrecorded(Refusal::Erased { .. }))));
    let (applied, _) = handle.adapter_submit(epoch, PRINCIPAL, open, None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(matches!(applied.adapter, Some(Evidence::Applied { .. })));
}

/// Unrun. A Stage tells of a closed unit only whoever may write its row. Anybody else hears the same for a closed unit and for an
/// open one.
#[tokio::test]
async fn a_stage_judges_the_right_to_a_row_before_its_units() {
    use crate::publication::PublicationAdmission;
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
    use rtdb_typed::{model::{PLACE, TableDef, TableName}, submit::PutRow};
    use rtdb_value::labels::{LabelScope, ReaderScope, Visibility};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut root, epoch) = writer_with_history(&cell).await;
    let table = TableName::new("app", "governed").unwrap();
    let define = adapter::Mutation::DefineGoverned {
        def: TableDef { table: table.clone(), ..adapter_definition() }, visibility: Visibility { column: PLACE.into() },
    };
    let define = submission(&cell, &root, 1, vec![], vec![define]);
    assert!(matches!(submit(&mut root, epoch, define).await.adapter, Some(Evidence::Applied { .. })));
    let erase = adapter::Mutation::Erase(adapter::EraseUnits { units: [b"unit/gone".to_vec()].into(), permit: [7; 32], hold: None, requested_at: None });
    let erase = submission(&cell, &root, 2, vec![], vec![erase]);
    assert!(matches!(submit(&mut root, epoch, erase).await.adapter, Some(Evidence::Applied { .. })));

    let team = BTreeSet::from([b"team".to_vec()]);
    let team = ReaderScope::Scoped { labels: LabelScope { read: team.clone(), write: team } }.for_decision();
    let binding = root.writes().adapter_writer().await.unwrap();
    let admission = PublicationAdmission { writer: binding, grant: None, request: None };
    let mut answers = Vec::new();
    for (key, (place, unit)) in (3_u8..).zip([(b"team", b"unit/gone"), (b"else", b"unit/gone"), (b"else", b"unit/open"), (b"team", b"unit/open")]) {
        let id = PublicationId { database: binding.db_log, principal: PRINCIPAL, key: rtdb_value::retry_identity::RetryIdentity::perpetual([key; 16]).unwrap() };
        let row = PutRow {
            id: b"row".to_vec(), place: place.to_vec(), units: [unit.to_vec()].into(), valid_from: None, valid_to: None, expires: None,
            columns: Default::default(), bound_debits: Default::default(),
        };
        let part = Part::new(Vec::new(), vec![adapter::Mutation::Put { table: table.clone(), row }], None).unwrap();
        let lease = rtdb_tx::publication::StageLease::Requested { until: root.longest_lease().await };
        let body = crate::publication::stored_body(part.with_stage_lease(Some(lease))).unwrap();
        answers.push(root.stage_stored_part(admission, &id, PartKey { cell: PartCell::HOME, name: b"part".to_vec() }, None, body, 8192, &team).await);
    }
    let [own, closed, open, admitted]: [_; 4] = answers.try_into().unwrap();
    assert_eq!(own.unwrap_err().erased_unit(), Some(b"unit/gone".as_slice()));
    let (closed, open) = (closed.unwrap_err(), open.unwrap_err());
    assert_eq!((closed.erased_unit(), &closed.code, closed.to_string()), (None, &open.code, open.to_string()));
    admitted.unwrap();
}

/// A fork that took an erase of its parent over after its birth, and that has written since.
struct InheritedErase {
    /// The parent stays open.
    _root: WriterCore,
    fork: FollowedPlace,
    /// A cut of the fork before it took the erase over. A reaction follows the table of the erased row there.
    kept: rtdb_value::coord::TimedCut,
    /// The position of the erase in the parent, and the version at which the fork took it over.
    position: u64,
    mask: Version,
}

impl InheritedErase {
    async fn open() -> Self {
        use rtdb_fold_persisted::persisted::history::ForkFrom;

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let (mut root, root_epoch) = writer_with_history(&cell).await;
        let inherited = submission(&cell, &root, 1, vec![], vec![put_unit(b"subject", b"erased", UNIT)]);
        submit(&mut root, root_epoch, inherited).await;
        let (writer, epoch) = forked_writer(&cell, &mut root, CHILD, ForkFrom::Head).await;
        let mut fork = FollowedPlace::follow(cell, writer, epoch, adapter_table(), Vec::new()).await;
        let kept = fork.writer.head().cut();

        end_idle_hold(&fork.writer).await;
        let erase = submission(&fork.cell, &root, 2, vec![], vec![erase_unit(UNIT)]);
        assert!(matches!(submit(&mut root, root_epoch, erase).await.adapter, Some(Evidence::Applied { .. })));
        let position = newest_erase(&root, DATABASE).await;
        assert!(fork.writer.apply_lineage_masks().await.unwrap());
        let mask = fork.writer.head().meta.erase_on_history(DATABASE.into_bytes(), position).expect("the mask is recorded");
        let after = fork.change(b"elsewhere", 1).await;
        assert!(kept.basis.version() < mask && mask < after);
        Self { _root: root, fork, kept, position, mask }
    }

    /// The refusal names the first version after the one at which the fork took the erase over.
    fn assert_refused(refused: &rtdb_value::error::Anomaly, mask: Version) {
        assert_eq!(refused.code, rtdb_erase_ledger::errors::ERASE_RETIRED);
        assert_eq!(refused.remedy(), Some(rtdb_value::error::Remedy::CutBeforeFloor { floor: mask.0 + 1 }));
    }
}

/// The fork took the erase over after its birth, so its own ledger and the shared versions say nothing of it. Once the entry
/// of the parent retired, the masks name no row of it, and a restore below it would tell nobody.
#[tokio::test]
async fn a_restore_of_a_fork_below_an_inherited_erase_is_refused_once_its_entry_retired() {
    use rtdb_log::deadline::RowDeadlineHead;
    use rtdb_row_deadlines::RowDeadlineIndex;
    use rtdb_store::register::Db;

    let InheritedErase { _root, fork: mut followed, kept, position, mask } = InheritedErase::open().await;
    let log = followed.writer.db_log.seat().unwrap().log.clone();
    let objects = followed.writer.options.row_deadline_store.clone().unwrap();
    let memory = Arc::clone(&followed.writer.options.memory);
    let index = RowDeadlineIndex::new(&objects, &memory, log.db.cell.as_str(), Db(CHILD));
    let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&log.head().await.unwrap()).await.unwrap() else { panic!("expected an open head") };
    let named = followed.writer.places_consumed_at(&index, roots, kept).await.unwrap();
    assert!(!named.rows.is_empty() && named.unnamed.is_empty(), "the entry still names the row: {named:?}");

    let domain = followed.writer.options.domain.clone();
    retire_erase(&followed.cell, &domain, position).await;
    let refused = followed.writer.forks().restore_to(kept.system_time).await.unwrap_err();
    InheritedErase::assert_refused(&refused, mask);
    assert_eq!(followed.writer.head().meta.last_restore_marker(), None, "the refusal comes before the record");

    // The entry can also retire once the record stands. Then nothing names the row, and the enrollment is told.
    let told = followed.writer.places_consumed_at(&index, roots, kept).await.unwrap();
    assert_eq!(told.unnamed, [adapter_table().table_ref()].into());
}

/// The same where the restore finds the fork parked.
#[tokio::test]
async fn a_parked_restore_of_a_fork_below_an_inherited_erase_is_refused_once_its_entry_retired() {
    use rtdb_history::lineage::restore::RestoreScopeChange;
    use rtdb_value::coord::TerminalCut;

    let InheritedErase { _root, fork, kept, position, mask } = InheritedErase::open().await;
    let FollowedPlace { cell, mut writer, .. } = fork;
    let log = writer.db_log.seat().unwrap().log.clone();
    let domain = writer.options.domain.clone();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let base = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    drop(writer);
    retire_erase(&cell, &domain, position).await;

    let retry_digest = [7; 32];
    let scope = RestoreScopeChange {
        database: CHILD.into_bytes(), retry_digest, kept_database: None,
        predecessor_epoch: base.version.0, successor_epoch: base.version.0 + 1,
        pool: log.db.pool.name.as_str().into(), cell: log.db.cell.as_str().into(), cut_time_micros: None, proof: None,
    };
    let to = TerminalCut { position: kept.basis.position(), time_micros: Some(kept.system_time.0) };
    let mut restorer = cell.storage.reader_state(CHILD).await.unwrap();
    let refused = restorer.forks().restore_cold_cut(&log, to, base.version, scope, None, None).await.unwrap_err();
    InheritedErase::assert_refused(&refused, mask);
    assert_eq!(restorer.fork_history().recorded_restore(retry_digest).await.unwrap(), None, "the refusal comes before the record");
    assert_eq!(log.head().await.unwrap(), base);
}

#[tokio::test]
async fn a_firing_steps_over_the_versions_that_a_restore_undid() {
    let mut followed = FollowedPlace::open().await;
    let kept = followed.change(ADAPTER_PLACE, 1).await;
    let time = followed.writer.head().cut().system_time;
    let undone = followed.change(ADAPTER_PLACE, 1).await;
    followed.cell.reach(time.0 + 2_000);
    followed.writer.forks().restore_to(time).await.unwrap();
    let marker = followed.writer.head().meta.last_restore_marker().unwrap();

    let (event, _) = followed.fire().await;
    followed.consume(event, kept).await.unwrap();
    let next = followed.change(ADAPTER_PLACE, 1).await;
    let (event, after) = followed.fire().await;
    assert_eq!(after, Some(kept));
    assert_eq!(followed.consume(event, undone).await.unwrap_err().kind, Kind::Conflict(ConflictKind::CutUndone));
    followed.consume(event, marker).await.unwrap();
    let (event, _) = followed.fire().await;
    followed.consume(event, next).await.unwrap();
}

#[tokio::test]
async fn a_firing_over_an_unconsumed_change_below_the_raised_floor_is_refused() {
    let mut followed = FollowedPlace::open().await;
    let enrolled = followed.writer.head().cut().basis.version();
    followed.change(ADAPTER_PLACE, 1).await;
    let quiet = followed.change(b"elsewhere", 3).await;
    let second = followed.change(ADAPTER_PLACE, 1).await;
    let (event, _) = followed.fire().await;
    followed.writer.raise_floor(quiet.0).await.unwrap();
    for through in [quiet, second] {
        let refused = followed.consume(event, through).await.unwrap_err();
        assert_eq!(refused.kind, Kind::NotFound(rtdb_value::error::NotFoundKind::CutRetired), "through {through:?}");
    }
    assert_eq!(followed.start(event, enrolled).await, MemberStart::OwnCursor);
}

#[tokio::test]
async fn a_quiet_reaction_passes_the_raised_floor_and_its_host_learns_where_to_start() {
    let mut followed = FollowedPlace::open().await;
    let first = followed.change(ADAPTER_PLACE, 1).await;
    let (event, _) = followed.fire().await;
    let consuming = followed.consume(event, first).await.unwrap();
    let quiet = followed.change(b"elsewhere", 3).await;
    let second = followed.change(ADAPTER_PLACE, 1).await;
    let (event, after) = followed.fire().await;
    assert_eq!(after, Some(first));
    followed.writer.raise_floor(quiet.0).await.unwrap();

    let start = MemberStart::After(Version(second.0 - 1));
    assert_eq!(followed.start(event, first).await, start);
    assert_eq!(followed.start(event, consuming).await, start);
    assert_eq!(followed.start(event, Version(first.0 - 1)).await, MemberStart::OwesEarlier { through: first },
        "the host consumed ahead of its cursor and still owes itself the first change");
    assert_eq!(followed.start(event, second).await, MemberStart::OwnCursor, "its own cursor is as good");
    followed.consume(event, second).await.unwrap();
}

#[tokio::test]
async fn the_first_wake_of_a_reaction_names_its_start_too() {
    let mut followed = FollowedPlace::open().await;
    let enrolled = followed.writer.head().cut().basis.version();
    let quiet = followed.change(b"elsewhere", 3).await;
    let change = followed.change(ADAPTER_PLACE, 1).await;
    let (event, after) = followed.fire().await;
    assert_eq!(after, None);
    followed.writer.raise_floor(quiet.0).await.unwrap();
    assert_eq!(followed.start(event, enrolled).await, MemberStart::After(Version(change.0 - 1)));
    followed.consume(event, change).await.unwrap();
}

/// The head goes on naming an erased row's change and the erase itself, so both prove their wake.
#[tokio::test]
async fn a_change_whose_row_is_erased_and_an_erase_each_prove_the_wake_that_they_armed() {
    let mut followed = FollowedPlace::open().await;
    let enrolled = followed.writer.head().cut().basis.version();
    followed.change(b"elsewhere", 1).await;
    let written = followed.write(vec![put_unit(b"subject", b"erased", UNIT)]).await.unwrap();
    let first = followed.write(vec![erase_unit(UNIT)]).await.unwrap();
    let (event, _) = followed.fire().await;
    assert_eq!(followed.start(event, enrolled).await, MemberStart::After(Version(written.0 - 1)), "the change stays owed");
    // The erased change refuses every effect, so the host only settles it.
    followed.write(vec![adapter::Mutation::Reaction(rtdb_typed::submit::reaction::ReactionMutation::Advance {
        interest: FollowedPlace::REACTION, place: ADAPTER_PLACE.to_vec(), event, through: first, lost: None,
    })]).await.unwrap();

    let kept = followed.write(vec![put_unit(b"subject", b"again", OTHER_UNIT)]).await.unwrap();
    let (event, _) = followed.fire().await;
    followed.consume(event, kept).await.unwrap();
    followed.change(b"elsewhere", 1).await;
    let erase = followed.write(vec![erase_unit(OTHER_UNIT)]).await.unwrap();
    let (event, _) = followed.fire().await;
    assert_eq!(followed.start(event, kept).await, MemberStart::After(Version(erase.0 - 1)));
}

#[tokio::test]
async fn a_wake_of_a_consume_in_parts_and_a_restore_leave_the_host_at_its_cursor() {
    let mut followed = FollowedPlace::open().await;
    let first = followed.change(ADAPTER_PLACE, 1).await;
    let second = followed.change(ADAPTER_PLACE, 1).await;
    let (event, _) = followed.fire().await;
    followed.consume(event, first).await.unwrap();
    let (event, _) = followed.fire().await;
    assert_eq!(followed.start(event, first).await, MemberStart::OwnCursor, "the consume armed this wake, and no change did");
    followed.consume(event, second).await.unwrap();

    let time = followed.writer.head().cut().system_time;
    followed.change(b"elsewhere", 1).await;
    followed.cell.reach(time.0 + 2_000);
    followed.writer.forks().restore_to(time).await.unwrap();
    followed.change(b"elsewhere", 1).await;
    followed.change(ADAPTER_PLACE, 1).await;
    let (event, _) = followed.fire().await;
    assert_eq!(followed.start(event, second).await, MemberStart::OwnCursor, "the host has to meet the restore");
}

#[tokio::test]
async fn a_reaction_cursor_commit_rearms_backlog_and_refuses_a_stale_event_with_its_writes() {
    use crate::due::{DueReporter, DueSet, ReportPosition, RowDeadlineDue};
    use rtdb_row_deadlines::RowDeadlineIndex;
    use rtdb_history::row_deadline::{REACTION_PURPOSE, Slot};
    use rtdb_log::deadline::RowDeadlineHead;
    use rtdb_store::register::Db;
    use rtdb_typed::submit::reaction::{ReactionAddress, ReactionInterest, ReactionMutation};
    use rtdb_value::error::{ConflictKind, Kind};

    struct Timers;
    impl DueReporter for Timers {
        fn report<'a>(&'a self, _: Uuid, _: ReportPosition, _: &'a DueSet) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn arm_row_deadline<'a>(&'a self, _: Uuid, _: &'a RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn record_fired_row_deadline<'a>(&'a self, _: Uuid, _: &'a crate::due::RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn reconcile_row_deadlines<'a>(&'a self, _: Uuid, _: crate::due::HeadRead<'a, crate::due::HeldDeadlines>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn row_deadlines_ended<'a>(&'a self, _: Uuid, _: &'a [crate::due::RowDeadlineDue], _: crate::due::HeadRead<'a, std::collections::BTreeSet<Uuid>>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn clear_ended_row_deadlines<'a>(
            &'a self, _: &'a str, _: Uuid, _: Option<&'a rtdb_log::DatabaseLog>,
            _: rtdb_log::deadline::CopyBasis<&'a rtdb_row_deadlines::ErasedPlaces>, _: &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
        ) -> futures::future::BoxFuture<'a, Result<rtdb_log::deadline::ReviewedCopies>> {
            Box::pin(async { Ok(rtdb_log::deadline::ReviewedCopies { left: rtdb_log::deadline::EndedCopies::Cleared, damaged: Default::default() }) })
        }
    }

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    writer.options.due_reporter = Some(Arc::new(Timers));
    let objects = writer.options.row_deadline_store.clone().unwrap();
    let memory = Arc::clone(&writer.options.memory);
    let log = cell.logs.observer(DATABASE);
    let index = RowDeadlineIndex::new(&objects, &memory, log.db.cell.as_str(), Db(DATABASE));
    let id = Uuid::from_u128(73);
    let table = adapter_table();
    let interest = ReactionInterest::new(id, table.clone(), None, None).unwrap();
    let row = ReactionAddress::new(table.table_ref(), ADAPTER_PLACE, id).unwrap().row().clone();
    let enroll = submission(&cell, &writer, 73, vec![], vec![adapter::Mutation::Reaction(ReactionMutation::Enroll(interest))]);
    assert!(matches!(submit(&mut writer, epoch, enroll).await.adapter, Some(Evidence::Applied { .. })));

    let write = submission(&cell, &writer, 74, vec![], vec![put_value(b"a", b"first")]);
    let first = submit(&mut writer, epoch, write).await.basis.version();
    let write = submission(&cell, &writer, 75, vec![], vec![put_value(b"b", b"second")]);
    let second = submit(&mut writer, epoch, write).await.basis.version();

    let observed = log.head().await.unwrap();
    let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed).await.unwrap() else { panic!("expected an open head"); };
    let Some(Slot::Armed(armed)) = index.slots(roots, &row).await.unwrap().get(REACTION_PURPOSE) else { panic!("expected an armed reaction"); };
    let (roots, _) = index.stage_fire(roots, row.clone(), REACTION_PURPOSE, armed.event_id, 10_000).await.unwrap().unwrap();
    log.publish_row_deadline_fire(observed, roots).await.unwrap();

    let advance = |event, through| adapter::Mutation::Reaction(ReactionMutation::Advance {
        interest: id, place: ADAPTER_PLACE.to_vec(), event, through, lost: None,
    });
    let cursor = submission(&cell, &writer, 76, vec![], vec![advance(armed.event_id, first)]);
    assert!(matches!(submit(&mut writer, epoch, cursor).await.adapter, Some(Evidence::Applied { .. })));

    let observed = log.head().await.unwrap();
    let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed).await.unwrap() else { panic!("expected an open head"); };
    let Some(Slot::Armed(rearmed)) = index.slots(roots, &row).await.unwrap().get(REACTION_PURPOSE) else { panic!("expected an immediately rearmed reaction"); };
    assert_eq!(rearmed.at_micros, 0);
    assert_ne!(rearmed.event_id, armed.event_id);
    assert!(roots.fired.is_none());

    let stale = submission(&cell, &writer, 77, vec![], vec![put_value(b"never", b"never"), advance(armed.event_id, second)]);
    let error = writer.writes().adapter_submit(epoch, PRINCIPAL, stale, DecisionVisibility::unrestricted()).await.unwrap_err();
    assert!(error.is(&Kind::Conflict(ConflictKind::Conflict)));
    assert_eq!(adapter_rows(&writer).await, [(b"a".to_vec(), b"first".to_vec()), (b"b".to_vec(), b"second".to_vec())]);
}
