//! Hosted lifecycle API tests over [`LifecycleDesk`] and a mock [`ActDispatcher`].

use rtdb_cell_records::standing::ReceiptKey;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::Mutex;
use rtdb_cell::lifecycle::desk::{
    ActDispatcher, CallerScope, HeadView, LifecycleAct, LifecycleDesk,
    LifecycleRead, LifecycleReadAnswer, TerminalReplay,
};
use rtdb_cell_records::records::{ControlRecords, HistoryPolicy, LifecycleOutcome};
use rtdb_cell_records::standing::Standing;
use rtdb_store::register::{Cell, Db, Pool, RegisterStore};
use rtdb_value::{coord::Version, error::Result};
use uuid::Uuid;

use super::*;
use crate::protocol::decode::cell::{DecodedCreate, DecodedDrop, DecodedResume, DecodedSealTerminal};
use crate::protocol::proto;

#[derive(Default)]
struct RecordingDispatcher {
    acts: Mutex<Vec<LifecycleAct>>,
    reads: Mutex<Vec<LifecycleRead>>,
    /// The pages that the pool answers a fork list with, by the cursor.
    forks: Mutex<std::collections::BTreeMap<Option<Db>, rtdb_cell::lifecycle::desk::ForksView>>,
    /// What the pool answers to the replay of a fork.
    fork: Mutex<Option<LifecycleReadAnswer>>,
    /// The loss that the pool holds a record of.
    loss: Mutex<Option<rtdb_cell::lifecycle::desk::LossHolds>>,
    /// The pool bears nothing and has fenced every id.
    fenced: std::sync::atomic::AtomicBool,
}

#[async_trait]
impl ActDispatcher for RecordingDispatcher {
    async fn ended_unborn(&self, _pool: &Pool, _db: Db) -> Result<bool> { Ok(self.fenced.load(std::sync::atomic::Ordering::SeqCst)) }

    async fn dispatch(&self, pool: &Pool, act: LifecycleAct, _budget: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<LifecycleOutcome> {
        self.acts.lock().push(act.clone());
        match act {
            LifecycleAct::Create { .. } if self.fenced.load(std::sync::atomic::Ordering::SeqCst) =>
                Err(Anomaly::from_code(rtdb_cell_records::errors::PLANNED_ENDED, "the id is spent")),
            LifecycleAct::Create { db, .. } => Ok(LifecycleOutcome::Created {
                database: db,
                writer_epoch: 1,
                pool: pool.clone(),
                birth_bytes: Vec::new(),
            }),
            LifecycleAct::DiscardFork { child, .. } if self.fork.lock().is_some() =>
                Err(Anomaly::from_code(rtdb_cell_records::errors::FORK_ID_SPENT, format!("{child} is spent"))),
            LifecycleAct::Drop { db, record, .. } => Ok(LifecycleOutcome::Dropped { database: db, end_position: 4, record }),
            LifecycleAct::SealTerminal { db, evidence, .. } if evidence.is_split() => {
                Ok(LifecycleOutcome::TerminalSplit {
                    database: db,
                    children: evidence.split_children,
                    end_position: evidence.cut_version.0,
                    end_version: 6,
                })
            }
            LifecycleAct::SealTerminal { db, evidence, .. } => Ok(LifecycleOutcome::TerminalSealed {
                database: db,
                successor: evidence.successor,
                end_position: evidence.cut_version.0,
                end_version: 6,
            }),
            LifecycleAct::Suspend { identity, .. } => Ok(LifecycleOutcome::Suspended {
                identity,
                cut: SuspensionCut { head_position: 5, cut_version: Version(5), head_version: 3, time_micros: Some(500), frame_digest: None },
                sealed: None,
            }),
            LifecycleAct::Resume { db, expected_cut, order, .. } => Ok(LifecycleOutcome::Resumed {
                identity: SuspensionId { database_id: db.0, writer_epoch: 2, retry_key: vec![1; 16], began_by: rtdb_cell_records::standing::SuspensionParty::caller("owner") },
                successor_epoch: 3,
                evidence: Box::new(rtdb_cell_records::records::ResumeEvidence {
                    pool: pool.clone(), retry_key: order.retry_key,
                    suspension: SuspensionCut { head_position: 5, cut_version: Version(5), head_version: 3, time_micros: Some(500), frame_digest: None },
                    cut: SuspensionCut { head_position: expected_cut.position, cut_version: Version(expected_cut.position), head_version: 4,
                        time_micros: expected_cut.time_micros, frame_digest: None },
                    fence_sealed: None, sealed: None,
                }),
            }),
            LifecycleAct::PrepareFork { parent, child, .. } => Ok(LifecycleOutcome::Forked {
                child, parent, writer_epoch: 1, pool: pool.clone(), birth_bytes: Vec::new(),
            }),
            LifecycleAct::DiscardFork { child, order, target } => {
                use logkeeper_contract::{CellId, DbId, DbRef, DomainId, FeedKey, PoolId, PoolName, UnbornFenceReceipt};
                let fence = UnbornFenceReceipt {
                    child: DbRef {
                        cell: CellId::new("cell-1").unwrap(),
                        pool: PoolId::new(DomainId::new("domain").unwrap(), PoolName::new(pool.as_str()).unwrap()),
                        db: DbId(child.0.as_u128()),
                    },
                    feed_key: FeedKey::new(rtdb_log::feed_key::at_birth(&target.feed_key, child.0)).unwrap(),
                    reservation: order.reservation, decision: order.decision,
                };
                Ok(LifecycleOutcome::ForkDiscarded { child, pool: pool.clone(), fence: ForkDiscardFence::Unborn(fence.bytes()) })
            }
            LifecycleAct::DecideLossHolds { loss, decision } => {
                use rtdb_cell::lifecycle::desk::LossHoldsAnswer;

                let mut held = self.loss.lock();
                let standing = held.expect("the test records the loss");
                Ok(LifecycleOutcome::LossHolds(match standing.decide(loss, decision, 7) {
                    Ok(next) => { *held = Some(next); LossHoldsAnswer::Holds(next) }
                    Err(refusal) => LossHoldsAnswer::Refused(refusal),
                }))
            }
            other => panic!("unexpected act in hosted lifecycle test: {other:?}"),
        }
    }

    async fn read(&self, _pool: &Pool, read: LifecycleRead, _budget: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<LifecycleReadAnswer> {
        self.reads.lock().push(read.clone());
        match read {
            LifecycleRead::ForkTime { .. } => Ok(LifecycleReadAnswer::ForkTime {
                lo_micros: 1_000,
                hi_micros: 2_000,
                policy_floor: rtdb_cell_records::timing::ValidatedClockBounds::DEFAULT,
                effective_bounds: rtdb_cell_records::timing::ValidatedClockBounds::DEFAULT,
            }),
            LifecycleRead::Head { .. } | LifecycleRead::Suspension { .. } => Ok(LifecycleReadAnswer::Head(Some(HeadView {
                version: 3,
                position: rtdb_value::coord::Lsn(5),
                time_micros: None,
                writer_epoch: 2,
                standing: Standing::default(),
            }))),
            LifecycleRead::Forks { after, .. } => Ok(LifecycleReadAnswer::Forks(self.forks.lock().get(&after).cloned())),
            // The discard test asks about a spent id without a parent seal.
            LifecycleRead::ForkBirth { log_cut, .. } => match self.fork.lock().clone().expect("the test sets the answer") {
                LifecycleReadAnswer::ForkBirth(None) if log_cut.is_none() => Err(Anomaly::from_code(rtdb_cell_records::errors::FORK_ID_SPENT, "the id is spent")),
                answer => Ok(answer),
            },
            LifecycleRead::ReplayRestore { .. } => Ok(LifecycleReadAnswer::Restore(None)),
            LifecycleRead::ReplayTerminal { .. } => Ok(LifecycleReadAnswer::Terminal(TerminalReplay::NoDecision)),
            LifecycleRead::LossHolds { .. } => Ok(LifecycleReadAnswer::LossHolds(*self.loss.lock())),
            other => panic!("unexpected read in hosted lifecycle test: {other:?}"),
        }
    }
    async fn arm_birth(&self, _: &Pool, _: Db, _: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<()> { Ok(()) }
}

fn api_harness() -> (Arc<LifecycleApi>, Arc<RecordingDispatcher>, ControlRecords) { api_harness_for(false) }

/// With `id_chosen` a birth belongs to its caller under every key, as Control places it.
fn api_harness_for(id_chosen: bool) -> (Arc<LifecycleApi>, Arc<RecordingDispatcher>, ControlRecords) {
    let records = ControlRecords::on(RegisterStore::in_memory());
    let dispatcher = Arc::new(RecordingDispatcher::default());
    let desk = Arc::new(LifecycleDesk::new(
        &rtdb_effects::system::effects(),
        Cell::new("cell-1"),
        records.clone(),
        HistoryPolicy::default(),
        60_000,
        dispatcher.clone(),
        rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
    ));
    let api = LifecycleApi::new(
        desk.clone(), Pool::new("pool-1"), rtdb_effects::system::wall(), Arc::new(PlaceInPool { desk, id_chosen }),
        &rtdb_history::frame_facts::AlignedFacts,
    );
    (api, dispatcher, records)
}

struct PlaceInPool { desk: Arc<LifecycleDesk>, id_chosen: bool }

#[async_trait::async_trait]
impl rtdb_cell::lifecycle::placement::BirthPlacement for PlaceInPool {
    async fn create(
        &self, order: &ReceiptKey, request: rtdb_cell::lifecycle::placement::PlacedCreate, _: CallerProof,
    ) -> std::result::Result<LifecycleOutcome, OrderRefused> {
        let caller = CallerScope::Control { principal: order.principal.clone() };
        let now = rtdb_effects::system::wall().now().as_millis();
        self.desk.admit(&caller, order, now, LifecycleRequest::Create {
            statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
            founder: rtdb_cell::lifecycle::desk::FounderProvision::Declare {
                stale_work_bound_micros: request.stale_work_bound_micros, id_chosen: self.id_chosen,
            },
            custody_edep: None,
            name: request.name, pool: Pool::new("chosen"), history_window: request.history_window,
            planned: request.database, custody: request.custody, class: request.class, census: request.census,
            audience: request.audience, ceilings: Default::default(),
        }).await
    }

    async fn create_installation(&self, _: &ReceiptKey, _: rtdb_cell::lifecycle::placement::InstallationCreate) -> Result<LifecycleOutcome> {
        panic!("expected a tenant lifecycle operation")
    }

    async fn attach(&self, request: rtdb_cell::lifecycle::placement::PlacedAttach) -> std::result::Result<LifecycleOutcome, OrderRefused> {
        let rtdb_cell::lifecycle::placement::PlacedAttachAudience::Inherited { audience, .. } = request.audience else {
            panic!("the lifecycle fixture exercises inherited publication")
        };
        let order = ReceiptKey {
            issued_at_millis: request.reservation.issued_at_millis,
            principal: request.reservation.principal.clone(),
            key: format!("attach:{}", request.reservation.key),
        };
        let caller = CallerScope::Control { principal: order.principal.clone() };
        let now = rtdb_effects::system::wall().now().as_millis();
        self.desk.admit(&caller, &order, now, LifecycleRequest::Attach {
            child: request.child, name: request.name, pool: Pool::new("pool-1"), placement: Pool::new("chosen"),
            source: request.source, feed_key: request.feed_key,
            reservation_receipt: request.reservation, audience, ceilings: Default::default(),
        }).await
    }
}

/// The answer of an order without what its refusal knows of earlier attempts.
fn reason_of<T>(answer: Ordered<T>) -> Reply<T> { answer.map_err(|refused| refused.reason().clone()) }

/// A retry key made one millisecond after 1970.
fn issued_key(rest: u8) -> Bytes {
    Bytes::from([1i64.to_be_bytes(), [rest; 8]].concat())
}

#[tokio::test]
async fn an_order_under_a_key_without_a_time_records_nothing() {
    let (api, dispatcher, records) = api_harness();
    let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("pool-1") };
    let order = |retry_key: Bytes| Request::Resume(DecodedResume {
        scope: rtdb_cell_records::records::ScopeRef { database_id: Db(Uuid::from_u128(42)), writer_epoch: 2 },
        retry_key,
        suspension_retry_key: issued_key(6),
        expected: rtdb_value::coord::TerminalCut { position: 5, time_micros: Some(500) },
    });
    // The first eight bytes of a digest are no time, or one that has not come.
    for digest in [vec![0x80; 32], vec![0; 32], vec![0x7f; 32]] {
        let refused = reason_of(api.dispatch(&caller, None, None, order(digest.into())).await);
        assert!(matches!(refused, Err(Reason::InvalidRequest(_))));
    }
    assert!(dispatcher.acts.lock().is_empty());

    let watermark = records.receipt_watermark_key(&Pool::new("pool-1")).unwrap();
    records.receipt_watermarks().create(&watermark, &1).await.unwrap();
    let refused = reason_of(api.dispatch(&caller, None, None, order(issued_key(1))).await);
    assert!(matches!(refused, Err(Reason::KeyExpired(_))), "the caller learns that the key's receipt is gone");
    assert!(dispatcher.acts.lock().is_empty());
}

#[tokio::test]
async fn create_and_replay_via_hosted_desk_produce_identical_proto_replies() {
    let (api, dispatcher, _) = api_harness();
    let caller = assigned(
        &api, 8, rtdb_trust::rights::RightSet::only(rtdb_trust::rights::Right::Read), rtdb_trust::access::Access::RECOVER,
        rtdb_trust::capability::Coverage::Cell,
    );
    let db = Uuid::from_u128(42);
    let req = proto::CreateRequest {
        name: "orders".into(),
        pool_class: "installation".into(),
        database_id: Bytes::copy_from_slice(db.as_bytes()),
        retry_key: issued_key(7),
        statement: Bytes::from_static(&[0x5a; 32]),
        class: proto::DatabaseClass::Data.into(), ..Default::default()
    };
    let req = DecodedCreate::try_from(req).unwrap();
    let created = caller.create(req.clone()).await.unwrap();
    assert_eq!(caller.create(req).await.unwrap(), created);
    assert_eq!(created.scope.unwrap().pool, "chosen");
    assert_eq!(dispatcher.acts.lock().len(), 1, "idempotent replay does not re-dispatch");
}

#[tokio::test]
async fn resume_replays_without_a_fresh_head_read_and_binds_the_original_scope_and_time() {
    let (api, dispatcher, _) = api_harness();
    let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("pool-1") };
    let original = DecodedResume {
        scope: rtdb_cell_records::records::ScopeRef { database_id: Db(Uuid::from_u128(42)), writer_epoch: 2 },
        retry_key: issued_key(9),
        suspension_retry_key: issued_key(6),
        expected: rtdb_value::coord::TerminalCut { position: 5, time_micros: Some(500) },
    };
    let first = api.dispatch(&caller, None, None, Request::Resume(original.clone())).await.unwrap();
    let replay = api.dispatch(&caller, None, None, Request::Resume(original.clone())).await.unwrap();
    assert_eq!(first, replay);

    let mut another_scope = original.clone();
    another_scope.scope.writer_epoch += 1;
    let mut another_suspension = original.clone();
    another_suspension.suspension_retry_key = issued_key(7);
    let mut absent_time = original;
    absent_time.expected.time_micros = None;
    for conflict in [another_scope, another_suspension, absent_time] {
        assert!(api.dispatch(&caller, None, None, Request::Resume(conflict)).await.is_err());
    }
    assert_eq!(dispatcher.acts.lock().len(), 1);
    assert!(dispatcher.reads.lock().is_empty());
}

#[tokio::test]
async fn drop_reopens_the_original_plan_after_the_binding_is_gone() {
    let (api, dispatcher, records) = api_harness();
    let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("pool-1") };
    let cell = Cell::new("cell-1");
    let db = Db(Uuid::from_u128(99));
    records.create_named(&cell, db, &rtdb_cell_records::records::NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
    let req = DecodedDrop::try_from(proto::DropRequest {
        scope: Some(proto::ScopeRef { database_id: Bytes::copy_from_slice(db.0.as_bytes()), writer_epoch: 2 }),
        retry_key: issued_key(8),
        caller_label: Bytes::from_static(b"tenant-request"),
        holds: Some(rtdb_wire::admission::v1::HoldDecision {
            dropped_database_id: db.0.as_bytes().to_vec(),
            listed_database_id: db.0.as_bytes().to_vec(),
            hidden_restore_id: None,
            decision: Some(rtdb_wire::admission::v1::hold_decision::Decision::TargetOnly(Default::default())),
        }),
        owed_counters_abandoned: false,
    }).unwrap();
    let mut another = req.clone();
    another.holds.dropped = Db(Uuid::from_u128(97));
    assert!(api.dispatch(&caller, None, None, Request::Drop(another)).await.is_err(), "a decision about another database drops nothing");
    assert!(dispatcher.acts.lock().is_empty());
    let first = api.dispatch(&caller, None, None, Request::Drop(req.clone())).await.unwrap();
    records.forget_named(&cell, db).await.unwrap();
    // A retry decides about its holds again, at a later position. The first decision stays.
    let later = rtdb_cell_records::records::HoldStatement {
        dropped: db, listed: db, restore: None, decision: rtdb_cell_records::records::HoldDecision::NoneStands { database: Db(Uuid::from_u128(98)), position: 40, fence_version: Some(Version(9)) },
    };
    let gives_up = DecodedDrop { owed_counters_abandoned: true, ..req.clone() };
    assert!(api.dispatch(&caller, None, None, Request::Drop(gives_up)).await.is_err(), "another word on the counters is another order");
    let replayed = api.dispatch(&caller, None, None, Request::Drop(DecodedDrop { holds: later, ..req })).await.unwrap();
    assert_eq!(first, replayed);
    let Done::Dropped(dropped) = replayed else { panic!("expected Dropped"); };
    let bound = i64::try_from(rtdb_history::erasure_time::LEGAL_ERASURE_BOUND.as_micros()).unwrap();
    assert_eq!(dropped.unreadable_by_micros, Some(1_000 + bound));
    assert_eq!(dropped.caller_label, Some(Bytes::from_static(b"tenant-request")));
    assert_eq!(*dispatcher.reads.lock(), vec![LifecycleRead::fork_time()]);
    assert_eq!(dispatcher.acts.lock().len(), 1);
}

#[tokio::test]
async fn a_drop_names_the_end_of_its_own_branch_in_its_own_parent() {
    use rtdb_cell_records::records::{ForkSource, HoldDecision, HoldStatement, NamedRecord};

    let (api, dispatcher, records) = api_harness();
    let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("pool-1") };
    let id = |id| Db(Uuid::from_u128(id));
    let (parent, branch) = (id(98), id(99));
    records.create_named(&Cell::new("cell-1"), branch, &NamedRecord {
        fork_source: Some(ForkSource { parent, cut: rtdb_value::coord::TerminalCut { position: 1, time_micros: None } }),
        ..NamedRecord::new("branch", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
    }).await.unwrap();
    // The branch was declared lost twice, and `last` continues it. `replacement` continues the parent and is no branch.
    let (next, last, replacement) = (id(100), id(101), id(102));
    for (successor, lost) in [(next, branch), (last, next), (replacement, parent)] {
        records.create_named(&Cell::new("cell-1"), successor, &NamedRecord {
            succeeds: Some(lost), succeeds_at: Some(4),
            ..NamedRecord::new(format!("line-{successor}"), rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
        }).await.unwrap();
    }
    let order_of = |target: Db, database, named, retry: u8| Request::Drop(DecodedDrop {
        holds: HoldStatement { dropped: named, listed: if target == last { branch } else { named }, restore: None, decision: HoldDecision::ParentEnd { database, position: 40 } },
        ..DecodedDrop::try_from(proto::DropRequest {
            scope: Some(proto::ScopeRef { database_id: Bytes::copy_from_slice(target.0.as_bytes()), writer_epoch: 2 }),
            retry_key: issued_key(retry),
            caller_label: Bytes::from_static(b"retirement"),
            holds: Some(rtdb_wire::admission::v1::HoldDecision { dropped_database_id: target.0.as_bytes().to_vec(), listed_database_id: target.0.as_bytes().to_vec(), hidden_restore_id: None, decision: Some(rtdb_wire::admission::v1::hold_decision::Decision::TargetOnly(Default::default())) }),
            owed_counters_abandoned: false,
        }).unwrap()
    });
    let order = |database, named, retry| order_of(branch, database, named, retry);
    assert!(api.dispatch(&caller, None, None, order(parent, id(97), 1)).await.is_err(), "the end of a sibling");
    assert!(api.dispatch(&caller, None, None, order(id(97), branch, 2)).await.is_err(), "an end that its parent did not record");
    assert!(dispatcher.acts.lock().is_empty());
    assert!(api.dispatch(&caller, None, None, order_of(last, branch, last, 4)).await.is_err(), "a lost branch recorded no end");
    assert!(api.dispatch(&caller, None, None, order_of(last, parent, branch, 5)).await.is_err(), "the order drops the successor");
    assert!(api.dispatch(&caller, None, None, order_of(replacement, parent, replacement, 6)).await.is_err(), "it continues the parent");
    assert!(dispatcher.acts.lock().is_empty());
    let done = api.dispatch(&caller, None, None, order(parent, branch, 3)).await.unwrap();
    assert!(matches!(done, Done::Dropped(_)));
    let done = api.dispatch(&caller, None, None, order_of(last, parent, last, 7)).await.unwrap();
    assert!(matches!(done, Done::Dropped(_)), "the end of the branch covers the database that continues it");
    assert_eq!(dispatcher.acts.lock().len(), 2);
}

#[tokio::test]
async fn seal_terminal_split_preserves_ordered_child_digests_and_retain_for() {
    let (api, _, records) = api_harness();
    let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("pool-1") };
    let parent = Uuid::from_u128(10);
    let c1 = Uuid::from_u128(11);
    let c2 = Uuid::from_u128(12);
    let req = proto::SealTerminalRequest {
        database_id: Bytes::copy_from_slice(parent.as_bytes()),
        retry_key: issued_key(5),
        expected_head: Some(proto::NamedCut {
            database_id: Bytes::copy_from_slice(parent.as_bytes()),
            position: Some(4),
            time_micros: Some(400),
        }),
        capture_digest: Bytes::from(vec![3; 32]),
        retain_for: Some(3_600),
        mode: proto::LifecycleMode::Order.into(),
        cause: Some(proto::seal_terminal_request::Cause::Split(proto::TerminalSplit {
            source: None,
            children: vec![
                proto::SplitChild { database_id: Bytes::copy_from_slice(c1.as_bytes()), filter_digest: Bytes::from(vec![1; 32]) },
                proto::SplitChild { database_id: Bytes::copy_from_slice(c2.as_bytes()), filter_digest: Bytes::from(vec![2; 32]) },
            ],
        })),
    };
    let decoded = DecodedSealTerminal::try_from(&req).unwrap();
    let db = Db(parent);
    let cell = Cell::new("cell-1");
    let orphan_key = records.terminal_evidence_key(&cell, db, 4).unwrap();
    let mut orphan = decoded.evidence.clone();
    orphan.capture_digest = [0; 32];
    records.terminal_evidence().create(&orphan_key, &orphan).await.unwrap();
    let winner_key = records.terminal_evidence_key(&cell, db, 5).unwrap();
    records.terminal_evidence().create(&winner_key, &decoded.evidence).await.unwrap();
    let Done::TerminalSealed(sealed) = api.dispatch(&caller, None, None, Request::SealTerminal(decoded)).await.unwrap() else {
        panic!("expected TerminalSealed");
    };
    assert_eq!(sealed.retain_for, Some(3_600));
    assert_eq!(sealed.capture_digest.as_ref(), &[3; 32]);
    let Some(proto::terminal_sealed::Cause::Split(split)) = sealed.cause else {
        panic!("expected Split cause");
    };
    assert_eq!(split.children.len(), 2);
    assert_eq!(split.children[0].filter_digest.as_ref(), &[1; 32]);
    assert_eq!(split.children[1].filter_digest.as_ref(), &[2; 32]);
}

/// The hosted caller of the assigned key `seed`, under a leaf of the cell's assignment root.
fn assigned(
    api: &Arc<LifecycleApi>, seed: u8, rights: rtdb_trust::rights::RightSet, access: rtdb_trust::access::Access,
    coverage: rtdb_trust::capability::Coverage,
) -> super::super::BoundLifecycle {
    use rtdb_crypto::signed::Signed;
    use rtdb_domain::names::{PoolName, RootId};
    use rtdb_trust::{
        access::{ASSIGNMENT_ROOT, AssignmentRoot},
        capability::{Chain, Leaf, PoolCeiling, PoolRoots, PoolSigner, RootRef, RootRule, RootSet, RootTransition},
        trust_roots::TrustRootFreshness,
    };

    let realm = api.installation_realm().unwrap();
    let pool = PoolName::try_from(api.pool.as_str().to_owned()).unwrap();
    let signer = PoolSigner::new(1, &[19; 32]);
    let root = RootId::try_from(ASSIGNMENT_ROOT.to_owned()).unwrap();
    let roots = RootSet::genesis().apply(RootTransition::Register {
        id: root.clone(), ceiling: AssignmentRoot::ceiling(), rule: RootRule::Single { key: signer.slot().key().clone() },
    }).unwrap();
    let monotonic = rtdb_effects::system::monotonic();
    let fresh = Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic)));
    fresh.install(PoolRoots::new(realm.clone(), pool.clone(), roots, None), rtdb_effects::HeldSince::now(&monotonic));
    let now = api.wall.now();
    let leaf = Leaf {
        pool_ceiling: PoolCeiling::only(pool), cell: realm.clone(), root: RootRef::Operator(root), root_version: 1,
        parent_digest: [0; 32], subject_key: [seed; 32], rights, access: Some(access), coverage,
        expires_at: rtdb_value::timestamp::Timestamp(now.as_micros() + 10_000_000),
    };
    let chain = Chain::single_leaf(realm.clone(), leaf.root.clone(), 1, Signed::sign(&leaf, &signer).unwrap()).unwrap();
    let capability = fresh.admit(&chain, leaf.subject_key, now).unwrap();
    let member = capability.tenant_member_key().unwrap();
    let creator = TenantSelector::CapabilityKey { cell: realm, key_digest: member };
    super::super::BoundLifecycle {
        api: api.clone(), wall: api.wall.clone(), capability: Some(capability),
        caller: CallerScope::Pool { principal: rtdb_trust::actor::lifecycle_principal(member, &creator), pool: api.pool.clone() },
        creator,
    }
}

/// The hosted caller of the key `seed` under a grant for one database, whose birth key is its id.
fn one_database(api: &Arc<LifecycleApi>, seed: u8, access: rtdb_trust::access::Access, db: Db) -> super::super::BoundLifecycle {
    use rtdb_trust::{capability::{Coverage, LabelCoverage}, rights::{Right, RightSet}};

    assigned(api, seed, RightSet::only(Right::Read), access, Coverage::Database {
        id: db.0.into_bytes(), birth_key: db.0.as_bytes().to_vec(), labels: LabelCoverage::All,
    })
}

#[tokio::test]
async fn a_hosted_caller_drops_and_restores_only_a_database_of_its_own_audience() {
    use rtdb_cell_records::records::{HoldDecision, NamedRecord, RestoreBasis, RestoreStatement};
    use rtdb_database::attached::TenantAccess;
    use rtdb_domain::tenant::TenantSelectors;
    use rtdb_trust::access::Access;

    let (api, dispatcher, records) = api_harness();
    let granted = |seed, access, db| one_database(&api, seed, access, db);
    let id = |id| Db(Uuid::from_u128(id));
    let (own, foreign, unattached, absent) = (id(1), id(2), id(3), id(4));
    let (owner, stranger) = (granted(8, Access::DROP, own), granted(9, Access::DROP, own));
    let restorer = |db| granted(8, Access::RESTORE, db);
    assert_ne!(owner.creator, stranger.creator);
    for (db, access) in [
        (own, TenantAccess::restricted(TenantSelectors::provision(owner.creator.clone(), None).unwrap(), Default::default())),
        (foreign, TenantAccess::restricted(TenantSelectors::provision(stranger.creator.clone(), None).unwrap(), Default::default())),
        (unattached, TenantAccess::Hidden),
    ] {
        records.create_named(&Cell::new("cell-1"), db, &NamedRecord {
            birth_access: Some(access),
            ..NamedRecord::new(db.to_string(), rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
        }).await.unwrap();
    }
    let drop = |db: Db, retry| DecodedDrop {
        scope: ScopeRef { database_id: db, writer_epoch: 2 }, retry_key: issued_key(retry),
        caller_label: Bytes::from_static(b"tenant-request"),
        holds: HoldStatement { dropped: db, listed: db, restore: None, decision: HoldDecision::TargetOnly },
        owed_counters_abandoned: false,
    };
    let restore = |db: Db, mode| crate::protocol::decode::cell::DecodedRestore {
        custody_edep: None, scope: ScopeRef { database_id: db, writer_epoch: 2 },
        target: TerminalCut { position: 3, time_micros: Some(300) }, keep_name: None, retry_key: issued_key(20),
        statement: RestoreStatement { restored: db, basis: RestoreBasis::Standalone { last_commit: 15 } }, mode: Some(mode),
    };

    for db in [foreign, unattached, absent] {
        // A grant for another database, and one for exactly this database whose holder is not in its audience.
        for caller in [&owner, &granted(8, Access::DROP, db)] {
            assert_eq!(reason_of(caller.drop_database(drop(db, 1)).await), Err(Reason::Forbidden(Empty {})), "{db}");
        }
        for mode in [proto::LifecycleMode::Order, proto::LifecycleMode::ReplayOnly] {
            for caller in [restorer(own), restorer(db)] {
                assert_eq!(reason_of(caller.restore(restore(db, mode)).await), Err(Reason::Forbidden(Empty {})), "{db}");
            }
        }
    }
    // The right of another act, for a member of the audience.
    for access in [Access::RECOVER, Access::SHAPE, Access::RESUME, Access::SUSPEND] {
        assert_eq!(reason_of(granted(8, access, own).drop_database(drop(own, 1)).await), Err(Reason::Forbidden(Empty {})), "{access:?}");
        assert_eq!(reason_of(granted(8, access, own).restore(restore(own, proto::LifecycleMode::Order)).await), Err(Reason::Forbidden(Empty {})), "{access:?}");
    }
    assert!(dispatcher.acts.lock().is_empty() && dispatcher.reads.lock().is_empty(), "a refused order reaches no pool");

    // The owner's restore reaches the pool, which knows no decision for this order.
    records.claim_route(&Cell::new("cell-1"), "own", &Pool::new("pool-1"), own, true).await.unwrap();
    assert_eq!(reason_of(restorer(own).restore(restore(own, proto::LifecycleMode::ReplayOnly)).await), Err(Reason::NoDecision(Empty {})));
    let dropped = owner.drop_database(drop(own, 1)).await.unwrap();
    records.forget_named(&Cell::new("cell-1"), own).await.unwrap();
    assert_eq!(owner.drop_database(drop(own, 1)).await, Ok(dropped), "the receipt answers after disposal");
    // The receipt speaks for its own order alone, and another caller has none.
    assert_eq!(reason_of(owner.drop_database(drop(own, 2)).await), Err(Reason::Forbidden(Empty {})));
    assert_eq!(reason_of(owner.drop_database(drop(foreign, 1)).await), Err(Reason::Forbidden(Empty {})));
    assert_eq!(reason_of(granted(8, Access::DROP, foreign).drop_database(drop(foreign, 1)).await), Err(Reason::Forbidden(Empty {})));
    assert_eq!(reason_of(stranger.drop_database(drop(own, 1)).await), Err(Reason::Forbidden(Empty {})));
    // The receipt of an expired key may be gone, and the Drop may have been done.
    let watermark = records.receipt_watermark_key(&Pool::new("pool-1")).unwrap();
    records.receipt_watermarks().create(&watermark, &1).await.unwrap();
    assert!(matches!(reason_of(owner.drop_database(drop(own, 2)).await), Err(Reason::KeyExpired(_))));
    assert!(matches!(reason_of(restorer(own).restore(restore(own, proto::LifecycleMode::Order)).await), Err(Reason::KeyExpired(_))));
    assert_eq!(dispatcher.acts.lock().len(), 1);
}

#[tokio::test]
async fn a_loss_is_decided_once_and_only_by_its_own_access_bits_over_the_lost_database() {
    use super::super::{LossHoldsOrder, LossHoldsQuestion};
    use crate::protocol::{proto::{loss_hold_decision::{Decision, Standalone, Released}, loss_holds_reply::Answer}, status::WriteRefused};
    use rtdb_cell::lifecycle::desk::{AboveEnd, LossHoldState, LossHolds, LossNamed};
    use rtdb_cell_records::records::NamedRecord;
    use rtdb_database::attached::TenantAccess;
    use rtdb_domain::tenant::TenantSelectors;
    use rtdb_trust::{access::Access, capability::{Coverage, LabelCoverage}, rights::{Right, RightSet}};

    let (api, dispatcher, records) = api_harness();
    let lost = Uuid::from_u128(1);
    let over = |id: Uuid, birth_key| Coverage::Database { id: id.into_bytes(), birth_key, labels: LabelCoverage::All };
    let bound = |seed, access, coverage| assigned(&api, seed, RightSet::only(Right::Read), access, coverage);
    let own_bits = Access::READ_LOSS_HOLDS.union(Access::DECIDE_LOSS_HOLDS);
    let custodian = bound(8, own_bits, over(lost, vec![9]));
    // The birth key differs from the id, as that of a database born in a feed does. No request names it.
    records.create_named(&Cell::new("cell-1"), Db(lost), &NamedRecord {
        feed_key: vec![9],
        birth_access: Some(TenantAccess::restricted(TenantSelectors::provision(custodian.creator.clone(), None).unwrap(), Default::default())),
        ..NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
    }).await.unwrap();
    let loss = LossNamed { database: lost, successor: Uuid::from_u128(2), end_version: Version(109) };
    *dispatcher.loss.lock() = Some(LossHolds { loss, end_at: 9, above_end: AboveEnd::Unknown, state: LossHoldState::Waiting { since_micros: 5 } });

    let question = |database: Uuid| LossHoldsQuestion::try_from(&proto::ReadLossHoldsRequest {
        cell: "cell-1".into(), lost_database_id: Bytes::copy_from_slice(database.as_bytes()),
    }).unwrap();
    let order = |database: Uuid, decision| LossHoldsOrder::try_from(&proto::DecideLossHoldsRequest {
        loss: Some(proto::LossNamed {
            cell: "cell-1".into(), lost_database_id: Bytes::copy_from_slice(database.as_bytes()),
            successor_database_id: Bytes::copy_from_slice(loss.successor.as_bytes()), end_version: Some(loss.end_version.0),
        }),
        decision: Some(proto::LossHoldDecision { decision: Some(decision) }),
    }).unwrap();
    let released = || Decision::Released(Released { statement_digest: vec![7; 32].into() });

    let every_other = Access::from_bits(0x3fff & !own_bits.bits()).unwrap();
    let mut operator = bound(8, every_other.union(own_bits), over(lost, vec![9]));
    operator.capability = None;
    for (why, caller, database) in [
        ("every other bit", bound(8, every_other, over(lost, vec![9])), lost),
        ("the whole cell", bound(8, every_other.union(own_bits), Coverage::Cell), lost),
        ("another birth of the id", bound(8, own_bits, over(lost, vec![8])), lost),
        ("another database", bound(8, own_bits, over(Uuid::from_u128(3), vec![9])), lost),
        ("an unknown database", bound(8, own_bits, over(Uuid::from_u128(3), vec![9])), Uuid::from_u128(3)),
        ("another audience", bound(9, own_bits, over(lost, vec![9])), lost),
        ("the configured operator", operator, lost),
    ] {
        let forbidden = Reason::Forbidden(Empty {});
        assert_eq!(caller.reads().read_loss_holds(question(database)).await, Err(forbidden.clone()), "{why}");
        let refused = caller.decide_loss_holds(order(database, released())).await.map_err(WriteRefused::into_reason);
        assert_eq!(refused, Err(forbidden), "{why}");
    }
    assert!(dispatcher.acts.lock().is_empty() && dispatcher.reads.lock().is_empty(), "a refused call reaches no pool");

    let decide = async |decision| custodian.decide_loss_holds(order(lost, decision)).await.map_err(WriteRefused::into_reason).unwrap();
    let Answer::Holds(first) = decide(released()).await else { panic!("the first decision is recorded") };
    assert!(matches!(first.state.as_ref().unwrap().state, Some(proto::loss_hold_state::State::Decided(_))));
    assert_eq!(decide(released()).await, Answer::Holds(first.clone()), "an exact repeat gets the first answer");
    let Answer::Refused(refused) = decide(Decision::Standalone(Standalone {})).await else { panic!("another decision is refused") };
    assert_eq!(refused.reason(), proto::loss_holds_refused::Reason::AlreadyDecided);
    assert_eq!(custodian.reads().read_loss_holds(question(lost)).await, Ok(Answer::Holds(first)));
}

#[tokio::test]
async fn a_hosted_caller_suspends_and_resumes_only_a_database_of_its_own_audience_under_a_grant_for_it() {
    use crate::protocol::decode::cell::{DecodedReadSuspension, DecodedSuspend};
    use rtdb_cell_records::records::NamedRecord;
    use rtdb_cell_records::standing::{ResumeTarget, SuspensionParty};
    use rtdb_database::attached::TenantAccess;
    use rtdb_domain::tenant::TenantSelectors;
    use rtdb_trust::{access::Access, capability::Coverage, rights::{Right, RightSet}};
    use super::super::Verb;

    let (api, dispatcher, records) = api_harness();
    let acts = Access::SUSPEND.union(Access::READ_SUSPENSION).union(Access::RESUME);
    let id = |id| Db(Uuid::from_u128(id));
    let (own, foreign, unattached, absent) = (id(1), id(2), id(3), id(4));
    let (owner, stranger) = (one_database(&api, 8, acts, own), one_database(&api, 9, acts, own));
    for (db, access) in [
        (own, TenantAccess::restricted(TenantSelectors::provision(owner.creator.clone(), None).unwrap(), Default::default())),
        (foreign, TenantAccess::restricted(TenantSelectors::provision(stranger.creator.clone(), None).unwrap(), Default::default())),
        (unattached, TenantAccess::Hidden),
    ] {
        records.create_named(&Cell::new("cell-1"), db, &NamedRecord {
            birth_access: Some(access),
            ..NamedRecord::new(db.to_string(), rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
        }).await.unwrap();
    }
    let scope = |db| ScopeRef { database_id: db, writer_epoch: 2 };
    let suspend = |db| DecodedSuspend { scope: scope(db), retry_key: issued_key(6) };
    let resume = |db| DecodedResume {
        scope: scope(db), retry_key: issued_key(9), suspension_retry_key: issued_key(6),
        expected: TerminalCut { position: 5, time_micros: Some(500) },
    };
    let forbidden = Reason::Forbidden(Empty {});

    // The wrong right, for a member of the audience: every other access over the database, and the right acts over the cell.
    let others = Access::READ.union(Access::WRITE).union(Access::SHAPE).union(Access::RECOVER).union(Access::ERASE)
        .union(Access::EXPORT).union(Access::RESTORE).union(Access::DROP).union(Access::DECIDE_LOSS_HOLDS)
        .union(Access::READ_LOSS_HOLDS).union(Access::SPLIT);
    for wrong in [
        one_database(&api, 8, others, own),
        assigned(&api, 8, RightSet::only(Right::Read), acts.union(others), Coverage::Cell),
    ] {
        assert_eq!(reason_of(wrong.suspend(suspend(own)).await), Err(forbidden.clone()));
        assert_eq!(wrong.reads().read_suspension(DecodedReadSuspension(scope(own))).await, Err(forbidden.clone()));
        assert_eq!(reason_of(wrong.resume(resume(own)).await), Err(forbidden.clone()));
    }
    // Another database than the grant's, and a grant for a database whose audience the caller is not in. Nobody learns whether
    // the database exists.
    for db in [foreign, unattached, absent] {
        for caller in [&owner, &one_database(&api, 8, acts, db)] {
            assert_eq!(reason_of(caller.suspend(suspend(db)).await), Err(forbidden.clone()), "{db}");
            assert_eq!(caller.reads().read_suspension(DecodedReadSuspension(scope(db))).await, Err(forbidden.clone()), "{db}");
            assert_eq!(reason_of(caller.resume(resume(db)).await), Err(forbidden.clone()), "{db}");
        }
    }
    assert!(dispatcher.acts.lock().is_empty() && dispatcher.reads.lock().is_empty(), "a refused call reaches no pool");
    assert_eq!(owner.admit(Verb::SealTerminal), Err(forbidden.clone()), "no grant ends a database without a decision about its holds");

    // The caller's own suspension carries its principal, and a repeat gets the same receipt.
    let suspended = owner.suspend(suspend(own)).await.unwrap();
    assert_eq!(owner.suspend(suspend(own)).await, Ok(suspended.clone()));
    assert!(owner.reads().read_suspension(DecodedReadSuspension(scope(own))).await.is_ok());
    let resumed = owner.resume(resume(own)).await.unwrap();
    assert_eq!(owner.resume(resume(own)).await, Ok(resumed.clone()));
    // Disposal deletes the birth record. A repeat of an applied order still gets its receipt, and nothing else is admitted.
    records.forget_named(&Cell::new("cell-1"), own).await.unwrap();
    assert_eq!(owner.suspend(suspend(own)).await, Ok(suspended));
    assert_eq!(owner.resume(resume(own)).await, Ok(resumed));
    assert_eq!(reason_of(owner.suspend(DecodedSuspend { retry_key: issued_key(5), ..suspend(own) }).await), Err(forbidden.clone()));
    assert_eq!(reason_of(owner.resume(DecodedResume { retry_key: issued_key(5), ..resume(own) }).await), Err(forbidden.clone()));
    assert_eq!(reason_of(stranger.suspend(suspend(own)).await), Err(forbidden.clone()));
    assert_eq!(reason_of(stranger.resume(resume(own)).await), Err(forbidden));
    // Once the watermark has passed the key, a missing receipt can be one that was deleted.
    let watermark = records.receipt_watermark_key(&Pool::new("pool-1")).unwrap();
    records.receipt_watermarks().create(&watermark, &1).await.unwrap();
    for db in [own, foreign, absent] {
        let caller = one_database(&api, 8, acts, db);
        let late = reason_of(caller.suspend(DecodedSuspend { retry_key: issued_key(5), ..suspend(db) }).await);
        assert!(matches!(late, Err(Reason::KeyExpired(_))), "{db}: {late:?}");
        let late = reason_of(caller.resume(DecodedResume { retry_key: issued_key(5), ..resume(db) }).await);
        assert!(matches!(late, Err(Reason::KeyExpired(_))), "{db}: {late:?}");
    }
    let acts = dispatcher.acts.lock();
    let [LifecycleAct::Suspend { identity, .. }, LifecycleAct::Resume { suspension, order, .. }] = acts.as_slice() else {
        panic!("one suspension and one resume reach the pool: {acts:?}");
    };
    assert_eq!(identity.began_by, SuspensionParty::caller(owner.caller.principal()));
    assert_eq!(order.key.principal, owner.caller.principal());
    assert_eq!(suspension, &ResumeTarget { writer_epoch: 2, retry_key: issued_key(6).to_vec(), by: SuspensionParty::caller(owner.caller.principal()) });
}

/// The read and the decision about the holds of a lost database are two rights, each over exactly that database.
#[tokio::test]
async fn the_holds_of_a_lost_database_are_read_and_decided_under_two_rights_over_it() {
    use super::super::{LossHoldsOrder, LossHoldsQuestion};
    use crate::protocol::status::WriteRefused;
    use proto::loss_holds_reply::Answer;
    use rtdb_cell::lifecycle::desk::{AboveEnd, LossHoldState, LossHolds, LossNamed};
    use rtdb_cell_records::records::NamedRecord;
    use rtdb_database::attached::TenantAccess;
    use rtdb_domain::tenant::TenantSelectors;
    use rtdb_trust::{access::Access, capability::Coverage, rights::{Right, RightSet}};

    let (api, dispatcher, records) = api_harness();
    let id = |id| Db(Uuid::from_u128(id));
    let (lost, foreign, absent) = (id(1), id(2), id(3));
    let (reader, stranger) = (one_database(&api, 8, Access::READ_LOSS_HOLDS, lost), one_database(&api, 9, Access::READ_LOSS_HOLDS, lost));
    for (db, creator) in [(lost, &reader.creator), (foreign, &stranger.creator)] {
        records.create_named(&Cell::new("cell-1"), db, &NamedRecord {
            birth_access: Some(TenantAccess::restricted(TenantSelectors::provision(creator.clone(), None).unwrap(), Default::default())),
            ..NamedRecord::new(db.to_string(), rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
        }).await.unwrap();
    }
    let read = |db: Db| LossHoldsQuestion::try_from(&proto::ReadLossHoldsRequest {
        cell: "cell-1".into(), lost_database_id: db.0.as_bytes().to_vec().into(),
    }).unwrap();
    let decide = |db: Db| LossHoldsOrder::try_from(&proto::DecideLossHoldsRequest {
        loss: Some(proto::LossNamed {
            cell: "cell-1".into(), lost_database_id: db.0.as_bytes().to_vec().into(),
            successor_database_id: id(7).0.as_bytes().to_vec().into(), end_version: Some(4),
        }),
        decision: Some(proto::LossHoldDecision {
            decision: Some(proto::loss_hold_decision::Decision::Standalone(Default::default())),
        }),
    }).unwrap();
    let decided = async |caller: &super::super::BoundLifecycle, db: Db|
        caller.decide_loss_holds(decide(db)).await.map_err(WriteRefused::into_reason);
    let forbidden = Reason::Forbidden(Empty {});

    let all = Access::from_bits(0x3fff).unwrap();
    let without = |own: Access| Access::from_bits(all.bits() & !own.bits()).unwrap();
    for caller in [
        one_database(&api, 8, without(Access::READ_LOSS_HOLDS), lost), stranger, one_database(&api, 8, all, foreign),
        assigned(&api, 8, RightSet::only(Right::Read), all, Coverage::Cell),
    ] {
        assert_eq!(caller.reads().read_loss_holds(read(lost)).await, Err(forbidden.clone()));
    }
    for caller in [
        one_database(&api, 8, without(Access::DECIDE_LOSS_HOLDS), lost), one_database(&api, 9, all, lost),
        one_database(&api, 8, all, foreign), assigned(&api, 8, RightSet::only(Right::Read), all, Coverage::Cell),
    ] {
        assert_eq!(decided(&caller, lost).await, Err(forbidden.clone()));
    }
    for db in [foreign, absent] {
        let caller = one_database(&api, 8, all, db);
        assert_eq!(caller.reads().read_loss_holds(read(db)).await, Err(forbidden.clone()), "{db}");
        assert_eq!(decided(&caller, db).await, Err(forbidden.clone()), "{db}");
    }
    let operator = super::super::BoundLifecycle { capability: None, ..one_database(&api, 8, all, lost) };
    assert_eq!(operator.reads().read_loss_holds(read(lost)).await, Err(forbidden.clone()));
    assert_eq!(decided(&operator, lost).await, Err(forbidden));
    assert!(dispatcher.acts.lock().is_empty() && dispatcher.reads.lock().is_empty(), "a refused call reaches no pool");

    assert!(matches!(reader.reads().read_loss_holds(read(lost)).await, Ok(Answer::NotOpen(_))));
    let loss = LossNamed { database: lost.0, successor: id(7).0, end_version: Version(4) };
    *dispatcher.loss.lock() = Some(LossHolds { loss, end_at: 4, above_end: AboveEnd::Unknown, state: LossHoldState::Waiting { since_micros: 5 } });
    let decider = one_database(&api, 8, Access::DECIDE_LOSS_HOLDS, lost);
    assert!(matches!(decided(&decider, lost).await, Ok(Answer::Holds(_))));
    assert_eq!((dispatcher.reads.lock().len(), dispatcher.acts.lock().len()), (1, 1));
}

/// The list names the forks of the caller's audience and the unattached ones. It counts every other fork once, whatever page
/// it is on, and its cursor is never the id of one that it withheld.
#[tokio::test]
async fn a_fork_list_names_only_what_its_caller_reaches_and_counts_the_rest() {
    use crate::protocol::decode::cell::DecodedListForks;
    use proto::{fork_listing::State, forks_page::More};
    use rtdb_cell::lifecycle::{desk::{ForkEntry, ForkState, ForksView}, fork_list_step::ForkGrowth};
    use rtdb_cell_records::{records::NamedRecord, standing::{Service, SuspensionParty, TerminalDecision}};
    use rtdb_database::attached::TenantAccess;
    use rtdb_domain::tenant::TenantSelectors;
    use rtdb_trust::{access::Access, capability::Coverage, rights::{Right, RightSet}};

    let (api, dispatcher, records) = api_harness();
    let id = |id| Db(Uuid::from_u128(id));
    let bound = |seed, access| one_database(&api, seed, access, id(1));
    let (owner, stranger) = (bound(8, Access::READ_SUSPENSION), bound(9, Access::READ_SUSPENSION));
    let of = |caller: &super::super::BoundLifecycle|
        TenantAccess::restricted(TenantSelectors::provision(caller.creator.clone(), None).unwrap(), Default::default());
    for (db, access) in [
        (id(1), of(&owner)), (id(2), of(&stranger)), (id(3), of(&stranger)), (id(4), of(&owner)), (id(5), of(&stranger)),
        (id(6), TenantAccess::Hidden), (id(7), of(&stranger)),
    ] {
        records.create_named(&Cell::new("cell-1"), db, &NamedRecord {
            birth_access: Some(access),
            ..NamedRecord::new(db.to_string(), rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
        }).await.unwrap();
    }
    let suspended = Standing::Live {
        service: Service::Suspended {
            identity: SuspensionId { database_id: id(1).0, writer_epoch: 2, retry_key: vec![1; 16], began_by: SuspensionParty::caller("owner") },
            fence: SuspensionCut { head_position: 0, cut_version: Version(0), head_version: 3, time_micros: None, frame_digest: None },
            cut: SuspensionCut { head_position: 0, cut_version: Version(0), head_version: 3, time_micros: None, frame_digest: None },
            verified_through: 0, non_erase_at: None, fence_sealed: None, retired_through: 1, relied_on: false,
        },
        quarantine: None, retired_move: None, unbound: false,
    };
    let head = |standing: &Standing| HeadView { version: 3, position: rtdb_value::coord::Lsn(0), time_micros: None, writer_epoch: 2, standing: standing.clone() };
    let living = |child| ForkEntry { child: id(child), birth: None, state: ForkState::Living };
    let page = |forks, next| ForksView { head: head(&suspended), growth: ForkGrowth::Paused, forks, next };
    let lost = ForkEntry { state: ForkState::Lost { successor: id(9) }, ..living(4) };
    *dispatcher.forks.lock() = [
        (None, page(vec![living(2), living(3)], Some(id(3)))),
        (Some(id(3)), page(vec![lost, living(5)], Some(id(5)))),
        (Some(id(4)), page(vec![living(5), living(6), living(7), living(8)], None)),
    ].into();
    let list = |after: Option<u128>| DecodedListForks { scope: ScopeRef { database_id: id(1), writer_epoch: 2 }, after: after.map(id) };
    let named = |page: &proto::ForksPage| page.forks.iter().map(|fork| (fork.database_id.clone(), fork.state(), fork.attached)).collect::<Vec<_>>();

    let first = owner.reads().list_forks(list(None)).await.unwrap();
    assert!(matches!(first.more, Some(More::Suspended(_))));
    assert_eq!(named(&first), [(super::wire(id(4)), State::Lost, true)]);
    assert_eq!(first.forks[0].successor, super::wire(id(9)));
    assert_eq!((first.withheld, &first.next), (Some(2), &super::wire(id(4))), "the withheld fork behind the cursor is not counted yet");
    let last = owner.reads().list_forks(list(Some(4))).await.unwrap();
    assert_eq!(named(&last), [(super::wire(id(6)), State::Living, false)]);
    assert_eq!((last.withheld, last.next.is_empty()), (Some(3), true), "one without a birth record is counted too");

    // Another suspension than the one asked for ends the paging.
    let later = DecodedListForks { scope: ScopeRef { database_id: id(1), writer_epoch: 3 }, ..list(Some(4)) };
    assert!(matches!(owner.reads().list_forks(later).await, Err(Reason::Suspended(_))));
    // A dropped database answers under any epoch, and is final.
    let dropped = ForksView { head: head(&Standing::Ended(TerminalDecision::Dropped { end_position: 0 })), growth: ForkGrowth::Never, ..page(vec![], None) };
    dispatcher.forks.lock().insert(None, dropped);
    let ended = owner.reads().list_forks(DecodedListForks { after: None, ..later }).await.unwrap();
    assert_eq!(ended.more, Some(More::Never(Empty {})));

    dispatcher.forks.lock().clear();
    assert_eq!(owner.reads().list_forks(list(None)).await, Err(Reason::Unavailable(Empty {})), "a birth without a head yet is no end");

    let reads = dispatcher.reads.lock().len();
    assert_eq!(stranger.reads().list_forks(list(None)).await, Err(Reason::Forbidden(Empty {})));
    for access in [Access::RECOVER, Access::SHAPE, Access::SUSPEND] {
        assert_eq!(bound(8, access).reads().list_forks(list(None)).await, Err(Reason::Forbidden(Empty {})), "{access:?}");
    }
    let everywhere = assigned(&api, 8, RightSet::only(Right::Read), Access::READ_SUSPENSION, Coverage::Cell);
    assert_eq!(everywhere.reads().list_forks(list(None)).await, Err(Reason::Forbidden(Empty {})), "a grant over the cell names no database");
    assert_eq!(dispatcher.reads.lock().len(), reads, "a refused call reaches no pool");
}

/// Two databases of one audience under a grant for the first, and a later database that takes the first one's name.
#[tokio::test]
async fn a_grant_over_one_database_is_refused_on_every_other_also_under_its_name() {
    use crate::protocol::decode::cell::{DecodedReadSuspension, DecodedSuspend};
    use rtdb_cell_records::records::{HoldDecision, NamedRecord};
    use rtdb_database::attached::TenantAccess;
    use rtdb_domain::tenant::TenantSelectors;
    use rtdb_trust::{access::Access, capability::{Coverage, LabelCoverage}, rights::{Right, RightSet}};
    use super::super::Verb;

    let (api, dispatcher, records) = api_harness();
    let id = |id| Db(Uuid::from_u128(id));
    let (own, sibling, later, absent) = (id(1), id(2), id(3), id(4));
    let acts = Access::SUSPEND.union(Access::READ_SUSPENSION).union(Access::RESUME).union(Access::DROP);
    let grant = assigned(&api, 8, RightSet::only(Right::Read), acts.union(Access::RECOVER),
        Coverage::Database { id: own.0.into_bytes(), birth_key: vec![9], labels: LabelCoverage::All });
    let birth = |name: &str, feed_key: u8| NamedRecord {
        feed_key: vec![feed_key],
        birth_access: Some(TenantAccess::restricted(TenantSelectors::provision(grant.creator.clone(), None).unwrap(), Default::default())),
        ..NamedRecord::new(name, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
    };
    records.create_named(&Cell::new("cell-1"), own, &birth("orders", 9)).await.unwrap();
    records.create_named(&Cell::new("cell-1"), sibling, &birth("invoices", 8)).await.unwrap();
    let scope = |db| ScopeRef { database_id: db, writer_epoch: 2 };
    let suspend = |db| DecodedSuspend { scope: scope(db), retry_key: issued_key(6) };
    let resume = |db| DecodedResume {
        scope: scope(db), retry_key: issued_key(9), suspension_retry_key: issued_key(6),
        expected: TerminalCut { position: 5, time_micros: Some(500) },
    };
    let drop = |db| DecodedDrop {
        scope: scope(db), retry_key: issued_key(1), caller_label: Bytes::from_static(b"retirement"),
        holds: HoldStatement { dropped: db, listed: db, restore: None, decision: HoldDecision::TargetOnly },
        owed_counters_abandoned: false,
    };
    let forbidden = Reason::Forbidden(Empty {});
    assert_eq!(grant.admit(Verb::Split), Err(forbidden.clone()), "a split needs a right of its own");

    let refused = |db| {
        let (grant, forbidden) = (&grant, forbidden.clone());
        async move {
            assert_eq!(reason_of(grant.suspend(suspend(db)).await), Err(forbidden.clone()), "{db}");
            assert_eq!(grant.reads().read_suspension(DecodedReadSuspension(scope(db))).await, Err(forbidden.clone()), "{db}");
            assert_eq!(reason_of(grant.resume(resume(db)).await), Err(forbidden.clone()), "{db}");
            assert_eq!(reason_of(grant.drop_database(drop(db)).await), Err(forbidden), "{db}");
        }
    };
    refused(sibling).await;
    refused(absent).await;
    assert!(dispatcher.acts.lock().is_empty() && dispatcher.reads.lock().is_empty(), "a refused call reaches no pool");

    assert!(grant.suspend(suspend(own)).await.is_ok());
    assert!(grant.reads().read_suspension(DecodedReadSuspension(scope(own))).await.is_ok());
    assert!(grant.resume(resume(own)).await.is_ok());
    assert!(grant.drop_database(drop(own)).await.is_ok());
    let acts = dispatcher.acts.lock().len();

    records.forget_named(&Cell::new("cell-1"), own).await.unwrap();
    records.create_named(&Cell::new("cell-1"), later, &birth("orders", 7)).await.unwrap();
    refused(later).await;
    // The same id at another birth. No receipt of the caller names these orders.
    records.create_named(&Cell::new("cell-1"), own, &birth("orders", 7)).await.unwrap();
    assert_eq!(reason_of(grant.suspend(DecodedSuspend { retry_key: issued_key(5), ..suspend(own) }).await), Err(forbidden.clone()));
    assert_eq!(grant.reads().read_suspension(DecodedReadSuspension(scope(own))).await, Err(forbidden));
    assert_eq!(dispatcher.acts.lock().len(), acts);
}

/// The grant names the id and the birth key of the database that may be born, and its holder chooses neither.
#[tokio::test]
async fn a_grant_over_one_database_creates_only_the_database_that_it_names() {
    use rtdb_trust::{access::Access, capability::{Coverage, LabelCoverage}, rights::{Right, RightSet}};

    let (api, dispatcher, _) = api_harness();
    let (own, other) = (Uuid::from_u128(1), Uuid::from_u128(2));
    let over = |birth_key: Vec<u8>, access| assigned(&api, 8, RightSet::only(Right::Read), access,
        Coverage::Database { id: own.into_bytes(), birth_key, labels: LabelCoverage::All });
    let create = |database: Uuid, feed_key: &'static [u8], name: String| DecodedCreate::try_from(proto::CreateRequest {
        name, pool_class: "installation".into(), database_id: Bytes::copy_from_slice(database.as_bytes()),
        retry_key: issued_key(7), feed_key: Bytes::from_static(feed_key), statement: Bytes::from_static(&[0x5a; 32]),
        class: proto::DatabaseClass::Data.into(), ..Default::default()
    }).unwrap();
    let named = |database: Uuid| format!("{}.data", database.simple());
    let forbidden = Reason::Forbidden(Empty {});

    let grant = over(vec![9], Access::RECOVER);
    for refused in [
        create(other, &[9], named(own)), create(other, &[9], named(other)),
        create(own, &[8], named(own)), create(own, &[], named(own)),
        create(own, &[9], "orders".into()), create(own, &[9], named(other)),
    ] {
        assert_eq!(reason_of(grant.create(refused.clone()).await), Err(forbidden.clone()), "{:?}", refused.placement);
    }
    let shape = over(vec![9], Access::SHAPE);
    assert_eq!(reason_of(shape.create(create(own, &[9], named(own))).await), Err(forbidden), "Shape creates nothing");
    assert!(dispatcher.acts.lock().is_empty(), "a refused create reaches no pool");

    assert!(grant.create(create(own, &[9], named(own))).await.is_ok());
    assert_eq!(dispatcher.acts.lock().len(), 1);
}

/// The end of a pool asks for Recover over the cell, which also creates and forks. The right to retire pools alone brings
/// neither of them.
#[tokio::test]
async fn a_grant_that_only_retires_pools_orders_nothing_of_a_database() {
    use rtdb_trust::{access::Access, capability::Coverage, rights::{Right, RightSet}};
    use super::super::Verb;

    let (api, _, _) = api_harness();
    let retire = RightSet::only(Right::RetirePool);
    let all = Access::from_bits(0x3fff).unwrap();
    for access in [Access::RECOVER, Access::SHAPE, all] {
        let grant = assigned(&api, 8, retire, access, Coverage::Cell);
        for verb in [Verb::Create, Verb::Fork, Verb::DiscardFork, Verb::Attach, Verb::CopyAttach, Verb::Drop, Verb::ListForks] {
            assert_eq!(grant.admit(verb), Err(Reason::Forbidden(Empty {})), "{access:?} {verb:?}");
        }
    }
    for rights in [RightSet::only(Right::Read), retire.with(Right::Read)] {
        let grant = assigned(&api, 8, rights, Access::RECOVER, Coverage::Cell);
        for verb in [Verb::Create, Verb::Fork, Verb::DiscardFork, Verb::Attach] {
            assert!(grant.admit(verb).is_ok(), "{verb:?}");
        }
    }
}

/// Without a feed key the database takes its id for one, and the grant names that.
#[tokio::test]
async fn a_create_without_a_feed_key_is_compared_under_the_id() {
    use rtdb_trust::{access::Access, capability::{Coverage, LabelCoverage}, rights::{Right, RightSet}};

    let (api, _, _) = api_harness();
    let own = Uuid::from_u128(1);
    let grant = assigned(&api, 8, RightSet::only(Right::Read), Access::RECOVER,
        Coverage::Database { id: own.into_bytes(), birth_key: own.as_bytes().to_vec(), labels: LabelCoverage::All });
    let create = DecodedCreate::try_from(proto::CreateRequest {
        name: format!("{}.data", own.simple()), pool_class: "installation".into(),
        database_id: Bytes::copy_from_slice(own.as_bytes()), retry_key: issued_key(7),
        statement: Bytes::from_static(&[0x5a; 32]), class: proto::DatabaseClass::Data.into(), ..Default::default()
    }).unwrap();
    assert!(grant.create(create).await.is_ok());
}

#[tokio::test]
async fn an_id_that_another_birth_holds_is_told_only_to_a_caller_that_reaches_it() {
    use rtdb_trust::{access::Access, capability::{Coverage, LabelCoverage}, rights::{Right, RightSet}};

    let (api, dispatcher, _) = api_harness();
    let own = Uuid::from_u128(1);
    let create = |key: u8| DecodedCreate::try_from(proto::CreateRequest {
        name: format!("{}.data", own.simple()), pool_class: "installation".into(),
        database_id: Bytes::copy_from_slice(own.as_bytes()), retry_key: issued_key(key),
        statement: Bytes::from_static(&[0x5a; 32]), class: proto::DatabaseClass::Data.into(), ..Default::default()
    }).unwrap();
    let grant = assigned(&api, 8, RightSet::only(Right::Read), Access::RECOVER,
        Coverage::Database { id: own.into_bytes(), birth_key: own.as_bytes().to_vec(), labels: LabelCoverage::All });
    grant.create(create(7)).await.unwrap();
    // This fixture declares the birth at the desk, where another key is another birth.
    assert_eq!(reason_of(grant.create(create(8)).await), Err(Reason::DatabaseIdTaken(Empty {})));

    let stranger = assigned(&api, 9, RightSet::only(Right::Read), Access::RECOVER, Coverage::Cell);
    assert_eq!(reason_of(stranger.create(create(9)).await), Err(Reason::Forbidden(Empty {})), "a grant over the cell says nothing about whose the id is");
    assert_eq!(dispatcher.acts.lock().len(), 1);
}

#[tokio::test]
async fn a_birth_that_ended_unborn_is_told_only_to_the_hosted_caller_that_ordered_it() {
    use rtdb_cell_records::records::UnbornBirth;
    use rtdb_trust::{access::Access, capability::{Coverage, LabelCoverage}, rights::{Right, RightSet}};

    let (api, dispatcher, records) = api_harness_for(true);
    dispatcher.fenced.store(true, std::sync::atomic::Ordering::SeqCst);
    let own = Uuid::from_u128(1);
    let (cell, db) = (Cell::new("cell-1"), Db(own));
    let create = |key: u8| DecodedCreate::try_from(proto::CreateRequest {
        name: format!("{}.data", own.simple()), pool_class: "installation".into(),
        database_id: Bytes::copy_from_slice(own.as_bytes()), retry_key: issued_key(key),
        statement: Bytes::from_static(&[0x5a; 32]), class: proto::DatabaseClass::Data.into(), ..Default::default()
    }).unwrap();
    let grant = assigned(&api, 8, RightSet::only(Right::Read), Access::RECOVER,
        Coverage::Database { id: own.into_bytes(), birth_key: own.as_bytes().to_vec(), labels: LabelCoverage::All });
    let stranger = assigned(&api, 9, RightSet::only(Right::Read), Access::RECOVER, Coverage::Cell);
    let (ended, forbidden) = (Err(Reason::BirthEndedUnborn(Empty {})), Err(Reason::Forbidden(Empty {})));

    grant.create(create(7)).await.unwrap_err();
    assert_eq!(reason_of(grant.create(create(8)).await), ended);
    assert_eq!(reason_of(stranger.create(create(9)).await), forbidden);

    let reserved = records.named(&cell, db).await.unwrap().unwrap().value.provisioned.unwrap();
    records.record_unborn(&cell, db, &UnbornBirth::of(db, &reserved).unwrap()).await.unwrap();
    records.forget_named(&cell, db).await.unwrap();
    assert_eq!(reason_of(grant.create(create(10)).await), ended, "also after disposal");
    assert_eq!(reason_of(stranger.create(create(11)).await), forbidden);
}

/// The caller sends the discard as its original fork request. The receipt of the fork made it a key conflict, for as long as
/// that receipt stood.
#[tokio::test]
async fn a_caller_discards_the_fork_that_it_ordered() {
    use crate::protocol::decode::cell::DecodedFork;
    use rtdb_cell_records::records::{ForkRetryKey, ReceiptRecord};

    let (api, dispatcher, records) = api_harness();
    let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("pool-1") };
    let retry_key = ForkRetryKey::from_wire(&[1i64.to_be_bytes(), [7; 8], [7; 8], [7; 8]].concat()).unwrap();
    let child = Db(Uuid::from_u128(5));
    let fork = DecodedFork {
        custody_edep: None, statement: None, audience: None, purpose: rtdb_history::lineage::ForkPurpose::Branch,
        child, parent: Db(Uuid::from_u128(1)), cut: TerminalCut { position: 7, time_micros: None },
        filter: None, mode: Some(proto::ForkMode::Order), feed_key: vec![9], retry_key, evidence: vec![],
    };
    let forked = records.receipt_key(&Pool::new("pool-1"), &retry_key.receipt_key("alice")).unwrap();
    let receipt = ReceiptRecord {
        request_fingerprint: [9; 32], planned: None, fork_expires_at: None, drop_plan: None, loss_plan: None, brought_by: None, ordered_again: false,
        outcome: Some(LifecycleOutcome::Refused { code: "fork".into(), message: "The answer of the fork".into() }),
        issued_at_millis: 1,
    };
    records.receipts().create(&forked, &receipt).await.unwrap();

    let first = api.dispatch(&caller, None, None, Request::DiscardFork(fork.clone())).await.unwrap();
    assert!(matches!(&first, Done::ForkDiscarded(discarded) if discarded.database_id[..] == child.0.as_bytes()[..]));
    assert_eq!(api.dispatch(&caller, None, None, Request::DiscardFork(fork)).await.unwrap(), first);
    assert_eq!(dispatcher.acts.lock().len(), 1, "a repeated discard answers its receipt");
    assert_eq!(records.receipts().read(&forked).await.unwrap().unwrap().value, receipt, "the fork keeps its own");
}

/// The target of a discard is what its record and the child's terminal envelope keep, and no erase reaches either.
#[tokio::test]
async fn a_discard_says_that_its_fork_has_a_filter_and_never_which() {
    use crate::protocol::decode::cell::DecodedFork;
    use rtdb_cell_records::records::ForkRetryKey;
    use rtdb_history::fork_filter::ForkFilter;

    let (api, dispatcher, records) = api_harness();
    let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("pool-1") };
    let filter = ForkFilter::family(rtdb_value::id::TableRef::new("app", "secret-table"), b"secret-place").unwrap();
    let fork = DecodedFork {
        custody_edep: None, statement: None, audience: None, purpose: rtdb_history::lineage::ForkPurpose::Branch,
        child: Db(Uuid::from_u128(5)), parent: Db(Uuid::from_u128(1)), cut: TerminalCut { position: 7, time_micros: Some(9) },
        filter: Some(filter), mode: Some(proto::ForkMode::Order), feed_key: vec![9],
        retry_key: ForkRetryKey::from_wire(&[1i64.to_be_bytes(), [7; 8], [7; 8], [7; 8]].concat()).unwrap(), evidence: vec![],
    };
    records.publish_unnamed_route(&Cell::new("cell-1"), &api.pool, fork.parent).await.unwrap();
    // The test pool dispatches the preparation but signs no birth.
    api.dispatch(&caller, None, None, Request::Fork(fork.clone())).await.unwrap_err();
    let bob = CallerScope::Pool { principal: "bob".into(), pool: Pool::new("pool-1") };
    let other = ForkFilter::family(rtdb_value::id::TableRef::new("app", "secret-table"), b"another-place").unwrap();
    api.dispatch(&bob, None, None, Request::DiscardFork(DecodedFork { filter: Some(other), ..fork })).await.unwrap();
    let acts = dispatcher.acts.lock();
    let [LifecycleAct::PrepareFork { reservation, .. }, LifecycleAct::DiscardFork { order, target, .. }] = &acts[..]
        else { panic!("one preparation and one discard are dispatched") };
    assert_eq!(*reservation, order.reservation);
    assert_eq!(
        serde_json::to_value(target).unwrap(),
        serde_json::json!({ "parent": target.parent, "cut": target.cut, "filtered": true, "feed_key": [9] }),
    );
}

/// A fork that was born and ended is told as that to a caller that it can be tied to, and never as one that lives.
#[tokio::test]
async fn the_end_of_a_fork_is_told_to_whoever_forked_it_and_to_nobody_else() {
    use crate::protocol::decode::cell::DecodedFork;
    use rtdb_cell_records::records::{DatabaseEnd, EndedAccess, EndedAt, EndedDatabase, ForkRetryKey, ForkSource, LossRecord, NamedRecord};
    use rtdb_database::attached::TenantAccess;
    use rtdb_domain::tenant::TenantSelectors;
    use rtdb_trust::{access::Access, capability::Coverage, rights::{Right, RightSet}};

    let (api, dispatcher, records) = api_harness();
    let id = |id| Db(Uuid::from_u128(id));
    let (own, other, successor) = (id(1), id(2), id(9));
    let caller = assigned(&api, 8, RightSet::only(Right::Read), Access::RECOVER.union(Access::SHAPE), Coverage::Cell);
    let cut = TerminalCut { position: 7, time_micros: None };
    let birth = |parent: Option<Db>| NamedRecord {
        feed_key: vec![9], fork_source: parent.map(|parent| ForkSource { parent, cut }),
        birth_access: Some(TenantAccess::restricted(TenantSelectors::provision(caller.creator.clone(), None).unwrap(), Default::default())),
        ..NamedRecord::new(Uuid::from_u128(77).to_string(), rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
    };
    let cell = Cell::new("cell-1");
    records.create_named(&cell, own, &birth(None)).await.unwrap();
    let (standing, disposed, foreign, unknown) = (id(11), id(12), id(13), id(14));
    records.create_named(&cell, standing, &birth(Some(own))).await.unwrap();
    for (child, parent) in [(disposed, own), (foreign, other)] {
        let access = EndedAccess::of(child, &Pool::new("pool"), &Default::default());
        records.record_end(&cell, child, &EndedDatabase::of(child, &birth(Some(parent)), DatabaseEnd::Dropped, EndedAt::default(), access)).await.unwrap();
    }
    let replay = |child| DecodedFork {
        custody_edep: None, statement: None, audience: None, purpose: rtdb_history::lineage::ForkPurpose::Branch, child, parent: own, cut,
        filter: None, mode: Some(proto::ForkMode::ReplayOnly), feed_key: vec![9],
        retry_key: ForkRetryKey::from_wire(&[0; 32]).unwrap(), evidence: vec![],
    };
    let ended = |end| Some(LifecycleReadAnswer::ForkEnded { end, birth: None, unread: false });
    let lost = || DatabaseEnd::Lost(LossRecord::decided(successor, None));

    for (end, cause) in [(DatabaseEnd::Dropped, GoneCause::Dropped), (DatabaseEnd::Ended, GoneCause::Ended), (lost(), GoneCause::Lost)] {
        *dispatcher.fork.lock() = ended(end);
        for child in [standing, disposed] {
            let Ok(crate::cell::lifecycle::ForkAnswer::Ended(told)) = caller.fork(replay(child)).await else { panic!("{child} ended") };
            assert_eq!(told.cause, i32::from(cause), "{child}");
            let resolve = DecodedFork { mode: Some(proto::ForkMode::ResolveForkExpiry), ..replay(child) };
            assert_eq!(caller.fork(resolve).await.unwrap(), crate::cell::lifecycle::ForkAnswer::Ended(told));
        }
        assert_eq!(reason_of(caller.fork(replay(foreign)).await), Err(Reason::Forbidden(Empty {})), "it was forked from another database");
    }
    // Nothing says whose fork this was, so the caller learns only that the id bears none.
    for (end, told) in [
        (DatabaseEnd::Dropped, Reason::ForkIdSpent(Empty {})), (DatabaseEnd::Ended, Reason::ForkIdSpent(Empty {})),
        (lost(), unavailable()),
    ] {
        *dispatcher.fork.lock() = ended(end);
        assert_eq!(reason_of(caller.fork(replay(unknown)).await), Err(told));
    }
    *dispatcher.fork.lock() = Some(LifecycleReadAnswer::ForkEnded { end: DatabaseEnd::Dropped, birth: None, unread: true });
    assert_eq!(reason_of(caller.fork(replay(unknown)).await), Err(unavailable()), "the birth that was not read may be the caller's");
    *dispatcher.fork.lock() = Some(LifecycleReadAnswer::ForkUnsettled);
    assert_eq!(reason_of(caller.fork(replay(unknown)).await), Err(unavailable()), "a fork under way is no missing one");
}

/// The expiry or a drop won over the discard. The caller learns which end it was only where the evidence names its fork.
#[tokio::test]
async fn a_discard_of_an_ended_fork_says_how_it_ended_only_where_the_evidence_names_that_fork() {
    use crate::protocol::decode::cell::DecodedFork;
    use rtdb_cell_records::records::{EndedAccess, EndedAt, EndedDatabase, ForkRetryKey, NamedRecord};

    let (api, dispatcher, records) = api_harness();
    let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("pool-1") };
    let id = |id| Db(Uuid::from_u128(id));
    let (parent, cut, cell) = (id(1), TerminalCut { position: 7, time_micros: None }, Cell::new("cell-1"));
    let birth = |parent| NamedRecord {
        feed_key: vec![9], fork_source: Some(ForkSource { parent, cut }),
        ..NamedRecord::new(Uuid::from_u128(77).to_string(), rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
    };
    let (recorded, forgotten, disposed, foreign) = (id(11), id(12), id(13), id(14));
    records.create_named(&cell, recorded, &birth(parent)).await.unwrap();
    for (child, of) in [(disposed, parent), (foreign, id(2))] {
        let access = EndedAccess::of(child, &Pool::new("pool-1"), &Default::default());
        records.record_end(&cell, child, &EndedDatabase::of(child, &birth(of), DatabaseEnd::Dropped, EndedAt::default(), access)).await.unwrap();
    }
    let key = std::sync::atomic::AtomicU8::new(1);
    let discard = async |child| {
        let nonce = key.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        api.dispatch(&caller, None, None, Request::DiscardFork(DecodedFork {
            custody_edep: None, statement: None, audience: None, purpose: rtdb_history::lineage::ForkPurpose::Branch, child, parent, cut,
            filter: None, mode: Some(proto::ForkMode::Order), feed_key: vec![9], evidence: vec![],
            retry_key: ForkRetryKey::from_wire(&[1i64.to_be_bytes(), [nonce; 8], [nonce; 8], [nonce; 8]].concat()).unwrap(),
        })).await.unwrap_err().reason().clone()
    };

    *dispatcher.fork.lock() = Some(LifecycleReadAnswer::ForkBirth(None));
    assert_eq!(discard(recorded).await, Reason::BirthEndedUnborn(Empty {}));
    assert_eq!(discard(forgotten).await, Reason::ForkIdSpent(Empty {}));

    let ended = |unread| Some(LifecycleReadAnswer::ForkEnded { end: DatabaseEnd::Dropped, birth: None, unread });
    *dispatcher.fork.lock() = ended(false);
    assert!(matches!(discard(recorded).await, Reason::Gone(told) if told.cause == i32::from(GoneCause::Dropped)));
    assert_eq!(discard(disposed).await, Reason::ForkIdSpent(Empty {}), "the kept end does not name the cut");
    let another = Anomaly::from_code(rtdb_log::errors::FORK_DISPOSITION, "The disposal names another fork reservation");
    assert_eq!(discard(foreign).await, refusal(&another), "it was forked from another database");
    *dispatcher.fork.lock() = ended(true);
    assert_eq!(discard(forgotten).await, unavailable(), "the birth that was not read may name this fork");
}

/// The verbs that make a child of a database, publish it or split the database.
#[tokio::test]
async fn a_hosted_caller_forks_attaches_and_splits_only_a_database_that_it_reaches() {
    use crate::protocol::decode::cell::{AttachAudience, DecodedAttach, DecodedFork};
    use rtdb_cell_records::records::{ForkRetryKey, ForkSource, NamedRecord};
    use rtdb_database::attached::TenantAccess;
    use rtdb_domain::tenant::TenantSelectors;
    use rtdb_trust::{access::Access, capability::{Coverage, LabelCoverage}, rights::{Right, RightSet}};

    let (api, dispatcher, records) = api_harness();
    let id = |id| Db(Uuid::from_u128(id));
    let (own, foreign, absent, foreign_child) = (id(1), id(2), id(3), id(4));
    let bits = Access::RECOVER.union(Access::SHAPE);
    let cell_wide = assigned(&api, 8, RightSet::only(Right::Read), bits, Coverage::Cell);
    let narrow = assigned(&api, 8, RightSet::only(Right::Read), bits,
        Coverage::Database { id: own.0.into_bytes(), birth_key: vec![9], labels: LabelCoverage::All });
    let splitter = |db: Db, access| assigned(&api, 8, RightSet::only(Right::Read), access,
        Coverage::Database { id: db.0.into_bytes(), birth_key: vec![9], labels: LabelCoverage::All });
    let stranger = assigned(&api, 9, RightSet::only(Right::Read), bits, Coverage::Cell);
    let cut = TerminalCut { position: 7, time_micros: None };
    let birth = |of: &super::super::BoundLifecycle, fork_source| NamedRecord {
        feed_key: vec![9], fork_source,
        birth_access: Some(TenantAccess::restricted(TenantSelectors::provision(of.creator.clone(), None).unwrap(), Default::default())),
        ..NamedRecord::new(Uuid::from_u128(77).to_string(), rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
    };
    let cell = Cell::new("cell-1");
    records.create_named(&cell, own, &birth(&cell_wide, None)).await.unwrap();
    records.create_named(&cell, foreign, &birth(&stranger, None)).await.unwrap();
    records.create_named(&cell, foreign_child, &birth(&stranger, Some(ForkSource { parent: foreign, cut }))).await.unwrap();
    let retry_key = ForkRetryKey::from_wire(&[0; 32]).unwrap();
    let fork = |parent, child, mode| DecodedFork {
        custody_edep: None, statement: None, audience: None, purpose: rtdb_history::lineage::ForkPurpose::Branch, child, parent, cut,
        filter: None, mode: Some(mode), feed_key: vec![9], retry_key, evidence: vec![],
    };
    // A Route read can race the recording of a reservation in the prior pool.
    // The current pool must neither replay a missing receipt nor order a discard.
    let reserved = id(5);
    records.create_named(&cell, reserved, &NamedRecord {
        fork_reservation_pool: Some(Pool::new("earlier")),
        ..birth(&cell_wide, Some(ForkSource { parent: own, cut }))
    }).await.unwrap();
    let replay = fork(own, reserved, proto::ForkMode::ReplayOnly);
    let discard = fork(own, reserved, proto::ForkMode::Order);
    assert_eq!(reason_of(narrow.fork(replay).await), Err(unavailable()));
    let resolve = fork(own, reserved, proto::ForkMode::ResolveForkExpiry);
    assert_eq!(reason_of(narrow.fork(resolve.clone()).await), Err(unavailable()));
    assert!(matches!(reason_of(narrow.discard_fork(resolve).await), Err(Reason::Unsupported(_))));
    assert_eq!(reason_of(narrow.discard_fork(discard.clone()).await), Err(unavailable()));
    assert_eq!(reason_of(narrow.discard_fork(DecodedFork { feed_key: vec![10], ..discard }).await), Err(Reason::Forbidden(Empty {})));
    assert!(dispatcher.acts.lock().is_empty() && dispatcher.reads.lock().is_empty());

    // Every key here was made at time zero, and no watermark has passed it.
    let forbidden = Reason::Forbidden(Empty {});
    for caller in [&cell_wide, &narrow] {
        for parent in [foreign, absent] {
            for mode in [proto::ForkMode::Order, proto::ForkMode::ReplayOnly, proto::ForkMode::ResolveForkExpiry] {
                assert_eq!(reason_of(caller.fork(fork(parent, id(5), mode)).await), Err(forbidden.clone()), "{parent}");
            }
            assert_eq!(reason_of(caller.discard_fork(fork(parent, id(5), proto::ForkMode::Order)).await), Err(forbidden.clone()), "{parent}");
        }
        // The parent is the caller's own, and the child is another tenant's.
        assert_eq!(reason_of(caller.fork(fork(own, foreign_child, proto::ForkMode::ReplayOnly)).await), Err(forbidden.clone()));
        assert_eq!(reason_of(caller.discard_fork(fork(own, foreign_child, proto::ForkMode::Order)).await), Err(forbidden.clone()));
    }
    for child in [foreign_child, absent] {
        assert_eq!(reason_of(narrow.attach(DecodedAttach {
            source: ForkSource { parent: own, cut }, feed_key: vec![9],
            child, fork_retry_key: retry_key, name: None, audience: AttachAudience::Inherited(None), ceilings: Default::default(),
        }).await), Err(forbidden.clone()), "{child}");
    }
    // The child is the caller's own, and the name is one that anybody could want, or belongs to another database.
    let own_child = id(6);
    records.create_named(&cell, own_child, &birth(&narrow, Some(ForkSource { parent: own, cut }))).await.unwrap();
    for name in ["orders".to_owned(), own.to_string(), format!("{own}."), format!("{own}-copy"), format!("{foreign}.copy")] {
        assert_eq!(reason_of(narrow.attach(DecodedAttach {
            source: ForkSource { parent: own, cut }, feed_key: vec![9],
            child: own_child, fork_retry_key: retry_key, name: Some(rtdb_cell_records::name::DatabaseName::parse(&name).unwrap()),
            audience: AttachAudience::Inherited(None), ceilings: Default::default(),
        }).await), Err(forbidden.clone()), "{name}");
    }
    let split_from = |db: Db, source: Option<Db>, mode: proto::LifecycleMode| DecodedSealTerminal::try_from(&proto::SealTerminalRequest {
        database_id: Bytes::copy_from_slice(db.0.as_bytes()), retry_key: issued_key(5),
        expected_head: Some(proto::NamedCut { database_id: Bytes::copy_from_slice(db.0.as_bytes()), position: Some(4), time_micros: Some(400) }),
        capture_digest: Bytes::from(vec![3; 32]), retain_for: Some(3_600), mode: mode.into(),
        cause: Some(proto::seal_terminal_request::Cause::Split(proto::TerminalSplit {
            source: source.map(|source| proto::Cut {
                database_id: Bytes::copy_from_slice(source.0.as_bytes()), position: Some(3), time_micros: Some(300),
            }),
            children: [11, 12].map(|child| proto::SplitChild {
                database_id: Bytes::copy_from_slice(Uuid::from_u128(child).as_bytes()), filter_digest: Bytes::from(vec![1; 32]),
            }).to_vec(),
        })),
    }).unwrap();
    for mode in [proto::LifecycleMode::Order, proto::LifecycleMode::ReplayOnly] {
        for db in [foreign, absent] {
            for caller in [splitter(own, Access::SPLIT), splitter(db, Access::SPLIT)] {
                assert_eq!(reason_of(caller.seal_terminal(split_from(db, None, mode)).await), Err(forbidden.clone()), "{db}");
            }
            assert_eq!(reason_of(splitter(own, Access::SPLIT).seal_terminal(split_from(own, Some(db), mode)).await), Err(forbidden.clone()), "forks of {db}");
        }
        // A worker that may fork ends no database by naming two forks of it, not even one of its own.
        for caller in [&cell_wide, &narrow, &splitter(own, Access::DROP)] {
            assert_eq!(reason_of(caller.seal_terminal(split_from(own, None, mode)).await), Err(forbidden.clone()));
        }
    }
    assert!(dispatcher.acts.lock().is_empty() && dispatcher.reads.lock().is_empty(), "a refused order reaches no pool");

    // The caller's own database, also with children that were forked from an ancestor in its audience.
    let ancestor = id(7);
    records.create_named(&cell, ancestor, &NamedRecord { feed_key: vec![8], ..birth(&cell_wide, None) }).await.unwrap();
    for source in [None, Some(own), Some(ancestor)] {
        let asked = reason_of(splitter(own, Access::SPLIT).seal_terminal(split_from(own, source, proto::LifecycleMode::ReplayOnly)).await);
        assert_eq!(asked, Err(Reason::NoDecision(Empty {})), "{source:?}");
    }

    // The same key as an actor of another cell is in no audience here. The receipt of its own order admits that order alone.
    let TenantSelector::CapabilityKey { key_digest, .. } = cell_wide.creator else { panic!("an assigned key names its actor") };
    let elsewhere = TenantSelector::CapabilityKey {
        cell: rtdb_domain::names::CellName::try_from("elsewhere".to_owned()).unwrap(), key_digest,
    };
    let visitor = super::super::BoundLifecycle {
        caller: CallerScope::Pool { principal: rtdb_trust::actor::lifecycle_principal(key_digest, &elsewhere), pool: api.pool.clone() },
        creator: elsewhere, ..splitter(own, Access::SPLIT)
    };
    let ask = |source| visitor.seal_terminal(split_from(own, source, proto::LifecycleMode::ReplayOnly));
    for source in [None, Some(own), Some(ancestor), Some(foreign)] {
        assert_eq!(reason_of(ask(source).await), Err(forbidden.clone()), "{source:?}");
    }
    let ordered = LifecycleRequest::SealTerminal {
        pool: api.pool.clone(), db: own, evidence: split_from(own, Some(ancestor), proto::LifecycleMode::Order).evidence,
    };
    let key = ReceiptKey::issued(visitor.caller.principal(), &issued_key(5)).unwrap();
    api.desk.admit(&visitor.caller, &key, 1, ordered).await.unwrap();
    assert_eq!(reason_of(ask(Some(ancestor)).await), Err(Reason::NoDecision(Empty {})));
    for source in [None, Some(own), Some(foreign)] {
        assert_eq!(reason_of(ask(source).await), Err(forbidden.clone()), "{source:?}");
    }
}

/// Control can verify no account, so an order of one stops at the node and says what is missing.
#[tokio::test]
async fn an_account_orders_no_birth_and_no_attach() {
    use crate::protocol::decode::cell::{AttachAudience, DecodedAttach};

    let (api, dispatcher, records) = api_harness();
    let account = rtdb_domain::tenant::TenantSelector::Local {
        realm: api.installation_realm().unwrap(), subject: "alice".into(),
        incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]),
    };
    let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("pool-1") };
    let db = Db(Uuid::from_u128(42));
    let create = DecodedCreate::try_from(proto::CreateRequest {
        name: "orders".into(), pool_class: "installation".into(), database_id: Bytes::copy_from_slice(db.0.as_bytes()),
        retry_key: issued_key(7), statement: Bytes::from_static(&[0x5a; 32]), class: proto::DatabaseClass::Data.into(), ..Default::default()
    }).unwrap();
    let attach = DecodedAttach {
        source: rtdb_cell_records::records::ForkSource { parent: Db(Uuid::from_u128(1)), cut: TerminalCut { position: 7, time_micros: Some(1) } },
        feed_key: db.0.as_bytes().to_vec(),
        child: db, fork_retry_key: rtdb_cell_records::records::ForkRetryKey::from_wire(&[0; 32]).unwrap(), name: None,
        audience: AttachAudience::Inherited(None), ceilings: Default::default(),
    };
    for order in [Request::Create(create), Request::Attach(attach)] {
        let refused = reason_of(api.dispatch(&caller, Some(&account), None, order).await);
        assert!(matches!(refused, Err(Reason::LifecycleCapabilityRequired(_))));
    }
    assert!(dispatcher.acts.lock().is_empty());
    assert!(records.named(api.desk.cell(), db).await.unwrap().is_none());
}

/// Another Control can have admitted the order before it stopped, so the refusal of this one decides nothing.
#[test]
fn a_refusal_after_an_unanswered_control_leaves_the_order_open() {
    let refused = Anomaly::from_code(rtdb_cell_records::errors::ACCESS_DENIED, "not admitted");
    let reason = placement_refusal(&refused);
    assert!(matches!(reason, Reason::Forbidden(_) | Reason::Unauthorized(_)));
    assert_eq!(placement_refusal(&refused.with_prior_use_unknown()), unavailable());
}

/// Records each attach that reaches the placement, and answers none.
#[derive(Default)]
struct AskedAttaches(Mutex<Vec<Db>>);

#[async_trait::async_trait]
impl rtdb_cell::lifecycle::placement::BirthPlacement for AskedAttaches {
    async fn create(&self, _: &ReceiptKey, _: rtdb_cell::lifecycle::placement::PlacedCreate, _: CallerProof) -> std::result::Result<LifecycleOutcome, OrderRefused> {
        panic!("expected an attach")
    }

    async fn create_installation(&self, _: &ReceiptKey, _: rtdb_cell::lifecycle::placement::InstallationCreate) -> Result<LifecycleOutcome> {
        panic!("expected an attach")
    }

    async fn attach(&self, request: rtdb_cell::lifecycle::placement::PlacedAttach) -> std::result::Result<LifecycleOutcome, OrderRefused> {
        self.0.lock().push(request.child);
        Err(Anomaly::from_code(rtdb_cell_records::errors::FORK_RESERVATION_MISSING, "this placement publishes nothing").into())
    }
}

/// An attach that inherits its audience reads no row, so it asks for lifecycle access alone: Shape or Recover over the cell,
/// or Recover over the parent.
#[tokio::test]
async fn an_inherited_attach_needs_no_read() {
    use crate::protocol::decode::cell::{AttachAudience, DecodedAttach};
    use rtdb_cell_records::records::{ForkRetryKey, ForkSource, NamedRecord};
    use rtdb_database::attached::TenantAccess;
    use rtdb_domain::tenant::TenantSelectors;
    use rtdb_trust::{access::Access, capability::{Coverage, LabelCoverage}, rights::{Right, RightSet}};

    let (api, _, records) = api_harness();
    let asked = Arc::new(AskedAttaches::default());
    let api = LifecycleApi::new(
        Arc::clone(&api.desk), Pool::new("pool-1"), rtdb_effects::system::wall(), asked.clone(), &rtdb_history::frame_facts::AlignedFacts,
    );
    let (parent, child) = (Db(Uuid::from_u128(1)), Db(Uuid::from_u128(6)));
    let over_parent = Coverage::Database { id: parent.0.into_bytes(), birth_key: vec![9], labels: LabelCoverage::All };
    let leaf = |access, coverage| assigned(&api, 8, RightSet::only(Right::Read), access, coverage);
    let admitted = [
        leaf(Access::SHAPE, Coverage::Cell), leaf(Access::RECOVER, Coverage::Cell), leaf(Access::RECOVER, over_parent.clone()),
    ];
    let birth = |fork_source| NamedRecord {
        feed_key: vec![9], fork_source,
        birth_access: Some(TenantAccess::restricted(TenantSelectors::provision(admitted[0].creator.clone(), None).unwrap(), Default::default())),
        ..NamedRecord::new(Uuid::from_u128(77).to_string(), rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
    };
    let cell = Cell::new("cell-1");
    records.create_named(&cell, parent, &birth(None)).await.unwrap();
    records.create_named(&cell, child, &birth(Some(ForkSource { parent, cut: TerminalCut { position: 7, time_micros: None } }))).await.unwrap();
    let order = || DecodedAttach {
        source: ForkSource { parent, cut: TerminalCut { position: 7, time_micros: None } }, feed_key: vec![9],
        child, fork_retry_key: ForkRetryKey::from_wire(&[0; 32]).unwrap(), name: None,
        audience: AttachAudience::Inherited(None), ceilings: Default::default(),
    };
    for (asks, caller) in admitted.iter().enumerate() {
        assert!(!caller.capability.as_ref().unwrap().rights().contains(Right::Read));
        assert_ne!(reason_of(caller.attach(order()).await), Err(Reason::Forbidden(Empty {})));
        assert_eq!(asked.0.lock().len(), asks + 1);
    }
    let mut wrong_parent = order();
    wrong_parent.source.parent = Db(Uuid::from_u128(99));
    assert_eq!(reason_of(admitted[2].attach(wrong_parent).await), Err(Reason::Forbidden(Empty {})));
    // Reading the data gives no lifecycle access, and Shape over one database splits nothing.
    for (access, coverage) in [(Access::READ, Coverage::Cell), (Access::READ.union(Access::SHAPE), over_parent)] {
        assert_eq!(reason_of(leaf(access, coverage).attach(order()).await), Err(Reason::Forbidden(Empty {})));
    }
    assert_eq!(*asked.0.lock(), vec![child; 3]);
}

#[tokio::test]
async fn confined_copy_checks_the_parent_even_when_both_births_name_the_same_exporter() {
    use rtdb_cell_records::records::NamedRecord;
    use rtdb_database::attached::TenantAccess;
    use rtdb_domain::tenant::{ExplicitCeiling, ExplicitCeilings, ExtendedRights, TenantSelectors};
    use rtdb_trust::{access::Access, capability::{Coverage, LabelCoverage}, rights::{Right, RightSet}};
    use super::super::Verb;

    let (api, _, records) = api_harness();
    let source = Db(Uuid::from_u128(7));
    let other = Db(Uuid::from_u128(8));
    let leaf = |access| assigned(
        &api, 8, RightSet::only(Right::Read).with(Right::ReadProtected).with(Right::Export), access,
        Coverage::Database { id: source.0.into_bytes(), birth_key: vec![9], labels: LabelCoverage::All },
    );
    let bound = leaf(Access::READ.union(Access::SHAPE).union(Access::EXPORT));
    let (capability, actor) = (bound.capability.clone().unwrap(), bound.creator.clone());
    let audience = TenantSelectors::provision(actor.clone(), None).unwrap();
    let ceilings = ExplicitCeilings::declared(vec![ExplicitCeiling {
        identity: actor.clone(), rights: ExtendedRights { erase: false, export: true },
    }], &audience).unwrap();
    for db in [source, other] {
        let birth = NamedRecord {
            feed_key: vec![9], birth_access: Some(TenantAccess::restricted(audience.clone(), ceilings.clone())),
            ..NamedRecord::new(db.to_string(), rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
        };
        records.create_named(api.desk.cell(), db, &birth).await.unwrap();
        records.publish_unnamed_route(api.desk.cell(), &api.pool, db).await.unwrap();
    }
    assert!(bound.admit(Verb::Fork).is_ok());
    assert!(bound.admit(Verb::CopyAttach).is_ok());
    assert!(bound.admit(Verb::Attach).is_err());
    assert!(bound.admit(Verb::Drop).is_err());
    // Recover over the source would also attach its forks, so a grant that only copies must not carry it.
    let recover = leaf(Access::READ.union(Access::SHAPE).union(Access::RECOVER).union(Access::EXPORT));
    assert!(recover.admit(Verb::Attach).is_ok() && recover.admit(Verb::Drop).is_err());
    assert!(api.authorize_copy_parent(&capability, &actor, source).await.unwrap());
    let replay = |parent, child| crate::protocol::decode::cell::DecodedFork {
        custody_edep: None, statement: None, audience: None, purpose: rtdb_history::lineage::ForkPurpose::Branch, child, parent, cut: TerminalCut { position: 7, time_micros: None },
        filter: None, mode: Some(proto::ForkMode::ReplayOnly), feed_key: vec![9],
        retry_key: rtdb_cell_records::records::ForkRetryKey::from_wire(&[0; 32]).unwrap(), evidence: vec![],
    };
    assert!(matches!(reason_of(bound.fork(replay(other, source)).await), Err(Reason::Forbidden(_))));
    assert!(matches!(reason_of(bound.fork(replay(source, other)).await), Err(Reason::Forbidden(_))));
    assert!(matches!(api.authorize_copy_parent(&capability, &actor, other).await, Err(Reason::Forbidden(_))));
}

#[tokio::test]
async fn a_caller_that_only_copies_hears_its_own_fork_and_discard_after_the_parent_is_disposed() {
    use crate::protocol::decode::cell::DecodedFork;
    use rtdb_cell_records::records::{ForkRetryKey, NamedRecord};
    use rtdb_database::attached::TenantAccess;
    use rtdb_domain::tenant::{ExplicitCeiling, ExplicitCeilings, ExtendedRights, TenantSelectors};
    use rtdb_trust::{access::Access, capability::{Coverage, LabelCoverage}, rights::{Right, RightSet}};

    let (api, dispatcher, records) = api_harness();
    let (parent, child) = (Db(Uuid::from_u128(7)), Db(Uuid::from_u128(8)));
    let leaf = |seed, rights, access| assigned(
        &api, seed, rights, access, Coverage::Database { id: parent.0.into_bytes(), birth_key: vec![9], labels: LabelCoverage::All },
    );
    let copies = RightSet::only(Right::Read).with(Right::ReadProtected).with(Right::Export);
    let exports = Access::READ.union(Access::SHAPE).union(Access::EXPORT);
    let bound = leaf(8, copies, exports);
    let audience = TenantSelectors::provision(bound.creator.clone(), None).unwrap();
    let ceilings = ExplicitCeilings::declared(vec![ExplicitCeiling {
        identity: bound.creator.clone(), rights: ExtendedRights { erase: false, export: true },
    }], &audience).unwrap();
    let birth = NamedRecord {
        feed_key: vec![9], birth_access: Some(TenantAccess::restricted(audience, ceilings)),
        ..NamedRecord::new(parent.to_string(), rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
    };
    let cell = Cell::new("cell-1");
    records.create_named(&cell, parent, &birth).await.unwrap();
    records.publish_unnamed_route(&cell, &api.pool, parent).await.unwrap();

    let fork = |nonce: u8| {
        let issued = api.now_millis().to_be_bytes();
        DecodedFork {
            custody_edep: None, statement: None, audience: None, purpose: rtdb_history::lineage::ForkPurpose::Branch,
            child, parent, cut: TerminalCut { position: 7, time_micros: None }, filter: None,
            mode: Some(proto::ForkMode::Order), feed_key: vec![9],
            retry_key: ForkRetryKey::from_wire(&[issued, [nonce; 8], [nonce; 8], [nonce; 8]].concat()).unwrap(), evidence: vec![],
        }
    };
    let ordered = fork(1);
    let discarded = bound.discard_fork(ordered.clone()).await.unwrap();
    // The test pool signs no birth, so the recorded fork is answered by one and the same refusal.
    let forked = bound.fork(ordered.clone()).await.unwrap_err();
    assert!(!matches!(forked.reason(), Reason::Forbidden(_)), "{forked:?}");

    records.forget_named(&cell, parent).await.unwrap();
    assert_eq!(bound.discard_fork(ordered.clone()).await.unwrap(), discarded, "its receipt answers");
    assert_eq!(bound.fork(ordered.clone()).await.unwrap_err(), forked);
    assert_eq!(dispatcher.acts.lock().len(), 2, "a repeat orders nothing");

    let forbidden = Refused::before_order(Reason::Forbidden(Empty {}));
    assert_eq!(bound.discard_fork(fork(2)).await.unwrap_err(), forbidden, "a new order under a new key");
    assert_eq!(bound.fork(fork(2)).await.unwrap_err(), forbidden);
    assert_eq!(bound.discard_fork(DecodedFork { child: Db(Uuid::from_u128(9)), ..ordered.clone() }).await.unwrap_err(), forbidden);
    let other = Db(Uuid::from_u128(10));
    assert_eq!(bound.discard_fork(DecodedFork { parent: other, ..ordered.clone() }).await.unwrap_err(), forbidden,
        "the grant names another parent");
    assert_eq!(leaf(9, copies, exports).discard_fork(ordered).await.unwrap_err(), forbidden, "another caller has no receipt");
    assert_eq!(dispatcher.acts.lock().len(), 2);
}

#[tokio::test]
async fn a_delete_answers_gone_only_by_the_end_or_without_a_record_of_the_installation() {
    use rtdb_cell_records::records::{HoldDecision, NameRecord, NamedRecord, RouteClaim};

    let (api, dispatcher, records) = api_harness();
    let (cell, here, there) = (Cell::new("cell-1"), Pool::new("pool-1"), Pool::new("pool-2"));
    let caller = CallerScope::Pool { principal: "alice".into(), pool: here.clone() };
    let id = |id| Db(Uuid::from_u128(id));
    let delete = |name: &str, db| {
        let request = admin::DeleteInstallationRequest { installation: name.into(), holds: None, writer_epoch: 2, owed_counters_abandoned: false };
        let (api, caller) = (&api, &caller);
        async move {
            reason_of(api.delete_installation(caller, &request, HoldStatement { dropped: db, listed: db, restore: None, decision: HoldDecision::TargetOnly }).await)
        }
    };
    let retry = Err(Reason::Unavailable(Empty {}));
    let absent = Err(crate::protocol::database::gone(GoneCause::Unspecified));
    for (db, name) in [(id(1), "moved"), (id(2), "retiring"), (id(3), "unborn")] {
        records.create_named(&cell, db, &NamedRecord::new(name, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
    }

    records.bind_name(&cell, &here, "moved", id(1), RouteClaim::Claim).await.unwrap();
    let bound = records.name(&here, "moved").await.unwrap();
    records.put_name(&here, "moved", bound.as_ref(), &NameRecord::Moved { db: id(1), pool: there.clone() }).await.unwrap();
    assert_eq!(delete("moved", id(1)).await, retry, "its new route is not published yet");
    records.bind_name(&cell, &there, "moved", id(1), RouteClaim::Keep).await.unwrap();
    records.move_route(&cell, "moved", &here, &there, id(1)).await.unwrap();
    assert!(matches!(delete("moved", id(1)).await, Err(Reason::Moved(moved)) if moved.pool == "pool-2"));

    records.bind_name(&cell, &here, "retiring", id(2), RouteClaim::Claim).await.unwrap();
    let bound = records.name(&here, "retiring").await.unwrap();
    records.put_name(&here, "retiring", bound.as_ref(), &NameRecord::Retiring { db: id(2), route: None }).await.unwrap();
    assert_eq!(delete("retiring", id(2)).await, absent, "only a proven End retires a name");
    records.forget_named(&cell, id(2)).await.unwrap();
    assert_eq!(delete("retiring", id(2)).await, absent);

    assert_eq!(delete("unborn", id(3)).await, retry, "a birth binds its name last");
    assert_eq!(delete("unborn", id(4)).await, absent);
    assert_eq!(delete("another", id(3)).await, absent, "a caller is not told of a database under another name");
    assert!(dispatcher.acts.lock().is_empty());
}

#[tokio::test]
async fn expiry_answers_only_the_exact_reservation_and_never_orders_a_fork() {
    use crate::{cell::lifecycle::ForkAnswer, protocol::decode::cell::DecodedFork};
    use rtdb_cell_records::records::ForkDisposition;

    let caller = Lapsed::new().await;
    let api = &caller.before.api;
    let records = api.desk.records();
    let ask = |child| DecodedFork { child, mode: Some(proto::ForkMode::ResolveForkExpiry), ..caller.fork() };
    let child = caller.fork().child;
    *caller.dispatcher.fork.lock() = Some(LifecycleReadAnswer::ForkBirth(None));
    let pending = caller.before.fork(ask(child)).await.unwrap_err();
    assert_eq!(pending.reason(), &Reason::NoDecision(Empty {}));
    assert!(caller.dispatcher.acts.lock().is_empty());

    // The test pool records a completed preparation and no signed reply.
    caller.before.fork(caller.fork()).await.unwrap_err();
    records.put_fork_disposition(&api.pool, child, None, &ForkDisposition::Expired).await.unwrap().applied().unwrap();
    assert_eq!(caller.before.fork(ask(child)).await.unwrap(), ForkAnswer::NeverAttached);

    let other = Db(Uuid::from_u128(6));
    let never = DecodedFork {
        retry_key: rtdb_cell_records::records::ForkRetryKey::from_wire(&[0; 32]).unwrap(), ..ask(other)
    };
    records.receipt_watermarks().create(&records.receipt_watermark_key(&api.pool).unwrap(), &0).await.unwrap();
    assert_eq!(caller.before.fork(never).await.unwrap(), ForkAnswer::NeverAdmitted);
    assert_eq!(caller.dispatcher.acts.lock().len(), 1);
}

#[tokio::test]
async fn an_unprepared_discard_resolves_only_under_its_receipt_and_matching_retirement() {
    use crate::{cell::lifecycle::ForkAnswer, protocol::decode::cell::DecodedFork};
    use rtdb_cell_records::records::{ForkDisposition, ForkRetryKey, NamedRecord};
    use rtdb_history::fork_filter::ForkFilter;

    let caller = Lapsed::new().await;
    let api = &caller.before.api;
    let records = api.desk.records();
    let mut fork = caller.fork();
    fork.cut.time_micros = Some(9);
    fork.feed_key.clear();
    let child = fork.child;
    let receipt = caller.before.discard_fork(fork.clone()).await.unwrap();
    let Some(proto::fork_discarded::Fence::RetiredUnborn(bytes)) = receipt.fence else { panic!("expected retirement") };
    let LifecycleAct::DiscardFork { order, target, .. } = caller.dispatcher.acts.lock()[0].clone() else { panic!("expected discard") };
    let source = ForkSource { parent: fork.parent, cut: fork.cut };
    records.create_named(api.desk.cell(), child, &NamedRecord {
        feed_key: child.0.as_bytes().to_vec(), fork_source: Some(source), fork_reservation_pool: Some(api.pool.clone()),
        ..NamedRecord::at_birth(None, None)
    }).await.unwrap().applied().unwrap();
    let claim = ForkDisposition::Discarding { order, target: target.clone() };
    records.put_fork_disposition(&api.pool, child, None, &claim).await.unwrap().applied().unwrap();
    let ask = DecodedFork { mode: Some(proto::ForkMode::ResolveForkExpiry), ..fork };
    *caller.dispatcher.fork.lock() = Some(LifecycleReadAnswer::ForkBirth(None));
    assert!(caller.before.fork(ask.clone()).await.is_err());

    let held = records.fork_disposition(&api.pool, child).await.unwrap().unwrap();
    let done = ForkDisposition::Discarded { order, target, fence: ForkDiscardFence::Unborn(bytes.to_vec()) };
    records.put_fork_disposition(&api.pool, child, Some(&held), &done).await.unwrap().applied().unwrap();
    assert_eq!(caller.before.fork(ask.clone()).await.unwrap(), ForkAnswer::NeverAttached);
    assert!(matches!(caller.after.fork(ask.clone()).await.unwrap_err().reason(), Reason::Forbidden(_)));

    let bob = CallerScope::Pool { principal: "bob".into(), pool: api.pool.clone() };
    assert!(api.dispatch(&bob, None, None, Request::Fork(ask.clone())).await.is_err());
    let filter = ForkFilter::family(rtdb_value::id::TableRef::new("app", "rows"), b"subset").unwrap();
    let mut other_key = ask.retry_key.wire_bytes();
    other_key[31] ^= 1;
    for other in [
        DecodedFork { retry_key: ForkRetryKey::from_wire(&other_key).unwrap(), ..ask.clone() },
        DecodedFork { filter: Some(filter), ..ask.clone() },
        DecodedFork { feed_key: child.0.as_bytes().to_vec(), ..ask.clone() },
        DecodedFork { cut: TerminalCut { time_micros: Some(10), ..ask.cut }, ..ask.clone() },
    ] {
        assert!(caller.before.fork(other).await.is_err());
    }
    records.publish_unnamed_route(api.desk.cell(), &api.pool, child).await.unwrap();
    assert!(caller.before.fork(ask).await.is_err());
    assert_eq!(caller.dispatcher.acts.lock().len(), 1);
}

/// The caller of an order that took effect, and the same key once its grant only reads. Each order under test is sent by the
/// first and repeated by the second, which is refused before anything compares the receipt. A birth and a fork are ordered
/// under a grant over the cell, and an act under a grant over its one database.
struct Lapsed {
    dispatcher: Arc<RecordingDispatcher>,
    before: super::super::BoundLifecycle,
    after: super::super::BoundLifecycle,
    own: Db,
}

impl Lapsed {
    async fn new() -> Self {
        use rtdb_trust::access::Access;

        Self::under(Access::RECOVER.union(Access::SHAPE), Coverage::Cell).await
    }

    async fn over_its_database(act: rtdb_trust::access::Access) -> Self {
        let labels = rtdb_trust::capability::LabelCoverage::All;
        Self::under(act, Coverage::Database { id: Uuid::from_u128(1).into_bytes(), birth_key: vec![9], labels }).await
    }

    async fn under(granted: rtdb_trust::access::Access, coverage: Coverage) -> Self {
        use rtdb_cell_records::records::NamedRecord;
        use rtdb_database::attached::TenantAccess;
        use rtdb_domain::tenant::TenantSelectors;
        use rtdb_trust::{access::Access, rights::{Right, RightSet}};

        let (api, dispatcher, records) = api_harness();
        let bound = |access| assigned(&api, 8, RightSet::only(Right::Read), access, coverage.clone());
        let (before, after) = (bound(granted), bound(Access::READ));
        assert_eq!(before.caller.principal(), after.caller.principal());
        let own = Db(Uuid::from_u128(1));
        records.create_named(&Cell::new("cell-1"), own, &NamedRecord {
            feed_key: vec![9],
            birth_access: Some(TenantAccess::restricted(TenantSelectors::provision(before.creator.clone(), None).unwrap(), Default::default())),
            ..NamedRecord::new(own.to_string(), rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
        }).await.unwrap();
        records.publish_unnamed_route(&Cell::new("cell-1"), &api.pool, own).await.unwrap();
        Self { dispatcher, before, after, own }
    }

    fn scope(&self) -> ScopeRef { ScopeRef { database_id: self.own, writer_epoch: 2 } }

    fn fork(&self) -> crate::protocol::decode::cell::DecodedFork {
        crate::protocol::decode::cell::DecodedFork {
            custody_edep: None, statement: None, audience: None, purpose: rtdb_history::lineage::ForkPurpose::Branch,
            child: Db(Uuid::from_u128(5)), parent: self.own, cut: TerminalCut { position: 7, time_micros: None },
            filter: None, mode: Some(proto::ForkMode::Order), feed_key: vec![9], evidence: vec![],
            retry_key: rtdb_cell_records::records::ForkRetryKey::from_wire(&[1i64.to_be_bytes(), [7; 8], [7; 8], [7; 8]].concat()).unwrap(),
        }
    }

    /// `repeat` was refused for its caller after the pool did the order once.
    fn assert_open<T: std::fmt::Debug>(&self, verb: crate::protocol::Verb, repeat: Ordered<T>) {
        use crate::protocol::status::RefusalVerbExt;

        assert_eq!(self.dispatcher.acts.lock().len(), 1, "{verb:?} was done once");
        let refusal = proto::Refusal::for_order(verb, repeat.unwrap_err());
        assert!(matches!(refusal.reason, Some(Reason::Forbidden(_))), "{verb:?}: {refusal:?}");
        assert_eq!(refusal.effect(), proto::refusal::Effect::MayHaveApplied, "{verb:?}");
        assert!(refusal.appended_nothing, "the repeat itself ordered nothing");
    }
}

#[tokio::test]
async fn a_repeated_create_refused_for_its_caller_may_have_applied() {
    let lapsed = Lapsed::new().await;
    let db = Uuid::from_u128(42);
    let create = DecodedCreate::try_from(proto::CreateRequest {
        name: "orders".into(), pool_class: "installation".into(), database_id: Bytes::copy_from_slice(db.as_bytes()),
        retry_key: issued_key(7), statement: Bytes::from_static(&[0x5a; 32]), class: proto::DatabaseClass::Data.into(), ..Default::default()
    }).unwrap();
    let _ = lapsed.before.create(create.clone()).await;
    lapsed.assert_open(crate::protocol::Verb::Create, lapsed.after.create(create).await);
}

#[tokio::test]
async fn a_repeated_drop_refused_for_its_caller_may_have_applied() {
    use rtdb_cell_records::records::HoldDecision;

    let lapsed = Lapsed::over_its_database(rtdb_trust::access::Access::DROP).await;
    let drop = DecodedDrop {
        scope: lapsed.scope(), retry_key: issued_key(1), caller_label: Bytes::from_static(b"retirement"),
        holds: HoldStatement { dropped: lapsed.own, listed: lapsed.own, restore: None, decision: HoldDecision::TargetOnly },
        owed_counters_abandoned: false,
    };
    lapsed.before.drop_database(drop.clone()).await.unwrap();
    lapsed.assert_open(crate::protocol::Verb::Drop, lapsed.after.drop_database(drop).await);
}

#[tokio::test]
async fn a_repeated_fork_refused_for_its_caller_may_have_applied() {
    let lapsed = Lapsed::new().await;
    let _ = lapsed.before.fork(lapsed.fork()).await;
    lapsed.assert_open(crate::protocol::Verb::Fork, lapsed.after.fork(lapsed.fork()).await);
}

#[tokio::test]
async fn a_repeated_discard_refused_for_its_caller_may_have_applied() {
    let lapsed = Lapsed::new().await;
    lapsed.before.discard_fork(lapsed.fork()).await.unwrap();
    lapsed.assert_open(crate::protocol::Verb::DiscardFork, lapsed.after.discard_fork(lapsed.fork()).await);
}

#[tokio::test]
async fn a_repeated_restore_refused_for_its_caller_may_have_applied() {
    use rtdb_cell_records::records::{RestoreBasis, RestoreStatement};

    let lapsed = Lapsed::over_its_database(rtdb_trust::access::Access::RESTORE).await;
    let restore = || crate::protocol::decode::cell::DecodedRestore {
        custody_edep: None, scope: lapsed.scope(), target: TerminalCut { position: 3, time_micros: Some(300) }, keep_name: None,
        retry_key: issued_key(20), mode: Some(proto::LifecycleMode::Order),
        statement: RestoreStatement { restored: lapsed.own, basis: RestoreBasis::Standalone { last_commit: 15 } },
    };
    let _ = lapsed.before.restore(restore()).await;
    lapsed.assert_open(crate::protocol::Verb::Restore, lapsed.after.restore(restore()).await);
}

#[tokio::test]
async fn a_repeated_terminal_seal_refused_for_its_caller_may_have_applied() {
    let lapsed = Lapsed::over_its_database(rtdb_trust::access::Access::SPLIT).await;
    let seal = || {
        let own = Bytes::copy_from_slice(lapsed.own.0.as_bytes());
        DecodedSealTerminal::try_from(&proto::SealTerminalRequest {
            database_id: own.clone(), retry_key: issued_key(5),
            expected_head: Some(proto::NamedCut { database_id: own, position: Some(4), time_micros: Some(400) }),
            capture_digest: Bytes::from(vec![3; 32]), retain_for: Some(3_600), mode: proto::LifecycleMode::Order.into(),
            cause: Some(proto::seal_terminal_request::Cause::Split(proto::TerminalSplit {
                source: None,
                children: [11, 12].map(|child| proto::SplitChild {
                    database_id: Bytes::copy_from_slice(Uuid::from_u128(child).as_bytes()), filter_digest: Bytes::from(vec![1; 32]),
                }).to_vec(),
            })),
        }).unwrap()
    };
    let _ = lapsed.before.seal_terminal(seal()).await;
    lapsed.assert_open(crate::protocol::Verb::SealTerminal, lapsed.after.seal_terminal(seal()).await);
}

#[tokio::test]
async fn a_repeated_suspend_refused_for_its_caller_may_have_applied() {
    use crate::protocol::decode::cell::DecodedSuspend;

    let lapsed = Lapsed::over_its_database(rtdb_trust::access::Access::SUSPEND).await;
    let suspend = || DecodedSuspend { scope: lapsed.scope(), retry_key: issued_key(6) };
    lapsed.before.suspend(suspend()).await.unwrap();
    lapsed.assert_open(crate::protocol::Verb::Suspend, lapsed.after.suspend(suspend()).await);
}

#[tokio::test]
async fn a_repeated_resume_refused_for_its_caller_may_have_applied() {
    let lapsed = Lapsed::over_its_database(rtdb_trust::access::Access::RESUME).await;
    let resume = || DecodedResume {
        scope: lapsed.scope(), retry_key: issued_key(9), suspension_retry_key: issued_key(6),
        expected: TerminalCut { position: 5, time_micros: Some(500) },
    };
    lapsed.before.resume(resume()).await.unwrap();
    lapsed.assert_open(crate::protocol::Verb::Resume, lapsed.after.resume(resume()).await);
}
