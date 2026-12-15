//! Hosted lifecycle API tests over [`LifecycleDesk`] and a mock [`ActDispatcher`].

use rtdb_cell_records::standing::ReceiptKey;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::Mutex;
use rtdb_cell::lifecycle::desk::{
    ActDispatcher, AllowAuthorized, CallerScope, HeadView, LifecycleAct, LifecycleDesk,
    LifecycleRead, LifecycleReadAnswer, TerminalReplay,
};
use rtdb_cell_records::records::{ControlRecords, HistoryPolicy, LifecycleOutcome};
use rtdb_cell_records::standing::Standing;
use rtdb_store::register::{Cell, Db, Pool, RegisterStore};
use rtdb_value::error::Result;
use uuid::Uuid;

use super::*;
use crate::protocol::decode::cell::{DecodedCreate, DecodedDrop, DecodedResume, DecodedSealTerminal};
use crate::protocol::proto;

#[derive(Default)]
struct RecordingDispatcher {
    acts: Mutex<Vec<LifecycleAct>>,
    reads: Mutex<Vec<LifecycleRead>>,
}

#[async_trait]
impl ActDispatcher for RecordingDispatcher {
    async fn dispatch(&self, pool: &Pool, act: LifecycleAct, _budget: rtdb_cell_membership::dispatch::DispatchBudget) -> Result<LifecycleOutcome> {
        self.acts.lock().push(act.clone());
        match act {
            LifecycleAct::Create { db, .. } => Ok(LifecycleOutcome::Created {
                database: db,
                writer_epoch: 1,
                pool: pool.clone(),
                birth_bytes: Vec::new(),
            }),
            LifecycleAct::Drop { db, record, .. } => Ok(LifecycleOutcome::Dropped { database: db, end_position: 4, record }),
            LifecycleAct::SealTerminal { db, evidence, .. } if evidence.is_split() => {
                Ok(LifecycleOutcome::TerminalSplit {
                    database: db,
                    children: evidence.split_children,
                    end_position: evidence.cut_position,
                    end_version: 6,
                })
            }
            LifecycleAct::SealTerminal { db, evidence, .. } => Ok(LifecycleOutcome::TerminalSealed {
                database: db,
                successor: evidence.successor,
                end_position: evidence.cut_position,
                end_version: 6,
            }),
            LifecycleAct::Suspend { identity, .. } => Ok(LifecycleOutcome::Suspended {
                identity,
                cut: SuspensionCut { head_position: 5, head_version: 3, time_micros: Some(500), frame_digest: None },
            }),
            LifecycleAct::Resume { db, expected_cut, order, .. } => Ok(LifecycleOutcome::Resumed {
                identity: SuspensionId { database_id: db.0, writer_epoch: 2, retry_key: vec![1; 16] },
                successor_epoch: 3,
                resumed_position: expected_cut.position,
                evidence: Box::new(rtdb_cell_records::records::ResumeEvidence {
                    pool: pool.clone(), retry_key: order.retry_key,
                    suspension: SuspensionCut { head_position: 5, head_version: 3, time_micros: Some(500), frame_digest: None },
                    cut: SuspensionCut { head_position: expected_cut.position, head_version: 4,
                        time_micros: expected_cut.time_micros, frame_digest: None },
                    fence_sealed: None, sealed: None,
                }),
            }),
            other => panic!("unexpected act in hosted lifecycle test: {other:?}"),
        }
    }

    async fn read(&self, _pool: &Pool, read: LifecycleRead, _budget: rtdb_cell_membership::dispatch::DispatchBudget) -> Result<LifecycleReadAnswer> {
        self.reads.lock().push(read.clone());
        match read {
            LifecycleRead::ForkTime => Ok(LifecycleReadAnswer::ForkTime { lo_micros: 1_000, hi_micros: 2_000 }),
            LifecycleRead::Head { .. } => Ok(LifecycleReadAnswer::Head(Some(HeadView {
                version: 3,
                position: 5,
                time_micros: None,
                writer_epoch: 2,
                standing: Standing::default(),
            }))),
            LifecycleRead::ReplayTerminal { .. } => Ok(LifecycleReadAnswer::Terminal(TerminalReplay::NoDecision)),
            other => panic!("unexpected read in hosted lifecycle test: {other:?}"),
        }
    }
}

fn api_harness() -> (Arc<LifecycleApi>, Arc<RecordingDispatcher>, ControlRecords) {
    let records = ControlRecords::on(RegisterStore::in_memory());
    let dispatcher = Arc::new(RecordingDispatcher::default());
    let desk = Arc::new(LifecycleDesk::new(
        Cell::new("cell-1"),
        records.clone(),
        HistoryPolicy::default(),
        60_000,
        Arc::new(AllowAuthorized),
        dispatcher.clone(),
        rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
    ));
    let api = LifecycleApi::new(
        desk.clone(), Pool::new("pool-1"), rtdb_effects::system::wall(), Arc::new(PlaceInPool { desk }),
        &rtdb_history::frame_facts::AlignedFacts,
    );
    (api, dispatcher, records)
}

struct PlaceInPool { desk: Arc<LifecycleDesk> }

#[async_trait::async_trait]
impl rtdb_cell::lifecycle::placement::BirthPlacement for PlaceInPool {
    async fn create(&self, order: &ReceiptKey, request: rtdb_cell::lifecycle::placement::PlacedCreate) -> Result<LifecycleOutcome> {
        let caller = CallerScope::Control { principal: order.principal.clone() };
        let now = rtdb_effects::system::wall().now().as_millis();
        self.desk.admit(&caller, order, now, LifecycleRequest::Create {
            founder: rtdb_cell::lifecycle::desk::FounderProvision::Declare {
                stale_work_bound_micros: request.stale_work_bound_micros,
            },
            custody_edep: None,
            name: request.name, pool: Pool::new("chosen"), history_window: request.history_window,
            planned: request.database, class: request.class, census: request.census,
            audience: request.audience, ceilings: Default::default(),
        }).await
    }

    async fn create_installation(&self, _: &ReceiptKey, _: rtdb_cell::lifecycle::placement::InstallationCreate) -> Result<LifecycleOutcome> {
        panic!("expected a tenant lifecycle operation")
    }

    async fn attach(&self, request: rtdb_cell::lifecycle::placement::PlacedAttach) -> Result<LifecycleOutcome> {
        let rtdb_cell::lifecycle::placement::PlacedAttachAudience::Inherited(audience) = request.audience else {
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
            reservation_receipt: request.reservation, audience, ceilings: Default::default(),
        }).await
    }
}

#[tokio::test]
async fn create_and_replay_via_hosted_desk_produce_identical_proto_replies() {
    let (api, dispatcher, _) = api_harness();
    let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("pool-1") };
    let db = Uuid::from_u128(42);
    let req = proto::CreateRequest {
        name: "orders".into(),
        pool_class: "installation".into(),
        database_id: Bytes::copy_from_slice(db.as_bytes()),
        retry_key: Bytes::from(vec![7; 16]),
        ..Default::default()
    };
    let req = DecodedCreate::try_from(req).unwrap();
    let creator = rtdb_domain::tenant::TenantSelector::Local {
        realm: rtdb_domain::names::CellName::try_from(api.desk.cell().to_string()).unwrap(),
        subject: caller.principal().to_owned(),
    };
    let first = api.dispatch(&caller, Some(&creator), None, Request::Create(req.clone())).await.unwrap();
    let second = api.dispatch(&caller, Some(&creator), None, Request::Create(req)).await.unwrap();
    assert_eq!(first, second);
    let Done::Created(created) = first else { panic!("expected birth") };
    assert_eq!(created.scope.unwrap().pool, "chosen");
    assert_eq!(dispatcher.acts.lock().len(), 1, "idempotent replay does not re-dispatch");
}

#[tokio::test]
async fn resume_replays_without_a_fresh_head_read_and_binds_the_original_scope_and_time() {
    let (api, dispatcher, _) = api_harness();
    let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("pool-1") };
    let original = DecodedResume {
        scope: rtdb_cell_records::records::ScopeRef { database_id: Db(Uuid::from_u128(42)), writer_epoch: 2 },
        retry_key: Bytes::from(vec![9; 16]),
        expected: rtdb_value::coord::TerminalCut { position: 5, time_micros: Some(500) },
    };
    let first = api.dispatch(&caller, None, None, Request::Resume(original.clone())).await.unwrap();
    let replay = api.dispatch(&caller, None, None, Request::Resume(original.clone())).await.unwrap();
    assert_eq!(first, replay);

    let mut another_scope = original.clone();
    another_scope.scope.writer_epoch += 1;
    let mut absent_time = original;
    absent_time.expected.time_micros = None;
    for conflict in [another_scope, absent_time] {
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
    records.create_named(&cell, db, &rtdb_cell_records::records::NamedRecord::new("orders")).await.unwrap();
    let req = DecodedDrop::try_from(proto::DropRequest {
        scope: Some(proto::ScopeRef { database_id: Bytes::copy_from_slice(db.0.as_bytes()), writer_epoch: 2 }),
        retry_key: Bytes::from(vec![8; 16]),
        caller_label: Bytes::from_static(b"tenant-request"),
    }).unwrap();
    let first = api.dispatch(&caller, None, None, Request::Drop(req.clone())).await.unwrap();
    records.forget_named(&cell, db).await.unwrap();
    let replayed = api.dispatch(&caller, None, None, Request::Drop(req)).await.unwrap();
    assert_eq!(first, replayed);
    let Done::Dropped(dropped) = replayed else { panic!("expected Dropped"); };
    let bound = i64::try_from(rtdb_history::erasure_time::LEGAL_ERASURE_BOUND.as_micros()).unwrap();
    assert_eq!(dropped.unreadable_by_micros, 1_000 + bound);
    assert_eq!(dropped.caller_label, Some(Bytes::from_static(b"tenant-request")));
    assert_eq!(*dispatcher.reads.lock(), vec![LifecycleRead::ForkTime]);
    assert_eq!(dispatcher.acts.lock().len(), 1);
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
        retry_key: Bytes::from(vec![5; 16]),
        expected_head: Some(proto::Cut {
            database_id: Bytes::copy_from_slice(parent.as_bytes()),
            position: 4,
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
