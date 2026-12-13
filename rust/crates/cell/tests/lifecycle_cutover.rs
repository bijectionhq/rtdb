#![recursion_limit = "256"]

//! Integration tests for the Pass C new lifecycle path (`LifecycleDesk`, `LifecycleActs`,
//! `HeadAuthority`, and node `DueExecutor`).

use std::collections::BTreeSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use parking_lot::Mutex;
use rtdb_cell::decide::Place;
use rtdb_cell::due::{Disposition, DueReporter, DueSet, ReportPosition};
use rtdb_cell::lifecycle::acts::{
    BirthPlan, Born, HeadAuthority, LifecycleActs, PreparedFork, SealOp, SealOutcome, VerifiedDiscardBirth, WriterSeat,
};
use rtdb_cell::lifecycle::desk::{
    AccessAuthorizer, ActDispatcher, CallerScope, HeadView, LifecycleAct, LifecycleDesk, LifecycleRead,
    LifecycleReadAnswer, LifecycleReadRequest, LifecycleRequest, LifecycleTarget, LifecycleVerb, TerminalReplay,
};
use rtdb_cell::lifecycle::pool_heads::RetireOutcome;
use rtdb_cell::lifecycle::restore_points::{ReadableFloor, RestorableRange, RestoreMark, RestorePoints};
use rtdb_cell::lifecycle::seats::Rolled;
use rtdb_cell::name::DatabaseName;
use rtdb_cell::records::{
    ControlRecords, DatabaseClass, ForkDiscard, ForkDiscardFence, ForkDiscardTarget, ForkDisposition, HistoryPolicy,
    LifecycleOutcome, NamedRecord, QuarantineEvidenceRecord, ReceiptKey, RestoreReceipt, RestoredCut, ScopeRef,
    ServingScope, TerminalSealEvidenceRecord,
};
use rtdb_cell::residency::Residency;
use rtdb_cell::standing::{Standing, SuspensionId, TerminalDecision};
use rtdb_format::census::CensusRegister;
use rtdb_value::place::Selector;
use rtdb_history::fork_filter::{ForkFilter, ForkFilterEntry};
use rtdb_value::coord::{Lsn, TerminalCut, Version, WriterEpoch};
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::error::{Anomaly, Result};
use rtdb_value::id::TableRef;
use uuid::Uuid;

struct AllowAll;

#[async_trait]
impl AccessAuthorizer for AllowAll {
    async fn admits(&self, _p: &str, _target: LifecycleTarget<'_>, _v: LifecycleVerb) -> Result<bool> {
        Ok(true)
    }
}

#[derive(Default)]
struct FakeHeads {
    events: Mutex<Vec<String>>,
    heads: Mutex<std::collections::BTreeMap<Db, (u64, u64, u64, Standing)>>,
    hot_dbs: Mutex<BTreeSet<Db>>,
    births: Mutex<std::collections::BTreeMap<Db, Vec<u8>>>,
    end_on_second_head_view: Mutex<Option<Db>>,
    restores: Mutex<std::collections::BTreeMap<(Db, [u8; 32]), (Option<Db>, RestoreReceipt)>>,
    fail_next_exact_report: Mutex<bool>,
    occupied_children: Mutex<BTreeSet<Db>>,
    fork_time_lo: Mutex<i64>,
    wakes: Mutex<Vec<Db>>,
}

impl FakeHeads {
    fn insert_live(&self, db: Db, version: u64, lsn: u64, epoch: u64) {
        self.heads.lock().insert(db, (version, lsn, epoch, Standing::default()));
    }
}

impl DueReporter for FakeHeads {
    fn report<'a>(
        &'a self,
        _db: Uuid,
        position: ReportPosition,
        _set: &'a DueSet,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        self.events.lock().push(format!("report:v{}:cover={}", position.head_version, position.is_cover()));
        if !position.is_cover() && std::mem::take(&mut *self.fail_next_exact_report.lock()) {
            return Box::pin(async { Err(Anomaly::from_code(rtdb_cell::errors::ACT_OUTCOME, "The exact report was interrupted")) });
        }
        Box::pin(async { Ok(()) })
    }
}

#[async_trait]
impl HeadAuthority for FakeHeads {
    async fn read_standing(&self, db: Db) -> Result<(u64, u64, Standing)> {
        Ok(self.heads.lock().get(&db).map_or((0, 0, Standing::default()), |(v, l, _, s)| (*v, *l, s.clone())))
    }

    async fn restore_frontier(&self, db: Db, expected: logkeeper_contract::HeadVersion) -> Result<(Version, WriterEpoch)> {
        let heads = self.heads.lock();
        let (generation, lsn, writer_epoch, _) = heads.get(&db).unwrap();
        assert_eq!(*generation, expected.0);
        Ok((Version(*lsn), WriterEpoch(*writer_epoch)))
    }

    async fn locate(&self, db: Db) -> Result<Option<(u64, Place)>> {
        let hot = self.hot_dbs.lock().contains(&db);
        Ok(self.heads.lock().get(&db).map(|(v, _, _, s)| {
            let place = match s {
                Standing::Ended(_) => Place::Ended { moved: None },
                Standing::Live { .. } if hot => Place::Here,
                Standing::Live { .. } => {
                    Place::Parked { version: logkeeper_contract::HeadVersion(*v), root: bytes::Bytes::new() }
                }
            };
            (*v, place)
        }))
    }

    async fn apply_seal(&self, db: Db, op: SealOp) -> Result<SealOutcome> {
        let mut heads = self.heads.lock();
        let entry = heads.entry(db).or_insert((0, 0, 1, Standing::default()));
        match op {
            SealOp::CommitStanding { next_standing, .. } | SealOp::Park { next_standing, .. } => {
                entry.0 += 1;
                entry.3 = next_standing;
            }
            SealOp::Seat { next_standing, writer_epoch, .. } => {
                entry.0 += 1;
                entry.2 = writer_epoch;
                entry.3 = next_standing;
                self.hot_dbs.lock().insert(db);
                self.wakes.lock().push(db);
            }
            SealOp::End { decision, .. } => {
                entry.0 += 1;
                entry.3 = Standing::Ended(decision);
            }
            SealOp::Restore { target_position, next_standing, retry_digest, kept, .. } => {
                let pred_epoch = entry.2;
                let source_through = entry.1;
                entry.0 += 1;
                entry.1 = source_through + 1;
                entry.2 += 1;
                entry.3 = next_standing;
                let receipt = RestoreReceipt {
                    predecessor: ServingScope {
                        r#ref: ScopeRef { database_id: db, writer_epoch: pred_epoch },
                        pool: Pool::new("p1"),
                        cell: Cell::new("c1"),
                    },
                    successor: ServingScope {
                        r#ref: ScopeRef { database_id: db, writer_epoch: entry.2 },
                        pool: Pool::new("p1"),
                        cell: Cell::new("c1"),
                    },
                    restored: Some(RestoredCut {
                        mark: RestoreMark { cap: target_position, at: rtdb_value::coord::Version(source_through + 41), cap_time_micros: Some(500) },
                        source_through: rtdb_value::coord::Lsn(source_through),
                        source_root: [7; 32],
                        proof: rtdb_history::lineage::restore::RestoreCutProof::Genesis,
                        marker: rtdb_history::lineage::restore::RestoredCutSeal {
                            frame_digest: [1; 32],
                            sealed: vec![2],
                        },
                        sealed_restore: Vec::new(),
                    }),
                    cut: None,
                    undone: None,
                    cause: Vec::new(),
                    marker_home_lsn: None,
                    certificate: None,
                };
                self.restores.lock().insert((db, retry_digest), (kept, receipt));
            }
            SealOp::PrepareMove { expected_version, .. } => {
                let (version, lsn, writer_epoch, _) = entry;
                assert_eq!(*version, expected_version);
                return Ok(SealOutcome::Sealed { version: *version, lsn: *lsn, writer_epoch: *writer_epoch });
            }
            SealOp::Adopt { next_standing, .. } => {
                entry.0 += 1;
                entry.3 = next_standing;
            }
            SealOp::DeclareLost { successor, end_position, .. } => {
                entry.0 += 1;
                entry.3 = Standing::Ended(TerminalDecision::Lost { successor: successor.0, end_position });
            }
        }
        Ok(SealOutcome::Sealed { version: entry.0, lsn: entry.1, writer_epoch: entry.2 })
    }

    async fn birth(&self, db: Db, _plan: BirthPlan) -> Result<Born> {
        self.heads.lock().entry(db).or_insert((1, 0, 1, Standing::default()));
        let bytes = db.0.as_bytes().to_vec();
        self.births.lock().insert(db, bytes.clone());
        self.events.lock().push(format!("birth:{db}"));
        Ok(Born { version: 1, lsn: 0, writer_epoch: 1, birth_bytes: bytes, loss_cut: None })
    }

    async fn prepare_fork(&self, child: Db, fork: PreparedFork) -> Result<Born> {
        self.events.lock().push(format!("prepare:{child}:pos={}:exp={}", fork.cut.position, fork.expires_at));
        self.heads.lock().entry(child).or_insert((1, fork.cut.position, 2, Standing::default()));
        let bytes = format!("fork-birth:{child}").into_bytes();
        self.births.lock().insert(child, bytes.clone());
        Ok(Born { version: 1, lsn: fork.cut.position, writer_epoch: 2, birth_bytes: bytes, loss_cut: None })
    }

    async fn require_unclaimed(&self, db: Db) -> Result<()> {
        if self.heads.lock().contains_key(&db) {
            return Err(Anomaly::from_code(rtdb_cell::errors::CLAIMED_ID_TAKEN, "used"));
        }
        Ok(())
    }

    async fn derive(&self, _db: Db, _disposition: Disposition) -> Result<DueSet> {
        Ok(DueSet::empty())
    }

    async fn append_history_window(&self, _db: Db, _window: Duration) -> Result<u64> { Ok(1) }
    async fn edit_census_register(&self, _db: Db, _declaration: CensusRegister) -> Result<()> { Ok(()) }
    async fn restore_shards(&self, _: Db, _: Version, _: [u8; 32], _: Option<u64>) -> Result<Option<(u64, rtdb_shard::RestoredShards)>> { Ok(None) }
    async fn restore_points(&self, _db: Db) -> Result<RestorePoints> {
        Ok(RestorePoints {
            readable_floor: ReadableFloor { system_time_micros: 0, history_window_secs: 60 },
            restorable: RestorableRange { from_micros: 0, through_micros: 1 },
        })
    }

    async fn head_view(&self, db: Db) -> Result<Option<HeadView>> {
        let mut heads = self.heads.lock();
        let view = heads.get(&db).map(|(version, position, writer_epoch, standing)| HeadView {
            version: *version,
            position: *position,
            writer_epoch: *writer_epoch,
            standing: standing.clone(),
        });
        if self.end_on_second_head_view.lock().as_ref() == Some(&db) {
            *self.end_on_second_head_view.lock() = None;
            if let Some(entry) = heads.get_mut(&db) {
                entry.3 = Standing::Ended(TerminalDecision::Dropped { end_position: entry.1 });
            }
        }
        Ok(view)
    }

    async fn verify_fork_log_cut(&self, _: Db, _: rtdb_value::coord::TerminalCut, _: &[u8]) -> Result<()> { Ok(()) }

    async fn fork_birth(&self, child: Db) -> Result<Option<Vec<u8>>> {
        Ok(self.births.lock().get(&child).cloned())
    }

    async fn fork_time(&self) -> Result<(i64, i64)> {
        let lo = *self.fork_time_lo.lock();
        let lo = if lo == 0 { 100 } else { lo };
        Ok((lo, lo + 100))
    }
    async fn resolve_restore_time(&self, _db: Db, as_of_micros: i64) -> Result<(u64, TerminalCut)> {
        Ok((1, TerminalCut { position: 1, time_micros: Some(as_of_micros) }))
    }
    async fn verify_quarantine_bound(&self, _db: Db, _evidence: &QuarantineEvidenceRecord, _seal: &[u8]) -> Result<u64> {
        Ok(0)
    }
    async fn install_quarantine_successor(&self, _db: Db, _evidence: &QuarantineEvidenceRecord, _seal: &[u8], _v: u64) -> Result<()> {
        Ok(())
    }
    async fn prepare_terminal_seal(&self, _db: Db, expected_version: u64, _evidence: &TerminalSealEvidenceRecord) -> Result<u64> {
        Ok(expected_version)
    }

    async fn recorded_restore(&self, db: Db, retry_digest: [u8; 32]) -> Result<Option<(Option<Db>, RestoreReceipt)>> {
        Ok(self.restores.lock().get(&(db, retry_digest)).cloned())
    }

    async fn verify_discard_birth(&self, child: Db, _target: &ForkDiscardTarget) -> Result<VerifiedDiscardBirth> {
        if let Some(birth) = self.births.lock().get(&child).cloned() {
            return Ok(VerifiedDiscardBirth::Sealed(birth));
        }
        let heads = self.heads.lock();
        let (_, lsn, _, _) = heads.get(&child).unwrap();
        Ok(VerifiedDiscardBirth::Unsealed { root_lsn: Lsn(*lsn) })
    }

    async fn retire_unborn(&self, child: Db, _order: ForkDiscard, _expected_feed_key: &[u8]) -> Result<RetireOutcome> {
        if self.occupied_children.lock().contains(&child) {
            return Ok(RetireOutcome::Occupied);
        }
        Ok(RetireOutcome::Unborn(b"fence".to_vec()))
    }
    async fn await_quiet(&self, _db: Db) -> Result<()> { Ok(()) }
    async fn moved_standing(&self, _db: Db, _from_pool: &Pool) -> Result<(u64, u64, Standing)> { Ok((0, 0, Standing::default())) }
    async fn retire_moved_dues(&self, _db: Db, _to_pool: &Pool) -> Result<()> { Ok(()) }
    async fn run_hygiene(&self, _db: Db) -> Result<()> { Ok(()) }
    async fn roll(&self, _db: Db, _reopening: rtdb_cell::lifecycle::seats::Reopening) -> Result<Rolled> { Ok(Rolled::Kept) }
    async fn release(&self, _db: Db) {}
    async fn fence_for_move(&self, _db: Db) -> Result<bool> { Ok(true) }
}

struct DirectDispatcher {
    acts: Arc<LifecycleActs>,
    dispatches: Mutex<Vec<String>>,
}

#[async_trait]
impl ActDispatcher for DirectDispatcher {
    async fn dispatch(&self, _pool: &Pool, act: LifecycleAct) -> Result<LifecycleOutcome> {
        self.dispatches.lock().push(format!("{act:?}"));
        self.acts.act(act).await
    }

    async fn read(&self, _pool: &Pool, read: LifecycleRead) -> Result<LifecycleReadAnswer> {
        self.acts.read(read).await
    }
}

fn harness() -> (ControlRecords, Arc<FakeHeads>, Arc<LifecycleActs>, Arc<DirectDispatcher>, LifecycleDesk) {
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let heads = Arc::new(FakeHeads::default());
    let residency = Arc::new(Residency::new(64, 16));
    let acts = Arc::new(LifecycleActs::new(
        Cell::new("c1"),
        Pool::new("p1"),
        residency,
        records.clone(),
        heads.clone(),
        heads.clone(),
        rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
    ));
    let dispatcher = Arc::new(DirectDispatcher { acts: acts.clone(), dispatches: Mutex::new(Vec::new()) });
    let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
    let desk = LifecycleDesk::new(
        Cell::new("c1"),
        records.clone(),
        policy,
        30_000,
        Arc::new(AllowAll),
        dispatcher.clone(),
        rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
    );
    (records, heads, acts, dispatcher, desk)
}

#[tokio::test]
async fn two_phase_fork_prepares_without_name_and_attach_binds_and_records_disposition() {
    let (records, heads, _, dispatcher, desk) = harness();
    let parent = Db(Uuid::from_u128(100));
    let child = Db(Uuid::from_u128(101));
    heads.insert_live(parent, 3, 12, 1);

    let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p1") };
    let fork_key = ReceiptKey { issued_at_millis: 1_000, principal: "alice".into(), key: "prep-1".into() };
    let filter = ForkFilter::new(vec![
        ForkFilterEntry::new(TableRef::new("app", "rows"), Selector::Family(vec![b'a']), None).unwrap(),
    ])
    .unwrap();

    // Filtered prepare without an exact cut time is refused before dispatch.
    let bad_prepare = LifecycleRequest::PrepareFork {
        custody_edep: None,
        parent: DatabaseName::parse("orders").unwrap(),
        parent_db: parent,
        child,
        pool: Pool::new("p1"),
        cut: TerminalCut { position: 12, time_micros: None },
        evidence: rtdb_cell::lifecycle::acts::ForkParentEvidence::LogSeal(b"seal".to_vec()),
        filter: Some(filter.clone()),
        feed_key: b"feed-101".to_vec(),
        history_window: None,
        expires_at: 9_000,
    };
    assert_eq!(desk.admit(&caller, &fork_key, 1_000, bad_prepare).await.unwrap_err().code.name, "rtdb.multi/fork-evidence");
    assert!(dispatcher.dispatches.lock().is_empty());

    // Valid filtered prepare succeeds, creates NamedRecord, and leaves pool name unbound.
    let prepare = LifecycleRequest::PrepareFork {
        custody_edep: None,
        parent: DatabaseName::parse("orders").unwrap(),
        parent_db: parent,
        child,
        pool: Pool::new("p1"),
        cut: TerminalCut { position: 12, time_micros: Some(500) },
        evidence: rtdb_cell::lifecycle::acts::ForkParentEvidence::LogSeal(b"seal".to_vec()),
        filter: Some(filter),
        feed_key: b"feed-101".to_vec(),
        history_window: Some(Duration::from_secs(7200)),
        expires_at: 9_000,
    };
    let prepared = desk.admit(&caller, &fork_key, 1_000, prepare).await.unwrap();
    assert!(prepared.admits_fork(child));
    assert!(records.name(&Pool::new("p1"), "orders-fork").await.unwrap().is_none());
    let named = records.named(&Cell::new("c1"), child).await.unwrap().unwrap().value;
    assert_eq!(named.feed_key, b"feed-101".to_vec());
    assert_eq!(named.fork_source.unwrap().parent, parent);

    // Attach from a foreign principal is refused.
    let bob = CallerScope::Pool { principal: "bob".into(), pool: Pool::new("p1") };
    let attach_bob_key = ReceiptKey { issued_at_millis: 1_010, principal: "bob".into(), key: "att-bob".into() };
    let attach_req = LifecycleRequest::Attach {
        child,
        name: Some(DatabaseName::parse("orders-fork").unwrap()),
        pool: Pool::new("p1"),
        placement: Pool::new("p1"),
        reservation_receipt: fork_key.clone(),
        principals: BTreeSet::from(["alice".to_string()]),
    };
    assert_eq!(desk.admit(&bob, &attach_bob_key, 1_010, attach_req.clone()).await.unwrap_err().code.name, "rtdb.auth/access-denied");

    // Attach from owning principal binds pool name, claims route, and transitions ForkDisposition to Attached.
    let attach_key = ReceiptKey { issued_at_millis: 1_020, principal: "alice".into(), key: "att-1".into() };
    let attached = desk.admit(&caller, &attach_key, 1_020, attach_req.clone()).await.unwrap();
    assert!(matches!(attached, LifecycleOutcome::Created { database, writer_epoch: 2, .. } if database == child));
    assert_eq!(records.name(&Pool::new("p1"), "orders-fork").await.unwrap().unwrap().value.serving(), Some(child));
    assert_eq!(records.read_named_route(&Cell::new("c1"), "orders-fork").await.unwrap().unwrap().value.database, child);
    assert!(matches!(
        records.fork_disposition(&Pool::new("p1"), child).await.unwrap().unwrap().value,
        ForkDisposition::Attached { writer_epoch: 2, .. }
    ));

    // A second attach under a new receipt key replays the same publication.
    let count_before = dispatcher.dispatches.lock().len();
    let attach_key_2 = ReceiptKey { issued_at_millis: 1_030, principal: "alice".into(), key: "att-2".into() };
    let reattached = desk.admit(&caller, &attach_key_2, 1_030, attach_req).await.unwrap();
    assert_eq!(reattached, attached);
    assert_eq!(dispatcher.dispatches.lock().len(), count_before);

    // Attaching with a different name/binding conflicts.
    let attach_key_3 = ReceiptKey { issued_at_millis: 1_040, principal: "alice".into(), key: "att-3".into() };
    let conflict_attach = LifecycleRequest::Attach {
        child,
        name: Some(DatabaseName::parse("other-name").unwrap()),
        pool: Pool::new("p1"),
        placement: Pool::new("p1"),
        reservation_receipt: fork_key,
        principals: BTreeSet::from(["alice".to_string()]),
    };
    assert_eq!(desk.admit(&caller, &attach_key_3, 1_040, conflict_attach).await.unwrap_err().code.name, "rtdb.multi/retry-conflict");
}

#[tokio::test]
async fn unnamed_attach_publishes_one_id_route_and_replays_the_same_reservation() {
    let (records, _, _, dispatcher, desk) = harness();
    let cell = Cell::new("c1");
    let pool = Pool::new("p1");
    let parent = Db(Uuid::from_u128(110));
    let child = Db(Uuid::from_u128(111));
    let caller = CallerScope::Pool { principal: "alice".into(), pool: pool.clone() };
    let fork = ReceiptKey { issued_at_millis: 1_000, principal: "alice".into(), key: "fork".into() };
    let request = LifecycleRequest::PrepareFork {
        custody_edep: None,
        parent: DatabaseName::parse("orders").unwrap(), parent_db: parent, child, pool: pool.clone(),
        cut: TerminalCut { position: 12, time_micros: Some(500) }, evidence: rtdb_cell::lifecycle::acts::ForkParentEvidence::LogSeal(b"seal".to_vec()),
        filter: None, feed_key: b"opaque-birth-key".to_vec(), history_window: None, expires_at: 9_000,
    };
    desk.admit(&caller, &fork, 1_000, request).await.unwrap();
    assert!(records.read_route(&cell, child).await.unwrap().is_none());
    assert_eq!(records.binding(&cell, child).await.unwrap().unwrap().access, Some(rtdb_database::attached::TenantAccess::Hidden));

    let retry = ReceiptKey { issued_at_millis: 1_030, principal: "alice".into(), key: "attach".into() };
    let attach = LifecycleRequest::Attach {
        child, name: None, pool: pool.clone(), placement: pool.clone(),
        reservation_receipt: fork.clone(), principals: BTreeSet::new(),
    };
    let outcome = desk.admit(&caller, &retry, 1_030, attach.clone()).await.unwrap();
    assert!(matches!(outcome, LifecycleOutcome::Created { database, .. } if database == child));
    let after_attach = dispatcher.dispatches.lock().len();
    assert_eq!(desk.admit(&caller, &retry, 1_031, attach).await.unwrap(), outcome);
    assert_eq!(dispatcher.dispatches.lock().len(), after_attach);
    let route = records.read_route(&cell, child).await.unwrap().unwrap().value;
    assert_eq!(route.position, rtdb_cell::records::RoutePosition(2));
    assert_eq!(route.database, child);
    let binding = records.binding(&cell, child).await.unwrap().unwrap();
    assert_eq!(binding.birth.name, None);
    assert_eq!(binding.birth.feed_key, b"opaque-birth-key");
    assert!(records.read_named_route(&cell, &child.to_string()).await.unwrap().is_none());

    let other = ReceiptKey { principal: "bob".into(), key: "attach".into(), ..retry };
    let other_fork = ReceiptKey { principal: "bob".into(), ..fork };
    let other_caller = CallerScope::Pool { principal: "bob".into(), pool: pool.clone() };
    let forged = LifecycleRequest::Attach {
        child, name: None, pool: pool.clone(), placement: pool,
        reservation_receipt: other_fork, principals: BTreeSet::new(),
    };
    assert_eq!(desk.admit(&other_caller, &other, 1_031, forged).await.unwrap_err().code, rtdb_cell::errors::RETRY_CONFLICT);
}

#[tokio::test]
async fn prepare_fork_refuses_ledger_and_discarded_child_and_attach_unbinds_if_child_ended() {
    let (records, heads, acts, _, desk) = harness();
    let ledger = Db(Uuid::from_u128(200));
    records
        .create_named(&Cell::new("c1"), ledger, &NamedRecord { class: DatabaseClass::Ledger, ..NamedRecord::new("led") })
        .await
        .unwrap();
    let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p1") };
    let key = ReceiptKey { issued_at_millis: 2_000, principal: "alice".into(), key: "led-fork".into() };
    let req = LifecycleRequest::PrepareFork {
        custody_edep: None,
        parent: DatabaseName::parse("led").unwrap(),
        parent_db: ledger,
        child: Db(Uuid::from_u128(201)),
        pool: Pool::new("p1"),
        cut: TerminalCut { position: 1, time_micros: Some(10) },
        evidence: rtdb_cell::lifecycle::acts::ForkParentEvidence::LogSeal(b"seal".to_vec()),
        filter: None,
        feed_key: Vec::new(),
        history_window: None,
        expires_at: 9_000,
    };
    assert_eq!(desk.admit(&caller, &key, 2_000, req).await.unwrap_err().code, rtdb_cell::errors::LEDGER_CLASS);

    // If a child ends between bind and re-check in attach, attach unbinds its name and refuses.
    let child = Db(Uuid::from_u128(202));
    heads.insert_live(child, 1, 5, 1);
    *heads.end_on_second_head_view.lock() = Some(child);
    let err = acts.attach(child, Some(&DatabaseName::parse("ephemeral").unwrap())).await.unwrap_err();
    assert_eq!(err.code.name, "rtdb.multi/lifecycle-conflict");
    assert_eq!(records.name(&Pool::new("p1"), "ephemeral").await.unwrap().unwrap().value.serving(), None);
}

#[tokio::test]
async fn split_terminal_seals_ordered_children_and_replay_terminal_reads_standing_decisions() {
    let (records, heads, _, dispatcher, desk) = harness();
    let parent = Db(Uuid::from_u128(300));
    let child_a = Db(Uuid::from_u128(301));
    let child_b = Db(Uuid::from_u128(302));
    let unknown = Db(Uuid::from_u128(399));
    heads.insert_live(parent, 5, 42, 3);

    let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p1") };
    let read_req = |db| LifecycleReadRequest {
        name: DatabaseName::parse("orders").unwrap(),
        pool: Pool::new("p1"),
        read: LifecycleRead::ReplayTerminal { db },
    };

    // ReplayTerminal returns Gone before birth and NoDecision while live.
    assert_eq!(desk.read(&caller, read_req(unknown)).await.unwrap(), LifecycleReadAnswer::Terminal(TerminalReplay::Gone));
    assert_eq!(desk.read(&caller, read_req(parent)).await.unwrap(), LifecycleReadAnswer::Terminal(TerminalReplay::NoDecision));

    // A split with fewer than 2 children and no explicit source is refused at admission.
    let bad_split = TerminalSealEvidenceRecord {
        database: parent,
        successor: Uuid::nil(),
        cut_position: 42,
        cut_time_micros: Some(900),
        capture_digest: [9; 32],
        sealed_batch: None,
        split_children: vec![(child_a, [1; 32])],
        split_source: None,
        retain_for: 0,
        retain_until_micros: None,
    };
    let bad_key = ReceiptKey { issued_at_millis: 3_000, principal: "alice".into(), key: "split-bad".into() };
    let err = desk
        .admit(
            &caller,
            &bad_key,
            3_000,
            LifecycleRequest::SealTerminal { name: DatabaseName::parse("orders").unwrap(), pool: Pool::new("p1"), db: parent, evidence: bad_split },
        )
        .await
        .unwrap_err();
    assert_eq!(err.code.name, "rtdb.multi/seal-terminal");

    // Retention exceeding policy max_window is refused at admission.
    let over_retained = TerminalSealEvidenceRecord {
        database: parent,
        successor: Uuid::nil(),
        cut_position: 42,
        cut_time_micros: Some(900),
        capture_digest: [9; 32],
        sealed_batch: None,
        split_children: vec![(child_a, [1; 32]), (child_b, [2; 32])],
        split_source: None,
        retain_for: 999_999,
        retain_until_micros: None,
    };
    let ret_key = ReceiptKey { issued_at_millis: 3_005, principal: "alice".into(), key: "split-ret".into() };
    let pool = Pool::new("p1");
    let dispatches_before_refusal = dispatcher.dispatches.lock().len();
    let err = desk
        .admit(
            &caller,
            &ret_key,
            3_005,
            LifecycleRequest::SealTerminal { name: DatabaseName::parse("orders").unwrap(), pool: pool.clone(), db: parent, evidence: over_retained },
        )
        .await
        .unwrap_err();
    assert_eq!(err.code, rtdb_cell::errors::TERMINAL_RETENTION);
    let receipt_key = records.receipt_key(&pool, &ret_key).unwrap();
    assert!(records.receipts().read(&receipt_key).await.unwrap().is_none());
    assert_eq!(dispatcher.dispatches.lock().len(), dispatches_before_refusal);

    // Valid split terminal seals ordered children and ReplayTerminal answers Split with verified evidence.
    let split = TerminalSealEvidenceRecord {
        database: parent,
        successor: Uuid::nil(),
        cut_position: 42,
        cut_time_micros: Some(900),
        capture_digest: [9; 32],
        sealed_batch: None,
        split_children: vec![(child_a, [1; 32]), (child_b, [2; 32])],
        split_source: None,
        retain_for: 60,
        retain_until_micros: None,
    };
    let split_key = ReceiptKey { issued_at_millis: 3_010, principal: "alice".into(), key: "split-ok".into() };
    let sealed = desk
        .admit(
            &caller,
            &split_key,
            3_010,
            LifecycleRequest::SealTerminal {
                name: DatabaseName::parse("orders").unwrap(),
                pool: Pool::new("p1"),
                db: parent,
                evidence: split.clone(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        sealed,
        LifecycleOutcome::TerminalSplit {
            database: parent,
            children: vec![(child_a, [1; 32]), (child_b, [2; 32])],
            end_position: 42,
            end_version: 6,
        }
    );

    let replayed = desk.read(&caller, read_req(parent)).await.unwrap();
    assert_eq!(
        replayed,
        LifecycleReadAnswer::Terminal(TerminalReplay::Split {
            decision: TerminalDecision::Split {
                children: vec![(child_a.0, [1; 32]), (child_b.0, [2; 32])],
                end_position: 42,
                evidence_digest: split.digest(),
            },
            evidence: split,
        })
    );
}

#[tokio::test]
async fn quarantine_blocks_split_terminal_seal() {
    let (_, heads, acts, _, _) = harness();
    let db = Db(Uuid::from_u128(350));
    heads.heads.lock().insert(
        db,
        (
            2,
            10,
            1,
            Standing::Live {
                service: Default::default(),
                quarantine: Some(rtdb_cell::standing::Quarantine { evidence_digest: [5; 32], verified_through: None }),
            },
        ),
    );
    let split = TerminalSealEvidenceRecord {
        database: db,
        successor: Uuid::nil(),
        cut_position: 10,
        cut_time_micros: Some(123),
        capture_digest: [8; 32],
        sealed_batch: None,
        split_children: vec![(Db(Uuid::from_u128(351)), [1; 32]), (Db(Uuid::from_u128(352)), [2; 32])],
        split_source: None,
        retain_for: 0,
        retain_until_micros: None,
    };
    let err = acts.seal_terminal(db, split).await.unwrap_err();
    assert_eq!(err.code.name, rtdb_value::error::WRITER_QUARANTINED);
}

#[tokio::test]
async fn restore_returns_cut_proof_receipt_handles_at_head_and_refuses_while_suspended() {
    let (_, heads, _, _, desk) = harness();
    let db = Db(Uuid::from_u128(400));
    heads.insert_live(db, 4, 15, 3);
    let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p1") };

    // Restoring to the current head position returns an unchanged receipt with restored: None.
    let at_head_key = ReceiptKey { issued_at_millis: 4_000, principal: "alice".into(), key: "rest-head".into() };
    let at_head = desk
        .admit(
            &caller,
            &at_head_key,
            4_000,
            LifecycleRequest::Restore {
                custody_edep: None,
                name: DatabaseName::parse("orders").unwrap(),
                pool: Pool::new("p1"),
                db,
                target_position: 15,
                keep_as: None,
                history_window: None,
            },
        )
        .await
        .unwrap();
    let LifecycleOutcome::Restored { receipt: Some(receipt), marker_position, writer_epoch, .. } = at_head else {
        panic!("expected Restored with receipt");
    };
    assert_eq!((marker_position, writer_epoch), (15, 3));
    assert!(receipt.restored.is_none());
    assert_eq!(receipt.predecessor, receipt.successor);

    // Rewinding below the head records and returns the full RestoreReceipt with proof and marker.
    let rewind_key = ReceiptKey { issued_at_millis: 4_010, principal: "alice".into(), key: "rest-rewind".into() };
    let rewound = desk
        .admit(
            &caller,
            &rewind_key,
            4_010,
            LifecycleRequest::Restore {
                custody_edep: None,
                name: DatabaseName::parse("orders").unwrap(),
                pool: Pool::new("p1"),
                db,
                target_position: 8,
                keep_as: None,
                history_window: None,
            },
        )
        .await
        .unwrap();
    let LifecycleOutcome::Restored { receipt: Some(receipt), marker_position, writer_epoch, .. } = rewound else {
        panic!("expected Restored with cut receipt");
    };
    assert_eq!((marker_position, writer_epoch), (16, 4));
    assert_eq!(receipt.predecessor.r#ref.writer_epoch, 3);
    assert_eq!(receipt.successor.r#ref.writer_epoch, 4);
    let cut = receipt.restored.expect("cut proof present");
    assert_eq!(cut.mark.cap, rtdb_value::coord::Version(8));
    assert_eq!(cut.source_through, rtdb_value::coord::Lsn(15));
    assert_eq!(cut.mark.at, rtdb_value::coord::Version(56));
    assert_eq!(cut.source_root, [7; 32]);

    // A suspended database refuses restore.
    let suspended_db = Db(Uuid::from_u128(401));
    let id = rtdb_cell::standing::SuspensionId { database_id: suspended_db.0, writer_epoch: 1, retry_key: b"s".to_vec() };
    let cut = rtdb_cell::standing::SuspensionCut { head_position: 5, head_version: 2, time_micros: None, frame_digest: None };
    let standing = Standing::default()
        .step(rtdb_cell::standing::StandingEvent::BeginSuspend { identity: id.clone(), cut })
        .and_then(|s| s.step(rtdb_cell::standing::StandingEvent::CompleteSuspend { identity: id, cut }))
        .unwrap();
    heads.heads.lock().insert(suspended_db, (2, 5, 1, standing));
    let susp_key = ReceiptKey { issued_at_millis: 4_020, principal: "alice".into(), key: "rest-susp".into() };
    let err = desk
        .admit(
            &caller,
            &susp_key,
            4_020,
            LifecycleRequest::Restore {
                custody_edep: None,
                name: DatabaseName::parse("orders").unwrap(),
                pool: Pool::new("p1"),
                db: suspended_db,
                target_position: 2,
                keep_as: None,
                history_window: None,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.code.name, rtdb_value::error::SUSPENDED);
}

#[tokio::test]
async fn an_applied_restore_replays_its_unfinished_receipt_after_suspension() {
    let (records, heads, acts, _, desk) = harness();
    let db = Db(Uuid::from_u128(402));
    let pool = Pool::new("p1");
    let caller = CallerScope::Pool { principal: "alice".into(), pool: pool.clone() };
    let key = ReceiptKey { issued_at_millis: 4_000, principal: "alice".into(), key: "restore-before-suspend".into() };
    let request = LifecycleRequest::Restore {
        custody_edep: None,
        name: DatabaseName::parse("orders").unwrap(),
        pool: pool.clone(),
        db,
        target_position: 8,
        keep_as: None,
        history_window: None,
    };
    heads.insert_live(db, 4, 15, 3);
    *heads.fail_next_exact_report.lock() = true;
    let lost = desk.admit(&caller, &key, 4_000, request.clone()).await.unwrap_err();
    assert_eq!(lost.code, rtdb_cell::errors::ACT_OUTCOME);
    let stored_key = records.receipt_key(&pool, &key).unwrap();
    let pending = records.receipts().read(&stored_key).await.unwrap().unwrap().value;
    assert!(pending.outcome.is_none());
    let (kept, receipt) = heads.recorded_restore(db, pending.request_fingerprint).await.unwrap().unwrap();

    let id = SuspensionId { database_id: db.0, writer_epoch: 4, retry_key: b"suspend".to_vec() };
    assert!(matches!(acts.suspend(db, id, DueSet::empty()).await.unwrap(), LifecycleOutcome::Suspended { .. }));
    let suspended_head = heads.heads.lock()[&db].clone();
    let replayed = desk.admit(&caller, &key, 4_001, request).await.unwrap();

    assert_eq!(replayed, LifecycleOutcome::Restored {
        database: db, writer_epoch: 4, kept, marker_position: 16, receipt: Some(Box::new(receipt)),
    });
    assert_eq!(records.receipts().read(&stored_key).await.unwrap().unwrap().value.outcome, Some(replayed));
    assert_eq!(heads.heads.lock()[&db], suspended_head);
}

#[tokio::test]
async fn discard_fork_checks_parent_cut_filter_feed_key_and_handles_born_child() {
    let (records, heads, _, _, desk) = harness();
    let parent = Db(Uuid::from_u128(500));
    let child = Db(Uuid::from_u128(501));
    heads.insert_live(parent, 3, 20, 1);

    let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p1") };
    let prep_key = ReceiptKey { issued_at_millis: 5_000, principal: "alice".into(), key: "prep-d".into() };
    let cut = TerminalCut { position: 20, time_micros: Some(800) };
    desk.admit(
        &caller,
        &prep_key,
        5_000,
        LifecycleRequest::PrepareFork {
            custody_edep: None,
            parent: DatabaseName::parse("orders").unwrap(),
            parent_db: parent,
            child,
            pool: Pool::new("p1"),
            cut,
            evidence: rtdb_cell::lifecycle::acts::ForkParentEvidence::LogSeal(b"seal".to_vec()),
            filter: None,
            feed_key: b"fk-501".to_vec(),
            history_window: None,
            expires_at: 9_000,
        },
    )
    .await
    .unwrap();

    let order = ForkDiscard { reservation: [3; 32], decision: [4; 32] };

    // Mismatched feed_key is refused.
    let bad_fk_key = ReceiptKey { issued_at_millis: 5_010, principal: "alice".into(), key: "disc-bad-fk".into() };
    let err = desk
        .admit(
            &caller,
            &bad_fk_key,
            5_010,
            LifecycleRequest::DiscardFork {
                child: DatabaseName::parse("orders-fork").unwrap(),
                pool: Pool::new("p1"),
                db: child,
                order,
                target: ForkDiscardTarget { parent, cut, filter: None, feed_key: b"wrong-key".to_vec() },
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.code.name, "rtdb.multi/fork-disposition");

    // Mismatched cut is refused.
    let bad_cut_key = ReceiptKey { issued_at_millis: 5_015, principal: "alice".into(), key: "disc-bad-cut".into() };
    let err = desk
        .admit(
            &caller,
            &bad_cut_key,
            5_015,
            LifecycleRequest::DiscardFork {
                child: DatabaseName::parse("orders-fork").unwrap(),
                pool: Pool::new("p1"),
                db: child,
                order,
                target: ForkDiscardTarget {
                    parent,
                    cut: TerminalCut { position: 19, time_micros: Some(800) },
                    filter: None,
                    feed_key: b"fk-501".to_vec(),
                },
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.code.name, "rtdb.multi/fork-disposition");

    // Discard of an already-born child ends it by drop and records ForkDiscardFence::Born.
    heads.occupied_children.lock().insert(child);
    let ok_key = ReceiptKey { issued_at_millis: 5_020, principal: "alice".into(), key: "disc-born".into() };
    let discarded = desk
        .admit(
            &caller,
            &ok_key,
            5_020,
            LifecycleRequest::DiscardFork {
                child: DatabaseName::parse("orders-fork").unwrap(),
                pool: Pool::new("p1"),
                db: child,
                order,
                target: ForkDiscardTarget { parent, cut, filter: None, feed_key: b"fk-501".to_vec() },
            },
        )
        .await
        .unwrap();
    let LifecycleOutcome::ForkDiscarded { fence_bytes, .. } = discarded else {
        panic!("expected ForkDiscarded");
    };
    let fence: ForkDiscardFence = serde_json::from_slice(&fence_bytes).unwrap();
    assert!(matches!(fence, ForkDiscardFence::Born { position: 20, .. }));
    assert!(matches!(
        records.fork_disposition(&Pool::new("p1"), child).await.unwrap().unwrap().value,
        ForkDisposition::Discarded { fence: ForkDiscardFence::Born { .. }, .. }
    ));
}

#[derive(Default)]
struct RecordingPoolWork {
    ops: Mutex<Vec<String>>,
    fence_still_named: Mutex<bool>,
    collection_pending: Mutex<usize>,
    /// The database whose head holds the slot of a home's row deadline now: what home's writer would resolve from its
    /// placement at its head. A home it names none of holds its own slots.
    holders: Mutex<std::collections::BTreeMap<Db, Db>>,
    /// The erase follow-ups whose owner's witness is recorded.
    settled: Mutex<BTreeSet<rtdb_cell::due::AfterErase>>,
    /// The erases whose purge receipt landed, and what the next scoped-erase job leaves to a later fire.
    purged: Mutex<BTreeSet<u64>>,
    purge_unreadable: Mutex<bool>,
    scope_left: Mutex<Option<rtdb_cell::due_runner::node_executor::ScopeJobLeft>>,
    scope_debt: Mutex<std::collections::VecDeque<rtdb_shard::CompactionDebt>>,
    /// Whether staging of the erase's family still holds an erased unit or an unretired payload key (SHARD-v2 R53).
    staging_held: Mutex<bool>,
}

#[async_trait]
impl rtdb_cell::due_runner::PoolDueWork for RecordingPoolWork {
    async fn convert_reaction_due(&self, _: Db, _: &rtdb_cell::due::RowDeadlineDue) -> Result<bool> {
        panic!("this fixture does not install keyed reaction custody")
    }
    async fn convert_reaction_firings(
        &self, _: Db, _: Uuid, _: rtdb_value::coord::Version,
    ) -> Result<rtdb_cell::due_runner::FireOutcome> {
        panic!("this fixture does not install keyed reaction custody")
    }

    async fn maintain(&self, db: Db, _work: &rtdb_cell::due_runner::MaintenanceWork) -> Result<rtdb_cell::due_runner::FireOutcome> {
        self.ops.lock().push(format!("maintain:{db}"));
        Ok(rtdb_cell::due_runner::FireOutcome::Done)
    }
    async fn erase(&self, db: Db) -> Result<()> {
        self.ops.lock().push(format!("erase:{db}"));
        if *self.staging_held.lock() {
            return Err(Anomaly::from_code(rtdb_erasure::errors::ERASE_STAGING_HELD, "staging still holds an erased unit"));
        }
        Ok(())
    }
    async fn collect(&self, db: Db) -> Result<rtdb_erasure::Collected> {
        self.ops.lock().push(format!("collect:{db}"));
        Ok(rtdb_erasure::Collected { deleted: 0, pending: *self.collection_pending.lock() })
    }
    async fn dispose(&self, ended: rtdb_log::ended::LogEnded) -> Result<Option<rtdb_store::register::Millis>> {
        self.ops.lock().push(format!("dispose:{}", ended.db()));
        Ok(None)
    }
    async fn reclaim(&self, db: Db) -> Result<()> {
        self.ops.lock().push(format!("reclaim:{db}"));
        Ok(())
    }
    async fn deadline_holder(&self, home: Db, _: &rtdb_cell::due::RowDeadlineDue) -> Result<rtdb_cell::due_runner::DeadlineHolder> {
        self.ops.lock().push(format!("deadline_holder:{home}"));
        Ok(rtdb_cell::due_runner::DeadlineHolder::at(self.holders.lock().get(&home).copied().unwrap_or(home)))
    }
    async fn close_fork_edge(&self, parent: Db, child: Db) -> Result<()> {
        self.ops.lock().push(format!("close_fork_edge:{parent}->{child}"));
        Ok(())
    }
    async fn collect_fork_staging(&self, child: Db, attempt: Uuid) -> Result<()> {
        self.ops.lock().push(format!("collect_fork_staging:{child}:{attempt}"));
        Ok(())
    }
    async fn fence_segment(&self, db: Db, _segment: &[u8], orphan: bool) -> Result<bool> {
        self.ops.lock().push(format!("fence:{db}:orphan={orphan}"));
        Ok(*self.fence_still_named.lock())
    }
    async fn run_app_due(&self, db: Db, app: &rtdb_cell::due::AppDue) -> Result<rtdb_cell::due_runner::FireOutcome> {
        self.ops.lock().push(format!("app:{db}:{}", app.at_micros));
        Ok(rtdb_cell::due_runner::FireOutcome::Done)
    }
    async fn after_erase_owed(&self, _issuer: Db, after: &rtdb_cell::due::AfterErase) -> Result<bool> {
        Ok(!self.settled.lock().contains(after))
    }
    async fn after_erase(&self, issuer: Db, after: &rtdb_cell::due::AfterErase) -> Result<()> {
        self.ops.lock().push(format!("after_erase:{issuer}:{}", after.position));
        self.settled.lock().insert(*after);
        Ok(())
    }
    async fn hold_fence_close(&self, issuer: rtdb_cell::due::HoldFenceClose) -> Result<rtdb_cell::due_runner::node_executor::ScopeJobLeft> {
        self.ops.lock().push(format!("hold_fence_close:{}", Db(issuer.0)));
        Ok(self.scope_left.lock().take().unwrap_or(rtdb_cell::due_runner::node_executor::ScopeJobLeft::Nothing))
    }
    async fn scope_freeze_debt(&self, _issuer: Db, _due: &rtdb_cell::due::PlacedScopeJobDue) -> Result<rtdb_shard::FreezeDebt> {
        Ok(rtdb_shard::FreezeDebt::DueAt(rtdb_value::timestamp::Timestamp(0)))
    }
    async fn scope_now(&self, _issuer: Db) -> Result<rtdb_value::timestamp::Timestamp> {
        Ok(rtdb_value::timestamp::Timestamp(0))
    }
    async fn scope_purge_ready(&self, _issuer: Db, due: &rtdb_cell::due::PlacedScopeJobDue) -> Result<bool> {
        if *self.purge_unreadable.lock() {
            return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, "The receipt source could not be opened"));
        }
        Ok(due.job != rtdb_cell::due::OwedScope::Compaction || self.purged.lock().contains(&due.erase))
    }
    async fn scope_compaction_debt(&self, _issuer: Db, _due: &rtdb_cell::due::PlacedScopeJobDue) -> Result<rtdb_shard::CompactionDebt> {
        Ok(self.scope_debt.lock().pop_front().unwrap_or(rtdb_shard::CompactionDebt::Owed))
    }
    async fn scope_job(&self, issuer: Db, due: &rtdb_cell::due::PlacedScopeJobDue) -> Result<rtdb_cell::due_runner::node_executor::ScopeJobLeft> {
        self.ops.lock().push(format!("scope_job:{issuer}:{:?}:{}", due.job, due.erase));
        Ok(self.scope_left.lock().take().unwrap_or(rtdb_cell::due_runner::node_executor::ScopeJobLeft::Nothing))
    }
}

#[tokio::test]
async fn an_erase_follow_up_fires_at_a_cold_owner_and_a_replayed_one_wakes_nothing() {
    use rtdb_cell::due::{AfterErase, DuePurpose, DueTarget, OwedAfterErase};
    use rtdb_cell::due_runner::FireOutcome;

    let (_records, heads, _acts, work, _executor, runner) = due_harness();
    let db = Db(Uuid::from_u128(706));
    heads.insert_live(db, 2, 10, 1);

    // The pool-level erase job wakes no database: an erase's router and kept-total follow-ups are dues of their own.
    assert_eq!(runner.fire_purpose(db, &DuePurpose::Erase { due_at_micros: None }).await.unwrap(), FireOutcome::Done);
    assert!(heads.wakes.lock().is_empty());

    let after = AfterErase {
        position: 4, owed: OwedAfterErase::KeptTotals, owner: DueTarget::Shard(rtdb_format::log_record::shard::ShardId(2)),
        placed: 3, database: Uuid::from_u128(707),
    };
    assert_eq!(runner.fire_purpose(db, &DuePurpose::AfterErase(after)).await.unwrap(), FireOutcome::Done);
    assert_eq!(*heads.wakes.lock(), vec![db], "the follow-up's own due wakes its cold owner");
    assert_eq!(work.ops.lock().iter().filter(|op| op.starts_with("after_erase:")).count(), 1);

    heads.wakes.lock().clear();
    assert_eq!(runner.fire_purpose(db, &DuePurpose::AfterErase(after)).await.unwrap(), FireOutcome::Done);
    assert!(heads.wakes.lock().is_empty(), "a replayed follow-up whose witness is recorded wakes nothing");
    assert_eq!(work.ops.lock().iter().filter(|op| op.starts_with("after_erase:")).count(), 1, "and runs nothing");

    let unsharded = AfterErase { owner: DueTarget::Unsharded, placed: 0, owed: OwedAfterErase::RouterRetirement, database: db.0, ..after };
    assert_eq!(runner.fire_purpose(db, &DuePurpose::AfterErase(unsharded)).await.unwrap(), FireOutcome::Done, "N = 1 fires the same due at home");
    assert_eq!(work.ops.lock().iter().filter(|op| op.starts_with("after_erase:")).count(), 2);
}

/// SHARD-v2 §5.1 R56 (unrun): a scoped-erase job is a due of the issuer that reaches its owner's writer, waking a cold database for
/// it as every due that reaches a writer does; a compaction waits, before anything is woken, for the purge receipt of the erase it
/// follows; a job with work left asks again at the instant it comes due, or at the ceiling where it has none.
#[tokio::test]
async fn a_scoped_erase_job_fires_at_its_owner_and_a_compaction_waits_for_its_erase_s_purge_receipt() {
    use rtdb_cell::due::{DuePurpose, PlacedScopeJobDue, ScopeJobDue};
    use rtdb_cell::due_runner::{FireOutcome, node_executor::ScopeJobLeft};
    use rtdb_format::log_record::shard::ShardId;

    let (_records, heads, _acts, work, _executor, runner) = due_harness();
    let db = Db(Uuid::from_u128(716));
    heads.insert_live(db, 2, 10, 1);

    let compaction = PlacedScopeJobDue::compaction(ShardId(2), Uuid::from_u128(717), 9);
    let purpose = DuePurpose::ScopeJob { due: ScopeJobDue::Placed(compaction), at_micros: 0 };
    assert_eq!(runner.fire_purpose(db, &purpose).await.unwrap(), FireOutcome::NotYet);
    *work.purge_unreadable.lock() = true;
    assert_eq!(runner.fire_purpose(db, &purpose).await.unwrap(), FireOutcome::NotYet);
    *work.purge_unreadable.lock() = false;
    assert!(heads.wakes.lock().is_empty());
    assert!(work.ops.lock().iter().all(|op| !op.starts_with("scope_job:")));

    use rtdb_shard::CompactionDebt;
    work.purged.lock().insert(9);
    work.scope_debt.lock().extend([CompactionDebt::Owed, CompactionDebt::Reroot, CompactionDebt::Clean]);
    assert_eq!(runner.fire_purpose(db, &purpose).await.unwrap(), FireOutcome::NotYet);
    assert_eq!(runner.fire_purpose(db, &purpose).await.unwrap(), FireOutcome::Done);
    assert_eq!(*heads.wakes.lock(), vec![db]);
    assert_eq!(work.ops.lock().iter().filter(|op| op.starts_with("scope_job:")).count(), 1);

    let freeze = PlacedScopeJobDue::freeze_clear(ShardId(2), Uuid::from_u128(717));
    *work.scope_left.lock() = Some(ScopeJobLeft::Until(7_000_500));
    assert_eq!(runner.fire_purpose(db, &DuePurpose::ScopeJob { due: ScopeJobDue::Placed(freeze), at_micros: 0 }).await.unwrap(), FireOutcome::Later { at: 7_001 },
        "a freeze still standing asks again when it passes the bound, paced to the millisecond");
    *work.scope_left.lock() = Some(ScopeJobLeft::Waiting);
    let pending = PlacedScopeJobDue::freeze_clear(ShardId::HOME, db.0);
    assert_eq!(runner.fire_purpose(db, &DuePurpose::ScopeJob { due: ScopeJobDue::Placed(pending), at_micros: 0 }).await.unwrap(), FireOutcome::NotYet,
        "a job with work left and no instant of its own waits");
}

#[tokio::test]
async fn a_live_remote_scope_owner_revisits_instead_of_settling_the_claim() {
    use rtdb_cell::{due::{DuePurpose, PlacedScopeJobDue, ScopeJobDue}, due_runner::{FireOutcome, node_executor::ScopeJobLeft}};
    use rtdb_format::log_record::shard::ShardId;

    let (_records, heads, _acts, work, _executor, runner) = due_harness();
    let db = Db(Uuid::from_u128(718));
    heads.insert_live(db, 2, 10, 1);
    let due = PlacedScopeJobDue::freeze_clear(ShardId(2), Uuid::from_u128(719));
    *work.scope_left.lock() = Some(ScopeJobLeft::Elsewhere);
    assert_eq!(runner.fire_purpose(db, &DuePurpose::ScopeJob { due: ScopeJobDue::Placed(due), at_micros: 0 }).await.unwrap(),
        FireOutcome::Later { at: 5_000 });
    assert_eq!(*heads.wakes.lock(), vec![db]);
}

#[tokio::test]
async fn hold_close_wakes_only_its_issuer_and_retries_without_placed_due_dispatch() {
    use rtdb_cell::due::{DuePurpose, HoldFenceClose, ScopeJobDue};
    use rtdb_cell::due_runner::{FireOutcome, node_executor::ScopeJobLeft};

    let registers = rtdb_cell::registers::Registers::in_memory();
    let (_records, heads, _acts, work, _executor, runner) = due_harness_with_extension(registers, None);
    let issuer = Db(Uuid::from_u128(720));
    let sibling = Db(Uuid::from_u128(721));
    heads.insert_live(issuer, 2, 10, 1);
    heads.insert_live(sibling, 2, 10, 1);
    let purpose = DuePurpose::ScopeJob { due: ScopeJobDue::HoldFenceClose(HoldFenceClose(issuer.0)), at_micros: 0 };
    *work.scope_left.lock() = Some(ScopeJobLeft::Waiting);

    assert_eq!(runner.fire_purpose(sibling, &purpose).await.unwrap_err().code, rtdb_cell::errors::DUE_KEY);
    assert!(heads.wakes.lock().is_empty());
    assert_eq!(runner.fire_purpose(issuer, &purpose).await.unwrap(), FireOutcome::Later { at: 500 });
    assert_eq!(runner.fire_purpose(issuer, &purpose).await.unwrap(), FireOutcome::Done);
    assert!(heads.wakes.lock().iter().all(|db| *db == issuer));
    assert!(!heads.wakes.lock().is_empty());
    assert_eq!(*work.ops.lock(), vec![format!("hold_fence_close:{issuer}"); 2]);
}

/// SHARD-v2 R53 (unrun): while staging holds an erased unit or an unretired payload key, the erase job fails retryably
/// (`erase-staging-held`), so the erase due stays armed and fires the pass again, waking no database; once staging clears the
/// same due runs the pass to its end and is done.
#[tokio::test]
async fn an_erase_job_held_by_staging_fires_again_and_settles_once_staging_clears() {
    use rtdb_cell::due::DuePurpose;
    use rtdb_cell::due_runner::FireOutcome;

    let (_records, heads, _acts, work, _executor, runner) = due_harness();
    let db = Db(Uuid::from_u128(708));
    heads.insert_live(db, 2, 10, 1);
    let purpose = DuePurpose::Erase { due_at_micros: None };

    *work.staging_held.lock() = true;
    for attempt in 1..=3 {
        let held = runner.fire_purpose(db, &purpose).await.expect_err("the held pass fails, so the due is not retired");
        assert_eq!(held.code.name, rtdb_erasure::errors::ERASE_STAGING_HELD.name);
        assert_eq!(work.ops.lock().iter().filter(|op| op.starts_with("erase:")).count(), attempt, "each fire runs the pass again");
    }
    assert!(heads.wakes.lock().is_empty(), "the held erase job wakes no database");

    *work.staging_held.lock() = false;
    assert_eq!(runner.fire_purpose(db, &purpose).await.unwrap(), FireOutcome::Done, "the pass settles once staging cleared");
    assert_eq!(work.ops.lock().iter().filter(|op| op.starts_with("erase:")).count(), 4);
}

#[tokio::test]
async fn collection_due_retries_held_retirements_without_waking_the_database() {
    use rtdb_cell::due::DuePurpose;
    use rtdb_cell::due_runner::FireOutcome;

    let (_records, heads, _acts, work, _executor, runner) = due_harness();
    let db = Db(Uuid::from_u128(705));
    let purpose = DuePurpose::Collect { due_at_micros: None };

    *work.collection_pending.lock() = 1;
    assert_eq!(runner.fire_purpose(db, &purpose).await.unwrap(), FireOutcome::NotYet);
    *work.collection_pending.lock() = 0;
    assert_eq!(runner.fire_purpose(db, &purpose).await.unwrap(), FireOutcome::Done);
    assert!(heads.wakes.lock().is_empty());
}

fn test_pool_log() -> rtdb_log::PoolLog {
    use logkeeper_contract::{CellId, NoRoots, NodeId, Scope};
    use logkeeper_testkit::MemoryLog;

    let world = MemoryLog::world(Duration::from_millis(100));
    let scope = Scope { cell: CellId::new("c1").unwrap(), pool: logkeeper_testkit::test_pool("p1") };
    let verifier = world.lock().unwrap().identities();
    let handle = MemoryLog::handle(&world, [1; 32], NodeId(1), scope.cell.clone(), scope.pool.clone(), Arc::new(NoRoots));
    rtdb_log::PoolLog::over(Arc::new(handle), world.lock().unwrap().segment_keys(), verifier, rtdb_log::CellLimits::TEST_DEFAULT, scope)
}

struct EveryShard;

impl rtdb_cell::due_runner::ShardOwnership for EveryShard {
    fn owns(&self, _rank_key: &str, _now: rtdb_store::register::Millis) -> bool { true }
}

struct NoControlProcess;

#[async_trait::async_trait]
impl rtdb_cell::due_runner::RegisterDisposal for NoControlProcess {
    async fn dispose(&self, claimed: &rtdb_cell::due_queue::DueMarker) -> rtdb_value::error::Result<rtdb_cell::due_runner::Disposal> {
        Err(rtdb_value::error::Anomaly::from_code(rtdb_cell::errors::REGISTER_DISPOSAL_UNAVAILABLE,
            format!("No control process answers {} in this harness", claimed.key())))
    }
}

type DueHarness = (
    ControlRecords,
    Arc<FakeHeads>,
    Arc<LifecycleActs>,
    Arc<RecordingPoolWork>,
    Arc<rtdb_cell::due_runner::NodeDueExecutor>,
    Arc<rtdb_cell::due_runner::DueRunner>,
);

fn due_harness() -> DueHarness { due_harness_on(rtdb_cell::registers::Registers::in_memory()) }

fn due_harness_on(registers: rtdb_cell::registers::Registers) -> DueHarness {
    due_harness_with_extension(registers, Some(&rtdb_cell::due_runner::PlacedScopeJobs))
}

fn due_harness_with_extension(
    registers: rtdb_cell::registers::Registers,
    extension: Option<&'static dyn rtdb_cell::due_runner::DueExtension>,
) -> DueHarness {
    let records = registers.control_records();
    let heads = Arc::new(FakeHeads::default());
    let acts = Arc::new(LifecycleActs::new(
        Cell::new("c1"),
        Pool::new("p1"),
        Arc::new(Residency::new(64, 16)),
        records.clone(),
        heads.clone(),
        heads.clone(),
        rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
    ));
    let work = Arc::new(RecordingPoolWork::default());
    let executor = Arc::new(rtdb_cell::due_runner::NodeDueExecutor::new(rtdb_cell::due_runner::NodeDueParts {
        extension,
        cell: Cell::new("c1"),
        pool: Pool::new("p1"),
        acts: acts.clone(),
        registers: registers.clone(),
        log: test_pool_log(),
        work: work.clone(),
        disposal: Arc::new(NoControlProcess),
    }));
    let runner = Arc::new(rtdb_cell::due_runner::DueRunner::new(rtdb_cell::due_runner::DueRunnerParts {
        pool: Pool::new("p1"),
        node: rtdb_store::register::NodeId::new("n1"),
        monotonic: rtdb_effects::system::monotonic(),
        wall: rtdb_effects::system::wall(),
        config: rtdb_cell::due_runner::DueRunnerConfig::default(),
        registers,
        executor: executor.clone(),
        ownership: Arc::new(EveryShard),
    }));
    (records, heads, acts, work, executor, runner)
}

#[tokio::test]
async fn node_due_executor_classifies_heads_and_defers_suspended_rows() {
    use rtdb_cell::due::{DuePurpose, RowDeadlineDue};
    use rtdb_cell::due_runner::{DueExecutor, FireOutcome, HeadFireState};
    use rtdb_cell::standing::{StandingEvent, SuspensionCut, SuspensionId};

    let (_records, heads, _acts, _work, executor, runner) = due_harness();
    let cold_db = Db(Uuid::from_u128(601));
    let hot_db = Db(Uuid::from_u128(602));
    let susp_db = Db(Uuid::from_u128(603));
    let dropped_db = Db(Uuid::from_u128(605));
    let moved_db = Db(Uuid::from_u128(606));
    let split_db = Db(Uuid::from_u128(607));
    let missing_db = Db(Uuid::from_u128(608));

    heads.insert_live(cold_db, 2, 10, 1);
    heads.insert_live(hot_db, 2, 10, 1);
    heads.hot_dbs.lock().insert(hot_db);

    let id = SuspensionId { database_id: susp_db.0, writer_epoch: 1, retry_key: b"s".to_vec() };
    let cut = SuspensionCut { head_position: 10, head_version: 2, time_micros: None, frame_digest: None };
    let suspended = Standing::default()
        .step(StandingEvent::BeginSuspend { identity: id.clone(), cut })
        .and_then(|s| s.step(StandingEvent::CompleteSuspend { identity: id, cut }))
        .unwrap();
    heads.heads.lock().insert(susp_db, (2, 10, 1, suspended));

    heads.heads.lock().insert(dropped_db, (3, 10, 1, Standing::Ended(TerminalDecision::Dropped { end_position: 10 })));
    heads.heads.lock().insert(moved_db, (3, 10, 1, Standing::Ended(TerminalDecision::Moved { to_pool: "p2".into(), end_position: 10 })));
    heads.heads.lock().insert(
        split_db,
        (3, 10, 1, Standing::Ended(TerminalDecision::Split { children: vec![(Uuid::from_u128(1), [1; 32])], end_position: 10, evidence_digest: [2; 32] })),
    );

    assert_eq!(executor.head_state(cold_db).await.unwrap(), HeadFireState::Cold);
    assert_eq!(executor.head_state(hot_db).await.unwrap(), HeadFireState::Hot);
    assert_eq!(executor.head_state(susp_db).await.unwrap(), HeadFireState::Suspended);
    assert_eq!(executor.head_state(dropped_db).await.unwrap(), HeadFireState::EndDropped);
    assert_eq!(executor.head_state(moved_db).await.unwrap(), HeadFireState::EndMoved);
    assert_eq!(executor.head_state(split_db).await.unwrap(), HeadFireState::OtherEnd);
    assert_eq!(executor.head_state(missing_db).await.unwrap(), HeadFireState::OtherEnd);

    // Amendment 7: row deadlines defer while Suspended and supersede on EndMoved / EndDropped.
    let row = RowDeadlineDue { target: rtdb_fold_persisted::row_deadlines::DueTarget::Unsharded, table: TableRef::new("public", "t"), row_key: vec![1], role: "due".into(), at_micros: 100, event_id: Uuid::from_u128(9) };
    assert_eq!(runner.fire_purpose(susp_db, &DuePurpose::RowDeadline(row.clone())).await.unwrap(), FireOutcome::Deferred);
    assert_eq!(runner.fire_purpose(moved_db, &DuePurpose::RowDeadline(row.clone())).await.unwrap(), FireOutcome::Superseded);
    assert_eq!(runner.fire_purpose(dropped_db, &DuePurpose::RowDeadline(row)).await.unwrap(), FireOutcome::Superseded);

}

#[tokio::test]
async fn node_due_executor_runs_pool_purposes_pin_expiry_fork_expiry_and_unbound_cleanup() {
    use rtdb_cell::due::{AppDue, DuePurpose};
    use rtdb_cell::due_runner::FireOutcome;
    use rtdb_cell::records::{ForkSource, RouteClaim};

    let (records, heads, _acts, work, _executor, runner) = due_harness();
    let db = Db(Uuid::from_u128(701));
    let bound_db = Db(Uuid::from_u128(702));
    let unbound_db = Db(Uuid::from_u128(703));
    let fork_db = Db(Uuid::from_u128(704));
    let parent_db = Db(Uuid::from_u128(700));

    heads.insert_live(db, 2, 10, 1);
    heads.insert_live(bound_db, 2, 10, 1);
    heads.insert_live(unbound_db, 2, 10, 1);
    heads.insert_live(fork_db, 2, 10, 1);

    // Pool-level storage and app work dispatch cleanly.
    assert_eq!(runner.fire_purpose(db, &DuePurpose::Erase { due_at_micros: None }).await.unwrap(), FireOutcome::Done);
    assert_eq!(runner.fire_purpose(db, &DuePurpose::Collect { due_at_micros: None }).await.unwrap(), FireOutcome::Done);
    assert_eq!(runner.fire_purpose(db, &DuePurpose::ForkEdge { parent: parent_db.0, at_micros: 0 }).await.unwrap(), FireOutcome::Done);
    let attempt = Uuid::from_u128(77);
    assert_eq!(runner.fire_purpose(db, &DuePurpose::ForkStaging { attempt: attempt.to_string(), at_micros: 0 }).await.unwrap(), FireOutcome::Done);
    assert_eq!(runner.fire_purpose(db, &DuePurpose::App(AppDue { at_micros: 55, opaque: vec![1] })).await.unwrap(), FireOutcome::Done);

    // PinExpiry waits for keeper lower bound > at_micros before collecting without waking.
    *heads.fork_time_lo.lock() = 500;
    assert_eq!(runner.fire_purpose(db, &DuePurpose::PinExpiry { at_micros: 1_000 }).await.unwrap(), FireOutcome::NotYet);
    *heads.fork_time_lo.lock() = 1_500;
    assert_eq!(runner.fire_purpose(db, &DuePurpose::PinExpiry { at_micros: 1_000 }).await.unwrap(), FireOutcome::Done);
    assert!(heads.wakes.lock().is_empty());

    // Fence that leaves head naming the fenced segment triggers failover wake.
    *work.fence_still_named.lock() = true;
    assert_eq!(runner.fire_purpose(db, &DuePurpose::Fence { segment: vec![1], at_micros: 0 }).await.unwrap(), FireOutcome::Done);
    assert_eq!(*heads.wakes.lock(), vec![db]);

    // Unbound cleanup never ends a bound database, and ends an unbound one with DropRecord.
    records.create_named(&Cell::new("c1"), bound_db, &NamedRecord::new("orders")).await.unwrap();
    records.bind_name(&Cell::new("c1"), &Pool::new("p1"), "orders", bound_db, RouteClaim::Claim).await.unwrap();
    assert_eq!(runner.fire_purpose(bound_db, &DuePurpose::Unbound { at_micros: 0 }).await.unwrap(), FireOutcome::Superseded);
    assert!(matches!(heads.heads.lock().get(&bound_db).unwrap().3, Standing::Live { .. }));

    assert_eq!(runner.fire_purpose(unbound_db, &DuePurpose::Unbound { at_micros: 0 }).await.unwrap(), FireOutcome::Done);
    assert!(matches!(heads.heads.lock().get(&unbound_db).unwrap().3, Standing::Ended(TerminalDecision::Dropped { .. })));
    assert!(records.dropped(&Pool::new("p1"), unbound_db).await.unwrap().is_some());

    // Fork expiry waits for keeper time >= at_micros, then ends unattached fork.
    records
        .create_named(
            &Cell::new("c1"),
            fork_db,
            &NamedRecord {
                fork_source: Some(ForkSource { parent: parent_db, cut: TerminalCut { position: 10, time_micros: None } }),
                ..NamedRecord::at_birth(None)
            },
        )
        .await
        .unwrap();
    *heads.fork_time_lo.lock() = 2_000;
    assert_eq!(runner.fire_purpose(fork_db, &DuePurpose::Fork { at_micros: 5_000 }).await.unwrap(), FireOutcome::NotYet);
    *heads.fork_time_lo.lock() = 6_000;
    assert_eq!(runner.fire_purpose(fork_db, &DuePurpose::Fork { at_micros: 5_000 }).await.unwrap(), FireOutcome::Done);
    assert!(matches!(heads.heads.lock().get(&fork_db).unwrap().3, Standing::Ended(TerminalDecision::Dropped { .. })));
}

#[tokio::test]
async fn a_row_deadline_a_shard_armed_is_homes_and_is_resolved_to_its_owner_at_every_fire() {
    use rtdb_cell::due::{DuePurpose, DueTarget, RowDeadlineDue};
    use rtdb_cell::due_runner::FireOutcome;
    use rtdb_format::log_record::shard::ShardId;

    let (_records, heads, _acts, work, _executor, runner) = due_harness();
    let home = Db(Uuid::from_u128(801));
    let shard_two = Db(Uuid::from_u128(802));
    let shard_three = Db(Uuid::from_u128(803));
    let headless = Db(Uuid::from_u128(804));
    heads.insert_live(home, 2, 10, 1);
    let row = |target| RowDeadlineDue {
        target, table: TableRef::new("public", "t"), row_key: vec![1], role: "due".into(), at_micros: 100, event_id: Uuid::from_u128(9),
    };

    // The due is home's: gated by home's head, its slot resolved by home's writer at the fire. Shard 2 holds it first.
    work.holders.lock().insert(home, shard_two);
    let armed_by_two = DuePurpose::RowDeadline(row(DueTarget::Shard(ShardId(2))));
    let _ = runner.fire_purpose(home, &armed_by_two).await;
    assert_eq!(*work.ops.lock(), vec![format!("deadline_holder:{home}")]);

    // A split or a merge moves the row's place to shard 3: the same due, armed by shard 2, resolves again and is
    // carried to the owner now, not to the lane that armed it.
    work.holders.lock().insert(home, shard_three);
    let _ = runner.fire_purpose(home, &armed_by_two).await;
    assert_eq!(*work.ops.lock(), vec![format!("deadline_holder:{home}"); 2]);

    // An event armed before the first split reaches the current owner, too.
    work.ops.lock().clear();
    let _ = runner.fire_purpose(home, &DuePurpose::RowDeadline(row(DueTarget::Unsharded))).await;
    assert_eq!(*work.ops.lock(), vec![format!("deadline_holder:{home}")]);
    work.ops.lock().clear();

    // Headless means dead: a due of a database no head names, a shard's database included, is superseded.
    assert_eq!(runner.fire_purpose(headless, &armed_by_two).await.unwrap(), FireOutcome::Superseded);
    assert_eq!(runner.fire_purpose(shard_two, &armed_by_two).await.unwrap(), FireOutcome::Superseded);
    assert!(work.ops.lock().is_empty());

    // It ends with home.
    heads.heads.lock().insert(home, (3, 10, 1, Standing::Ended(TerminalDecision::Dropped { end_position: 10 })));
    assert_eq!(runner.fire_purpose(home, &armed_by_two).await.unwrap(), FireOutcome::Superseded);
}
