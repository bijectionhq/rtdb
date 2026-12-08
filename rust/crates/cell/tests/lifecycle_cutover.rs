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
    BindSource, BirthPlan, Born, HeadAuthority, LifecycleActs, PreparedFork, SealOp, SealOutcome, WriterSeat,
};
use rtdb_cell::lifecycle::desk::{
    AccessAuthorizer, ActDispatcher, CallerScope, HeadView, LifecycleAct, LifecycleDesk, LifecycleRead,
    LifecycleReadAnswer, LifecycleReadRequest, LifecycleRequest, LifecycleVerb, TerminalReplay,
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
use rtdb_cell::standing::{Standing, TerminalDecision};
use rtdb_format::census::CensusRegister;
use rtdb_format::place::Selector;
use rtdb_history::lineage::{ForkFilter, ForkFilterEntry};
use rtdb_store::directory::registers::terminal::TerminalCut;
use rtdb_store::memory::MemoryStore;
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use rtdb_value::id::TableRef;
use uuid::Uuid;

struct AllowAll;

#[async_trait]
impl AccessAuthorizer for AllowAll {
    async fn admits(&self, _p: &str, _n: &DatabaseName, _v: LifecycleVerb) -> Result<bool> {
        Ok(true)
    }
}

#[derive(Default)]
struct FakeHeads {
    events: Mutex<Vec<String>>,
    heads: Mutex<std::collections::BTreeMap<Db, (u64, u64, u64, Standing)>>,
    births: Mutex<std::collections::BTreeMap<Db, Vec<u8>>>,
    end_on_second_head_view: Mutex<Option<Db>>,
    restores: Mutex<std::collections::BTreeMap<(Db, [u8; 32]), (Option<Db>, RestoreReceipt)>>,
    occupied_children: Mutex<BTreeSet<Db>>,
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
        Box::pin(async { Ok(()) })
    }
}

#[async_trait]
impl HeadAuthority for FakeHeads {
    async fn read_standing(&self, db: Db) -> Result<(u64, u64, Standing)> {
        Ok(self.heads.lock().get(&db).map_or((0, 0, Standing::default()), |(v, l, _, s)| (*v, *l, s.clone())))
    }

    async fn locate(&self, db: Db) -> Result<Option<(u64, Place)>> {
        Ok(self.heads.lock().get(&db).map(|(v, _, _, _)| {
            (*v, Place::Parked { version: logkeeper_contract::HeadVersion(*v), root: bytes::Bytes::new() })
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
            }
            SealOp::End { decision, .. } => {
                entry.0 += 1;
                entry.3 = Standing::Ended(decision);
            }
            SealOp::Restore { target_position, next_standing, retry_digest, kept, .. } => {
                let pred_epoch = entry.2;
                let source_through = entry.1;
                entry.0 += 1;
                entry.1 = target_position;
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
                        mark: RestoreMark { cap: target_position, at: source_through + 1, cap_time_micros: Some(500) },
                        source_through,
                        source_root: [7; 32],
                        proof: rtdb_history::lineage::restore::RestoreCutProof::Genesis,
                        marker: rtdb_history::lineage::restore::RestoredCutSeal {
                            frame_digest: [1; 32],
                            sealed: vec![2],
                        },
                    }),
                };
                self.restores.lock().insert((db, retry_digest), (kept, receipt));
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
        Ok(Born { version: 1, lsn: 0, writer_epoch: 1, birth_bytes: bytes })
    }

    async fn prepare_fork(&self, child: Db, fork: PreparedFork) -> Result<Born> {
        self.events.lock().push(format!("prepare:{child}:pos={}:exp={}", fork.cut.position, fork.expires_at));
        self.heads.lock().entry(child).or_insert((1, fork.cut.position, 2, Standing::default()));
        let bytes = format!("fork-birth:{child}").into_bytes();
        self.births.lock().insert(child, bytes.clone());
        Ok(Born { version: 1, lsn: fork.cut.position, writer_epoch: 2, birth_bytes: bytes })
    }

    async fn require_unclaimed(&self, db: Db) -> Result<()> {
        if self.heads.lock().contains_key(&db) {
            return Err(Anomaly::new(AnomalyCategory::Forbidden, rtdb_cell::decide::CLAIMED_ID_TAKEN, "used"));
        }
        Ok(())
    }

    async fn derive(&self, _db: Db, _disposition: Disposition) -> Result<DueSet> {
        Ok(DueSet::empty())
    }

    async fn append_history_window(&self, _db: Db, _window: Duration) -> Result<u64> { Ok(1) }
    async fn edit_census_register(&self, _db: Db, _declaration: CensusRegister) -> Result<()> { Ok(()) }
    async fn bind_source(&self, _db: Db, _bind: BindSource, _seat: WriterSeat) -> Result<u64> { Ok(1) }
    async fn unbind_source(&self, _db: Db, _retry_key: Vec<u8>) -> Result<()> { Ok(()) }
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

    async fn fork_birth(&self, child: Db) -> Result<Option<Vec<u8>>> {
        Ok(self.births.lock().get(&child).cloned())
    }

    async fn fork_time(&self) -> Result<(i64, i64)> { Ok((100, 200)) }
    async fn resolve_restore_time(&self, _db: Db, as_of_micros: i64) -> Result<(u64, TerminalCut)> {
        Ok((1, TerminalCut { position: 1, time_micros: Some(as_of_micros) }))
    }
    async fn verify_quarantine_bound(&self, _db: Db, _evidence: &QuarantineEvidenceRecord, _seal: &[u8]) -> Result<u64> {
        Ok(0)
    }
    async fn install_quarantine_successor(&self, _db: Db, _evidence: &QuarantineEvidenceRecord, _seal: &[u8], _v: u64) -> Result<()> {
        Ok(())
    }
    async fn verify_terminal_children(&self, _db: Db, _evidence: &TerminalSealEvidenceRecord) -> Result<()> {
        Ok(())
    }

    async fn recorded_restore(&self, db: Db, retry_digest: [u8; 32]) -> Result<Option<(Option<Db>, RestoreReceipt)>> {
        Ok(self.restores.lock().get(&(db, retry_digest)).cloned())
    }

    async fn verify_discard_birth(&self, child: Db, _target: &ForkDiscardTarget) -> Result<Option<Vec<u8>>> {
        Ok(self.births.lock().get(&child).cloned())
    }

    async fn retire_unborn(&self, child: Db, _order: ForkDiscard, _expected_feed_key: &[u8]) -> Result<RetireOutcome> {
        if self.occupied_children.lock().contains(&child) {
            return Ok(RetireOutcome::Occupied);
        }
        Ok(RetireOutcome::Unborn(b"fence".to_vec()))
    }
    async fn await_quiet(&self, _db: Db) -> Result<()> { Ok(()) }
    async fn moved_standing(&self, _db: Db, _from_pool: &Pool) -> Result<Standing> { Ok(Standing::default()) }
    async fn run_hygiene(&self, _db: Db) -> Result<()> { Ok(()) }
    async fn roll(&self, _db: Db) -> Result<Rolled> { Ok(Rolled::Kept) }
    async fn release(&self, _db: Db) {}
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
    let records = ControlRecords::new(Arc::new(MemoryStore::default()));
    let heads = Arc::new(FakeHeads::default());
    let residency = Arc::new(Residency::new(64, 16));
    let acts = Arc::new(LifecycleActs::new(
        Cell::new("c1"),
        Pool::new("p1"),
        residency,
        records.clone(),
        heads.clone(),
        heads.clone(),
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
        parent: DatabaseName::parse("orders").unwrap(),
        parent_db: parent,
        child,
        pool: Pool::new("p1"),
        cut: TerminalCut { position: 12, time_micros: None },
        evidence: b"seal".to_vec(),
        filter: Some(filter.clone()),
        feed_key: b"feed-101".to_vec(),
        history_window: None,
        expires_at: 9_000,
    };
    assert_eq!(desk.admit(&caller, &fork_key, 1_000, bad_prepare).await.unwrap_err().code, "rtdb.multi/fork-evidence");
    assert!(dispatcher.dispatches.lock().is_empty());

    // Valid filtered prepare succeeds, creates NamedRecord, and leaves pool name unbound.
    let prepare = LifecycleRequest::PrepareFork {
        parent: DatabaseName::parse("orders").unwrap(),
        parent_db: parent,
        child,
        pool: Pool::new("p1"),
        cut: TerminalCut { position: 12, time_micros: Some(500) },
        evidence: b"seal".to_vec(),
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
        name: DatabaseName::parse("orders-fork").unwrap(),
        pool: Pool::new("p1"),
        reservation_receipt: fork_key.clone(),
        principals: BTreeSet::from(["alice".to_string()]),
    };
    assert_eq!(desk.admit(&bob, &attach_bob_key, 1_010, attach_req.clone()).await.unwrap_err().code, "rtdb.auth/access-denied");

    // Attach from owning principal binds pool name, claims route, and transitions ForkDisposition to Attached.
    let attach_key = ReceiptKey { issued_at_millis: 1_020, principal: "alice".into(), key: "att-1".into() };
    let attached = desk.admit(&caller, &attach_key, 1_020, attach_req.clone()).await.unwrap();
    assert!(matches!(attached, LifecycleOutcome::Created { database, writer_epoch: 2, .. } if database == child));
    assert_eq!(records.name(&Pool::new("p1"), "orders-fork").await.unwrap().unwrap().value.serving(), Some(child));
    assert_eq!(records.read_route(&Cell::new("c1"), "orders-fork").await.unwrap().unwrap().value.claimant, Some(child));
    assert!(matches!(
        records.fork_disposition(&Pool::new("p1"), child).await.unwrap().unwrap().value,
        ForkDisposition::Attached { writer_epoch: 2, .. }
    ));

    // A second attach under a new receipt key with the same binding reads ForkBirth without re-dispatching Attach.
    let count_before = dispatcher.dispatches.lock().len();
    let attach_key_2 = ReceiptKey { issued_at_millis: 1_030, principal: "alice".into(), key: "att-2".into() };
    let reattached = desk.admit(&caller, &attach_key_2, 1_030, attach_req).await.unwrap();
    assert_eq!(reattached, attached);
    assert_eq!(dispatcher.dispatches.lock().len(), count_before);

    // Attaching with a different name/binding conflicts.
    let attach_key_3 = ReceiptKey { issued_at_millis: 1_040, principal: "alice".into(), key: "att-3".into() };
    let conflict_attach = LifecycleRequest::Attach {
        child,
        name: DatabaseName::parse("other-name").unwrap(),
        pool: Pool::new("p1"),
        reservation_receipt: fork_key,
        principals: BTreeSet::from(["alice".to_string()]),
    };
    assert_eq!(desk.admit(&caller, &attach_key_3, 1_040, conflict_attach).await.unwrap_err().code, "rtdb.multi/retry-conflict");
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
        parent: DatabaseName::parse("led").unwrap(),
        parent_db: ledger,
        child: Db(Uuid::from_u128(201)),
        pool: Pool::new("p1"),
        cut: TerminalCut { position: 1, time_micros: Some(10) },
        evidence: b"seal".to_vec(),
        filter: None,
        feed_key: Vec::new(),
        history_window: None,
        expires_at: 9_000,
    };
    assert_eq!(desk.admit(&caller, &key, 2_000, req).await.unwrap_err().code, rtdb_cell::records::LEDGER_CLASS);

    // If a child ends between bind and re-check in attach, attach unbinds its name and refuses.
    let child = Db(Uuid::from_u128(202));
    heads.insert_live(child, 1, 5, 1);
    *heads.end_on_second_head_view.lock() = Some(child);
    let err = acts.attach(child, &DatabaseName::parse("ephemeral").unwrap()).await.unwrap_err();
    assert_eq!(err.code, "rtdb.multi/lifecycle-conflict");
    assert_eq!(records.name(&Pool::new("p1"), "ephemeral").await.unwrap().unwrap().value.serving(), None);
}

#[tokio::test]
async fn split_terminal_seals_ordered_children_and_replay_terminal_reads_standing_decisions() {
    let (_, heads, _, _, desk) = harness();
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
    assert_eq!(err.code, "rtdb.multi/seal-terminal");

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
    let err = desk
        .admit(
            &caller,
            &ret_key,
            3_005,
            LifecycleRequest::SealTerminal { name: DatabaseName::parse("orders").unwrap(), pool: Pool::new("p1"), db: parent, evidence: over_retained },
        )
        .await
        .unwrap_err();
    assert_eq!(err.code, "rtdb.multi/terminal-retention");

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
    assert_eq!(err.code, rtdb_value::error::WRITER_QUARANTINED);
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
    assert_eq!(cut.mark.cap, 8);
    assert_eq!(cut.source_through, 15);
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
    assert_eq!(err.code, rtdb_value::error::SUSPENDED);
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
            parent: DatabaseName::parse("orders").unwrap(),
            parent_db: parent,
            child,
            pool: Pool::new("p1"),
            cut,
            evidence: b"seal".to_vec(),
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
    assert_eq!(err.code, "rtdb.multi/fork-disposition");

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
    assert_eq!(err.code, "rtdb.multi/fork-disposition");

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
