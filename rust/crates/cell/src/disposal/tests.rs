use std::{collections::BTreeSet, sync::Arc};

use rtdb_erase_ledger::masking_mark::MaskingMarkRegisters;
use rtdb_cell_records::records::{ForkDisposition, ForkPublication, LossRecord, LossStage, NamedRecord, ParkedSeal, QuarantineRecord, QuarantineStatus, SurvivingCut};
use rtdb_log::terminal_register::TerminalRegisters;
use rtdb_store::register::RegisterStore;
use crate::test_support::{cell_logs::CellLogs, hosted_cell::HostedCell};
use rtdb_lineage::lineage;
use rtdb_value::coord::DatabaseId;
use rtdb_writer::{DatabaseOpener, WriterHandle};
use uuid::Uuid;

use super::*;
use rtdb_cell_records::records::NameRecord;
use rtdb_cell_due::due_queue::DueMarker;

#[test]
fn reaching_the_imported_parents_version_does_not_make_a_written_fork_empty() {
    use disposal_step::unwritten_fork;

    assert!(unwritten_fork(8, 8, 8));
    assert!(!unwritten_fork(8, 108, 108));
    assert!(!unwritten_fork(8, 8, 108));
    assert!(!unwritten_fork(8, 9, 8));
}

#[tokio::test]
async fn only_a_fork_still_at_its_birth_cut_without_a_root_can_skip_coverage() {
    use lineage::{Birth, BornOn};
    let [parent, child, loss] = [1, 2, 3].map(Uuid::from_u128);
    let store = rtdb_unit_store::memory::units();
    assert_eq!(unwritten_cut(&store, Db(child), 8, 8).await.unwrap(), None);
    lineage::record_loss(&store, parent, loss, 8, None, BornOn::default()).await.unwrap();
    assert_eq!(unwritten_cut(&store, Db(loss), 8, 8).await.unwrap(), None);
    lineage::record_child(&store, parent, child, Birth::Fork { at: 8, as_of: None }, None, BornOn::default()).await.unwrap();
    assert_eq!(unwritten_cut(&store, Db(child), 8, 8).await.unwrap(), Some(8));
    assert_eq!(unwritten_cut(&store, Db(child), 8, 108).await.unwrap(), None);
    rtdb_reclaim_ledger::collection::CollectionRecords::new(&store)
        .write_root_register(child, 1, [(8, [9; 32])], None).await.unwrap();
    assert_eq!(unwritten_cut(&store, Db(child), 8, 8).await.unwrap(), None);
}

struct TestDatabases {
    opener: DatabaseOpener,
    collection: Arc<crate::erasure_bridge::DomainCollection>,
    jobs: Arc<rtdb_maintenance::jobs::DomainJobs>,
}

impl TestDatabases {
    fn of(cell: &HostedCell) -> Self {
        Self { opener: cell.storage().clone(), collection: Arc::clone(cell.collection()), jobs: Arc::clone(cell.logs().jobs()) }
    }
}

#[async_trait::async_trait]
impl WriterDatabases for TestDatabases {
    async fn writer_database(&self, db: DatabaseId) -> Result<WriterHandle> { self.opener.writer_database(db.uuid()).await }
    async fn reader_database(&self, db: DatabaseId) -> Result<WriterHandle> { self.opener.reader_database(db.uuid()).await }
    fn opener(&self) -> &DatabaseOpener { &self.opener }
    fn collection(&self) -> &crate::erasure_bridge::DomainCollection { &self.collection }
    fn jobs(&self) -> &Arc<rtdb_maintenance::jobs::DomainJobs> { &self.jobs }
    fn membership(&self) -> Option<Arc<rtdb_cell_membership::membership::Membership>> { None }
}

/// Heads read from one pool's log, as the keepers hold them.
struct LogHeads(PoolLog);

#[async_trait::async_trait]
impl DatabaseHeads for LogHeads {
    async fn head(&self, _pool: &Pool, db: Db) -> Result<Option<ObservedHead>> {
        match self.0.database(db.0).head().await {
            Ok(head) => Ok(Some(ObservedHead::Head { head, drop: None })),
            Err(logkeeper_contract::Refusal::RetiredUnborn { receipt }) => Ok(Some(ObservedHead::RetiredUnborn(*receipt))),
            Err(logkeeper_contract::Refusal::NotFound) => Ok(None),
            Err(error) => Err(log_error(error)),
        }
    }
}

struct FinalHead(Versioned<Head>);

#[async_trait::async_trait]
impl DatabaseHeads for FinalHead {
    async fn head(&self, _pool: &Pool, _db: Db) -> Result<Option<ObservedHead>> { Ok(Some(ObservedHead::Head { head: self.0.clone(), drop: None })) }
}

#[tokio::test]
async fn register_disposal_collects_only_unselected_terminal_evidence() {
    use rtdb_cell_records::records::{ControlFamily, TerminalSealEvidenceRecord};
    use rtdb_log::terminal_register::{ScopedTerminalRecord, TerminalDecision, TerminalRecord, TerminalRegisters, cas_at};
    use rtdb_value::coord::TerminalCut;

    let registers = DueStore::in_memory();
    let records = registers.control_records();
    let cell = Cell::new("c");
    let pool = Pool::new("p");
    let node = NodeId::new("n");
    let db = Db(Uuid::from_u128(1));
    let neighbour = Db(Uuid::from_u128(2));
    let successor = Db(Uuid::from_u128(3));
    let cut = TerminalCut { position: 5, time_micros: None };
    let decision = TerminalDecision::successor(successor, cut, [4; 32]);
    let evidence = TerminalSealEvidenceRecord {
        database: db, successor: successor.0, cut_version: rtdb_value::coord::Version(cut.position), cut_time_micros: cut.time_micros,
        capture_digest: [4; 32], sealed_batch: None, split_children: Vec::new(), split_source: None,
        retain_for: 0, retain_until_micros: None,
    };
    let selected = REGISTER_DISPOSAL_PAGE_SIZE as u64 + 2;
    for predecessor in 1..=selected {
        let key = records.terminal_evidence_key(&cell, db, predecessor).unwrap();
        records.terminal_evidence().create(&key, &evidence).await.unwrap();
    }
    let neighbour_key = records.terminal_evidence_key(&cell, neighbour, 1).unwrap();
    records.terminal_evidence().create(&neighbour_key, &TerminalSealEvidenceRecord { database: neighbour, ..evidence.clone() }).await.unwrap();
    let head = FinalHead(test_head(&pool, selected + 1, Head::End {
        end: logkeeper_contract::Lsn(cut.position), root: None, chain: [0; 32], basis: logkeeper_contract::RootBasis::Empty,
        cause: EndCause::Terminal { last: None, held: None, memo: decision.memo().unwrap().encode().into_bytes() },
        last_masking: logkeeper_contract::Lsn(0),
    }));
    let terminal_key = TerminalRegisters::terminal_key(&cell, db).unwrap();
    let fixture = ScopedTerminalRecord {
        pool: pool.clone(), name: "orders".into(), record: TerminalRecord::Dropped(decision), retain_until: None,
    };
    assert!(matches!(cas_at(registers.directory().shared().objects(), rtdb_store::register::Expected::at(&terminal_key, None).unwrap(), &fixture, 6).await.unwrap(), rtdb_store::register::CasOutcome::Applied(_)));
    let marker = DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db);
    registers.timers().arm(&marker, "node").await.unwrap();
    let claim = claimed(&registers, &marker, &node).await;
    let requester = DisposalRequester { pool: &pool, node: &node };
    let prefix = ControlFamily::TerminalSealEvidence.prefix(cell.as_str(), &[&db.to_string()]).unwrap();
    let key = claim.marker.key();
    for _ in 0..2 {
        RegisterDisposer(&registers).fire_register_disposal(&cell, &requester, &EveryOwner, &head, 0, &key).await.unwrap();
        let remaining = records.terminal_evidence().list_all(&prefix).await.unwrap();
        assert_eq!(remaining, vec![records.terminal_evidence_key(&cell, db, selected).unwrap().into_string()]);
        assert_eq!(records.read_terminal_evidence(&cell, db, selected + 1).await.unwrap(), evidence);
        assert!(records.terminal_evidence().read(&neighbour_key).await.unwrap().is_some());
    }
}

async fn keys(store: &RegisterStore) -> BTreeSet<String> {
    store.list_all("").await.unwrap().into_iter().collect()
}

/// The attempt that armed the unbound timer can still write the birth root, after the disposal swept it.
#[tokio::test]
async fn a_disposal_that_clears_an_unbound_timer_arms_the_late_birth_timer_first() {
    let scope = CellLogs::scope();
    let (cell, pool) = (Cell::new(scope.cell.as_str()), Pool::new(scope.pool.name.as_str()));
    let registers = DueStore::new(RegisterStore::in_memory().space().clone());
    let cell_fixture = HostedCell::reclaiming_in(Arc::new(|| Timestamp(0)), registers.directory().shared().clone());
    let logs = cell_fixture.logs();
    let log = PoolLog::new(Arc::new(logs.handle(1)), logs.verifier(), rtdb_log::CellLimits::TEST_DEFAULT, scope)
        .with_own_keepers(logs.own_keepers());
    let runner = DisposalRunner::new(rtdb_effects::system::wall(), cell, pool.clone(), registers.clone(), log, Arc::new(TestDatabases::of(&cell_fixture)));
    let timers = registers.timers();
    for (id, attempted) in [(1, true), (2, false)] {
        let db = Db(Uuid::from_u128(id));
        cell_fixture.create(db.0).await;
        if attempted {
            timers.arm_named(&DueMarker::of_db(pool.clone(), 50, DueKind::Unbound, db), "node", Some("50000")).await.unwrap();
        }
        let drop = rtdb_cell_records::records::DropRecord { admitted_at_micros: None, unreadable_by_micros: 10, counters: Default::default(), origin: Default::default(), holds: rtdb_cell_records::records::DropHolds::Unbound };
        registers.control_records().record_drop(&pool, db, &drop).await.unwrap();
        logs.set_time(rtdb_cell_due::due_runner::drop_deadline_retained_through(&drop) + 60_000_000);
        let ended = logs.end(db.0).await.unwrap();
        // A repeat finds no unbound timer and arms nothing more.
        for _ in 0..2 { runner.dispose_until(ended).await.unwrap(); }
        let left = timers.markers_of(&pool, &db.to_string()).await.unwrap();
        assert!(left.iter().all(|marker| marker.kind != DueKind::Unbound));
        assert_eq!(left.iter().filter(|marker| marker.kind == DueKind::LateBirth).count(), usize::from(attempted));
    }
}

#[tokio::test]
async fn disposal_drains_each_database_register_after_the_last_reader_releases() {
    let scope = CellLogs::scope();
    let cell = Cell::new(scope.cell.as_str());
    let pool = Pool::new(scope.pool.name.as_str());
    let former = Pool::new("former");
    let store = RegisterStore::in_memory();
    let registers = DueStore::new(store.space().clone());
    let shared = registers.directory().shared();
    let cell_fixture = HostedCell::reclaiming_in(Arc::new(|| Timestamp(0)), shared.clone());
    let objects = shared.objects();
    let fixture_logs = cell_fixture.logs();
    let log = PoolLog::new(Arc::new(fixture_logs.handle(1)), fixture_logs.verifier(), rtdb_log::CellLimits::TEST_DEFAULT, scope)
        .with_own_keepers(fixture_logs.own_keepers());
    let storage = cell_fixture.storage().clone();
    let domain = storage.domain_name().to_owned();
    let db = Db(Uuid::from_u128(1));
    let child = Uuid::from_u128(2);
    let neighbour = Db(Uuid::from_u128(3));
    let name = "orders";
    let current_route = registers.control_records().route_key(&cell, db).unwrap().into_string();
    let route_name = registers.control_records().route_name_key(&cell, name).unwrap().into_string();
    let former_name = registers.control_records().name_key(&former, name).unwrap().into_string();
    let local_name = registers.control_records().name_key(&pool, name).unwrap().into_string();
    let quarantine = QuarantineRecord { genesis: vec![1], held: None, sent: vec![2], status: QuarantineStatus::Pending };

    cell_fixture.create(db.0).await;
    lineage::open_birth_edge(storage.store().as_ref(), db.0, child, 0, Uuid::from_u128(1), i64::MAX, None).await.unwrap();
    registers.control_records().claim_route(&cell, name, &pool, db, true).await.unwrap();
    let named_key = registers.control_records().named_key(&cell, db).unwrap().into_string();
    registers.control_records().create_named(&cell, db, &NamedRecord::new(name, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
    registers.control_records().record_loss_cut(&cell, db, LossRecord {
        successor: Db(child), surviving: Some(SurvivingCut { position: 0, time_micros: None }), stage: LossStage::Decided,
    }).await.unwrap();
    MaskingMarkRegisters::new(shared.objects()).open_masking_mark(&domain, db).await.unwrap();
    MaskingMarkRegisters::new(shared.objects()).advance_masking_mark(&domain, db, 1, None, 1).await.unwrap();
    let parked_seal_key = registers.control_records().parked_seal_key(&cell, db).unwrap().into_string();
    registers.control_records().keep_parked_seal(&cell, db, &ParkedSeal::Exact { writer_epoch: 1, sealed: vec![1] }).await.unwrap();
    registers.control_records().record_quarantine(&cell, db, &quarantine).await.unwrap();
    registers.control_records().record_quarantine(&cell, neighbour, &quarantine).await.unwrap();
    for key in [
        TerminalRegisters::terminal_seal_key(&cell, db).unwrap(),
        TerminalRegisters::terminal_key(&cell, db).unwrap(),
    ] {
        objects.create(&key, vec![1_u8]).await.unwrap();
    }
    for location in [&former, &pool] {
        let report = (rtdb_writer::due::ReportPosition::cover(1), rtdb_writer::due::DueSet::empty());
        registers.control_records().apply_due_report(&cell, location, db, report.0, report.1).await.unwrap();
        registers.control_records().index_name(&cell, db, location, name).await.unwrap();
        registers.control_records().put_name(location, name, None, &NameRecord::bound(db)).await.unwrap();
        let binding = ForkPublication {
            name: Some(name.into()),
            audience: rtdb_domain::tenant::TenantSelectors::provision(rtdb_domain::tenant::TenantSelector::Local {
                realm: rtdb_domain::names::CellName::try_from(cell.to_string()).unwrap(), subject: "user".into(),
                incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]),
            }, None).unwrap(),
            ceilings: Default::default(),
            owner: rtdb_cell_records::standing::ReceiptKey { issued_at_millis: 1, principal: "user".into(), key: "fork".into() },
            placement: pool.clone(),
            birth_bytes: Vec::new(),
            export: None,
        };
        let records = registers.control_records();
        records.put_fork_disposition(location, db, None, &ForkDisposition::Claimed { binding: binding.clone() }).await.unwrap();
        let claimed = records.fork_disposition(location, db).await.unwrap().unwrap();
        records.put_fork_disposition(location, db, Some(&claimed), &ForkDisposition::Attaching { binding: binding.clone() }).await.unwrap();
        let claimed = records.fork_disposition(location, db).await.unwrap().unwrap();
        records.put_fork_disposition(location, db, Some(&claimed), &ForkDisposition::Attached {
            binding, pool: (*location).clone(), writer_epoch: 1,
        }).await.unwrap().applied().unwrap();
        let marker = DueMarker::of_db(location.clone(), 50, DueKind::Unbound, db);
        registers.timers().arm(&marker, "node").await.unwrap();
    }
    let old_name = registers.control_records().name(&former, name).await.unwrap().unwrap();
    registers.control_records().put_name(&former, name, Some(&old_name), &NameRecord::Moved { db, pool: pool.clone() }).await.unwrap();

    let drop = rtdb_cell_records::records::DropRecord { admitted_at_micros: None, unreadable_by_micros: 10, counters: Default::default(), origin: Default::default(), holds: rtdb_cell_records::records::DropHolds::Unbound };
    let drop_key = registers.control_records().drop_key(&pool, db).unwrap().into_string();
    registers.control_records().record_drop(&pool, db, &drop).await.unwrap();
    fixture_logs.set_time(rtdb_cell_due::due_runner::drop_deadline_retained_through(&drop) + 60_000_000);
    let ended = fixture_logs.end(db.0).await.unwrap();
    let runner = DisposalRunner::new(rtdb_effects::system::wall(), cell.clone(), pool.clone(), registers.clone(), log.clone(), Arc::new(TestDatabases::of(&cell_fixture)));
    assert!(runner.dispose_until(ended).await.unwrap().is_some());
    let mut before = keys(&store).await;
    assert!(before.contains(&current_route));
    let retire = DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db);
    assert!(!registers.timers().armed(&retire).await.unwrap());
    assert_eq!(before, keys(&store).await);

    lineage::withdraw_edge(storage.store().as_ref(), db.0, child).await.unwrap();
    assert_eq!(runner.dispose_until(ended).await.unwrap(), None);
    before.extend(keys(&store).await);
    let restarted = DueStore::new(store.space().clone());
    let node = rtdb_store::register::NodeId::new("n");
    let claim = claimed(&restarted, &retire, &node).await;
    let requester = DisposalRequester { pool: &pool, node: &node };
    RegisterDisposer(&restarted).fire_register_disposal(&cell, &requester, &EveryOwner, &LogHeads(log.clone()), 0, &claim.marker.key()).await.unwrap();
    restarted.timers().settle(&claim, 0).await.unwrap();
    let after = keys(&store).await;
    assert!(registers.control_records().quarantine(&cell, neighbour).await.unwrap().is_some());
    assert!(matches!(log.database(db.0).head().await.unwrap().value, Head::End { .. }));
    assert!(before.contains(&former_name) && !after.contains(&former_name));
    assert!(before.contains(&local_name) && !after.contains(&local_name));
    assert!(before.contains(&current_route) && !after.contains(&current_route));
    assert!(before.contains(&drop_key) && !after.contains(&drop_key));
    assert!(before.contains(&parked_seal_key) && !after.contains(&parked_seal_key));
    assert!(before.contains(&named_key) && !after.contains(&named_key));

    let db_str = db.to_string();
    let has_family = |set: &BTreeSet<String>, family: rtdb_cell_records::records::ControlFamily, needle: &str| {
        let marker = format!("/rtdb-cell/{}/", family.declaration().family());
        set.iter().any(|key| key.contains(&marker) && key.contains(needle))
    };
    for family in rtdb_cell_records::records::ControlFamily::ALL {
        match family {
            rtdb_cell_records::records::ControlFamily::Route => {
                assert!(before.contains(&current_route) && !after.contains(&current_route));
            }
            rtdb_cell_records::records::ControlFamily::RouteName => {
                assert!(before.contains(&route_name) && after.contains(&route_name));
                assert!(registers.control_records().read_named_route(&cell, name).await.unwrap().is_none());
            }
            rtdb_cell_records::records::ControlFamily::Name => {
                assert!(before.contains(&former_name) && !after.contains(&former_name));
                assert!(before.contains(&local_name) && !after.contains(&local_name));
            }
            rtdb_cell_records::records::ControlFamily::LifecycleRetry => {}
            rtdb_cell_records::records::ControlFamily::NameBinding
            | rtdb_cell_records::records::ControlFamily::DeclaredLoss
            | rtdb_cell_records::records::ControlFamily::DropEvidence
            | rtdb_cell_records::records::ControlFamily::ParkedSeal
            | rtdb_cell_records::records::ControlFamily::NameIndex
            | rtdb_cell_records::records::ControlFamily::Quarantine => {
                assert!(has_family(&before, family, &db_str), "fixture did not produce {family:?}");
                assert!(!has_family(&after, family, &db_str), "disposal left {family:?}");
            }
            rtdb_cell_records::records::ControlFamily::EndedDatabase => {
                assert!(!has_family(&before, family, &db_str) && has_family(&after, family, &db_str), "disposal kept no record of the end");
            }
            // The end of the attach stands until the recovery of the attaches forgets it.
            rtdb_cell_records::records::ControlFamily::ForkDisposition => {
                assert!(has_family(&before, family, &db_str), "fixture did not produce {family:?}");
                let records = registers.control_records();
                for location in [&former, &pool] {
                    assert!(matches!(records.fork_disposition(location, db).await.unwrap().unwrap().value, ForkDisposition::Ended { .. }));
                    for now in [0, rtdb_cell_records::records::ENDED_ATTACH_KEPT_MILLIS] {
                        records.forget_ended_attach(&cell, location, db, now).await.unwrap();
                    }
                }
                assert!(!has_family(&keys(&store).await, family, &db_str), "the recovery left {family:?}");
            }
            rtdb_cell_records::records::ControlFamily::DueReport => {
                assert!(has_family(&before, family, &db_str), "fixture did not produce {family:?}");
                assert!(!has_family(&after, family, &db_str), "disposal left {family:?}");
                for location in [&former, &pool] {
                    let late = registers.control_records().apply_due_report(
                        &cell, location, db, rtdb_writer::due::ReportPosition::cover(9), rtdb_writer::due::DueSet::empty(),
                    ).await.unwrap();
                    assert!(matches!(late, rtdb_cell_records::records::ApplyReportOutcome::Ignored));
                }
                assert!(!has_family(&keys(&store).await, family, &db_str), "a late report brought {family:?} back");
            }
            rtdb_cell_records::records::ControlFamily::DueTimeIndex => {
                assert!(has_family(&before, family, &db_str), "fixture did not produce {family:?}");
                assert!(!has_family(&after, family, &db_str), "disposal left {family:?}");
            }
            rtdb_cell_records::records::ControlFamily::DueItemState => {
                assert!(has_family(&before, family, &db_str), "fixture did not produce {family:?}");
                assert!(!has_family(&after, family, &db_str), "disposal left {family:?}");
            }
            rtdb_cell_records::records::ControlFamily::TerminalSealEvidence
            | rtdb_cell_records::records::ControlFamily::RouteJournal
            | rtdb_cell_records::records::ControlFamily::RouteJournalBounds
            | rtdb_cell_records::records::ControlFamily::RoutePoolReference
            | rtdb_cell_records::records::ControlFamily::RoutePoolClosure
            | rtdb_cell_records::records::ControlFamily::RoutePoolDrain
            | rtdb_cell_records::records::ControlFamily::PoolSegmentHold
            | rtdb_cell_records::records::ControlFamily::DestroyedKeeperStore
            | rtdb_cell_records::records::ControlFamily::PoolKekOrder
            | rtdb_cell_records::records::ControlFamily::UnbornBirth
            | rtdb_cell_records::records::ControlFamily::PoolClass
            | rtdb_cell_records::records::ControlFamily::PoolClassBalance
            | rtdb_cell_records::records::ControlFamily::GenesisDatabase
            | rtdb_cell_records::records::ControlFamily::QuarantineEvidence
            | rtdb_cell_records::records::ControlFamily::Member
            | rtdb_cell_records::records::ControlFamily::ControlMembers
            | rtdb_cell_records::records::ControlFamily::MembershipHistory(_)
            | rtdb_cell_records::records::ControlFamily::MembershipSummary
            | rtdb_cell_records::records::ControlFamily::DueBuckets
            | rtdb_cell_records::records::ControlFamily::FiredRowDues
            | rtdb_cell_records::records::ControlFamily::Receipt
            | rtdb_cell_records::records::ControlFamily::ReceiptWatermark
            | rtdb_cell_records::records::ControlFamily::ReceiptSweep
            | rtdb_cell_records::records::ControlFamily::CensusFence
            | rtdb_cell_records::records::ControlFamily::GrantRoots
            | rtdb_cell_records::records::ControlFamily::FounderAuthority
            | rtdb_cell_records::records::ControlFamily::FounderTrust
            | rtdb_cell_records::records::ControlFamily::ReservationLimits
            | rtdb_cell_records::records::ControlFamily::TerminalPrincipalRevocation
            | rtdb_cell_records::records::ControlFamily::PrincipalReceiptBirth
            | rtdb_cell_records::records::ControlFamily::PrincipalReceiptBirthFloor
            | rtdb_cell_records::records::ControlFamily::AuthorityCut
            | rtdb_cell_records::records::ControlFamily::FenceEnrollment
            | rtdb_cell_records::records::ControlFamily::FenceLineage
            | rtdb_cell_records::records::ControlFamily::FenceInstallation
            | rtdb_cell_records::records::ControlFamily::FenceRebuild
            | rtdb_cell_records::records::ControlFamily::RegionImport
            | rtdb_cell_records::records::ControlFamily::StoreAdmission
            | rtdb_cell_records::records::ControlFamily::PoolClockStatement
            | rtdb_cell_records::records::ControlFamily::ServedLog
            | rtdb_cell_records::records::ControlFamily::ServedExit
            | rtdb_cell_records::records::ControlFamily::ServedLogGivenUp
            | rtdb_cell_records::records::ControlFamily::PoolSigner => {}
        }
    }
    for (prefix, stays) in [("terminal/", false), ("terminal-seal/", false), ("masking-mark/", true)] {
        let holds = |set: &BTreeSet<String>| set.iter().any(|key| key.starts_with(prefix) && key.contains(&db_str));
        assert!(holds(&before), "fixture did not produce {prefix}");
        assert_eq!(holds(&after), stays, "{prefix}");
    }
}

mod drop_record_tests {
    use std::sync::Arc;
    use std::time::Duration;

    use logkeeper_contract::{BoxFuture, Clock, NoRoots, ReadResult, Refusal, Scope, Witnessed as KeeperWitnessed};
    use rtdb_log::{CellLimits, DatabaseLog, KeeperTime, memory::KeeperCell};
    use rtdb_store::register::{Db, Pool, RegisterStore};

    use crate::disposal::{DISPOSAL_RETRY_MS, collect_drop_record};
    use rtdb_cell_records::timing::RETRY_FOR;
    use rtdb_cell_records::records::DropRecord;
    use rtdb_cell_due::due_queue::DueKind;
    use rtdb_cell_due::due_store::DueStore;

    struct UnreachableClock;

    impl Clock for UnreachableClock {
        fn witness<'a>(&'a self, _scope: &'a Scope) -> BoxFuture<'a, ReadResult<KeeperWitnessed>> {
            Box::pin(async { Err(Refusal::Unreachable) })
        }
    }

    #[tokio::test]
    async fn a_drop_record_waits_for_the_witnessed_deadline_plus_the_retry_window() {
        let registers = DueStore::in_memory();
        let pool = Pool::new("p");
        let db = Db(uuid::Uuid::from_u128(1));
        let record = DropRecord { admitted_at_micros: None, unreadable_by_micros: 10_000, counters: Default::default(), origin: Default::default(), holds: rtdb_cell_records::records::DropHolds::Unbound };
        let drops = registers.control_records();
        drops.record_drop(&pool, db, &record).await.unwrap();

        let keepers = KeeperCell::new(Duration::from_millis(100), Arc::new(logkeeper_testkit::MemorySegmentKeys::new())).unwrap();
        let handle = Arc::new(keepers.handle(1, Arc::new(NoRoots)));
        let log = DatabaseLog::open(handle, keepers.verifier(), CellLimits::TEST_DEFAULT, &keepers.scope(), db.0);
        let keeper_time = KeeperTime::new(&log);
        let mut unreachable_log = log;
        unreachable_log.set_fixture_clock(Arc::new(UnreachableClock));
        let unavailable = KeeperTime::new(&unreachable_log);

        let retain_through = record.unreadable_by_micros + i64::try_from(RETRY_FOR.as_micros()).unwrap();
        let next = retain_through / 1_000 + 1;
        assert_eq!(collect_drop_record(&registers, &pool, db, next - 1, &unavailable).await.unwrap(), Some(next));
        assert!(collect_drop_record(&registers, &pool, db, next, &unavailable).await.is_err());
        keepers.set_time(retain_through);
        assert_eq!(collect_drop_record(&registers, &pool, db, next, &keeper_time).await.unwrap(),
            Some(next + DISPOSAL_RETRY_MS));
        assert_eq!(drops.dropped(&pool, db).await.unwrap(), Some(record));
        let retire = rtdb_cell_due::due_queue::DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db);
        assert!(!registers.timers().armed(&retire).await.unwrap());

        keepers.set_time(retain_through + 1);
        assert_eq!(collect_drop_record(&registers, &pool, db, next, &keeper_time).await.unwrap(), None);
        assert_eq!(drops.dropped(&pool, db).await.unwrap(), None);
        assert!(registers.timers().armed(&retire).await.unwrap());
        assert_eq!(collect_drop_record(&registers, &pool, db, next, &unavailable).await.unwrap(), None);
    }

    #[tokio::test]
    async fn an_expiry_marker_matches_the_collection_deadline_and_rebuilds_from_the_durable_shard_index() {
        let space = RegisterStore::in_memory().space().clone();
        let registers = DueStore::new(space.clone());
        let pool = Pool::new("p");
        let other_pool = Pool::new("other");
        let db = Db(uuid::Uuid::from_u128(1));
        let record = DropRecord { admitted_at_micros: None, unreadable_by_micros: 10_000, counters: Default::default(), origin: Default::default(), holds: rtdb_cell_records::records::DropHolds::Unbound };
        registers.control_records().record_drop(&pool, db, &record).await.unwrap();
        let expiry = rtdb_cell_due::due_queue::DueMarker::of_db(pool.clone(), rtdb_cell_due::due_runner::drop_expiry_at(&record), DueKind::Dispose, db);
        registers.timers().arm(&expiry, "node").await.unwrap();

        let keepers = KeeperCell::new(Duration::from_millis(100), Arc::new(logkeeper_testkit::MemorySegmentKeys::new())).unwrap();
        let handle = Arc::new(keepers.handle(1, Arc::new(NoRoots)));
        let mut unreachable_log = DatabaseLog::open(handle, keepers.verifier(), CellLimits::TEST_DEFAULT, &keepers.scope(), db.0);
        unreachable_log.set_fixture_clock(Arc::new(UnreachableClock));
        let unavailable = KeeperTime::new(&unreachable_log);

        let next = collect_drop_record(&registers, &pool, db, expiry.at - 1, &unavailable).await.unwrap();
        assert_eq!(next, Some(expiry.at));
        assert_eq!(expiry.at, 10 + rtdb_cell_records::timing::millis(RETRY_FOR) + 1);

        let restarted = DueStore::new(space);
        let rebuilt = restarted.timers().due(&pool, &expiry.prefix(), expiry.at, 8).await.unwrap();
        assert_eq!(rebuilt.into_iter().map(|work| work.marker).collect::<Vec<_>>(), vec![expiry.clone()]);
        assert_eq!(restarted.timers().markers_of(&pool, &db.to_string()).await.unwrap(), vec![expiry]);
        assert!(restarted.timers().markers_of(&other_pool, &db.to_string()).await.unwrap().is_empty());
    }
}
