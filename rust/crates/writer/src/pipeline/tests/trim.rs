//! Exercise trim refusal and retry through the same backend that accepted the append.
use std::sync::{Arc, atomic::{AtomicBool, Ordering}};

use bijection_object_store::{Bucket, Condition};
use bytes::Bytes;
use futures::{TryStreamExt, future::BoxFuture};
use rtdb_domain::time::TimeOracle;
use rtdb_reclaim_ledger::collection::{CollectionRecords, RootReadBack, TrimEvidence, TrimRefusal};
use rtdb_reclaim_ledger::seal_archive::AccountedHistory;
use uuid::Uuid;

use crate::pipeline::{LogAppend, LogBudget};
use crate::test_support::{Cell, DATABASE};
use logkeeper::{Log, LogBackend, Precondition, Refusal, WriteError};
use logkeeper_testkit::{Node, TestCluster};
use rtdb_log::{Adapter, AppendBatch, AppendOutcome, Frame, MutationError, RtdbLog, StorageRefusal, root_digest};
use rtdb_storage_encoding::coord::{Cut, DatabaseId, Lsn};

struct RetentionHold {
    log: Log,
    held: Arc<AtomicBool>,
}

impl LogBackend for RetentionHold {
    fn client(&self) -> &Log { &self.log }
    fn reader(&self) -> logkeeper::LogReader { self.log.reader() }
    fn writer(&self) -> logkeeper::LogWriter { self.log.writer() }
    fn admin(&self) -> logkeeper::Admin { self.log.admin() }
    fn log_ref_of(&self, id: logkeeper::LogId) -> logkeeper::LogRef { self.log.log_ref_of(id) }

    fn trim<'a>(
        &'a self, cursor: &'a logkeeper::LogCursor, root: logkeeper::Digest32,
    ) -> BoxFuture<'a, Result<logkeeper::DurableRoot, WriteError>> {
        if self.held.load(Ordering::Acquire) {
            let why = Precondition::StillNeeded { through: cursor.through() };
            return Box::pin(async move { Err(WriteError::Refused(Refusal::Precondition(why))) });
        }
        LogBackend::trim(&self.log, cursor, root)
    }
}

#[tokio::test]
async fn a_held_trim_preserves_the_suffix_until_retry_on_the_same_admin_handle() {
    let cluster = TestCluster::builder().cluster("cell-a").scope("domain-a").group("pool-a").build();
    let held = Arc::new(AtomicBool::new(true));
    let log = Adapter::bind(RetentionHold { log: cluster.log(Node(0)), held: held.clone() });
    let database = DatabaseId([4; 16]);
    log.birth(database, root_digest(b"empty")).await.unwrap();
    let initial_root = log.durable_root(database).await.unwrap();
    let writer = log.open_writer(database).await.unwrap();
    let generation = writer.generation();
    let frame = Frame { cut: Cut::new(database.0, 1), epoch: generation.epoch(), body: "payload".into() };
    let packet = AppendBatch::new(Lsn(1), std::slice::from_ref(&frame)).unwrap();
    let AppendOutcome::Committed(receipt) = writer.append_on(generation, packet).await else {
        panic!("the initial append must commit");
    };
    let digest = root_digest(b"image");
    let admin = log.admin();
    let refused = admin.trim(receipt.cursor(), digest).await.unwrap_err();
    assert_eq!(refused, MutationError::Refused(StorageRefusal::StillNeeded { through: Lsn(1) }));
    assert_eq!(log.durable_root(database).await.unwrap(), initial_root);
    let read = log.read(database, Lsn(1), Lsn(1)).unwrap().try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(read, vec![(Lsn(1), frame)]);

    assert_eq!(writer.park(Lsn(1), [0; 32]).await, Err(MutationError::Refused(StorageRefusal::Invalid)));
    writer.park(receipt.cursor().through(), digest).await.unwrap();
    let before = log.durable_root(database).await.unwrap().unwrap();
    assert_eq!(before.cursor(), receipt.cursor());
    assert_eq!(before.digest(), digest);
    assert_eq!(log.state(database).await.unwrap(), Some(rtdb_log::State::Parked { through: Lsn(1), digest }));
    let refused = admin.trim(receipt.cursor(), digest).await.unwrap_err();
    assert_eq!(refused, MutationError::Refused(StorageRefusal::StillNeeded { through: Lsn(1) }));
    assert_eq!(log.durable_root(database).await.unwrap(), Some(before));

    held.store(false, Ordering::Release);
    let installed = admin.trim(receipt.cursor(), digest).await.unwrap();
    assert_eq!(installed.cursor(), receipt.cursor());
    assert!(installed.matches(b"image"));
    assert_eq!(log.durable_root(database).await.unwrap(), Some(installed));
}

struct Images(Arc<dyn Bucket>);

#[async_trait::async_trait]
impl RootReadBack for Images {
    async fn read_back(&self, database: Uuid, through: Lsn, digest: [u8; 32]) -> rtdb_value::error::Result<Option<Bytes>> {
        if database != DATABASE || through != Lsn(1) { return Ok(None); }
        let stored = self.0.get("image").await.unwrap();
        Ok(stored.map(|(bytes, _)| bytes).filter(|bytes| root_digest(bytes) == digest))
    }
}

#[tokio::test]
async fn a_reopened_writer_cannot_trim_before_registration_readback_and_archive_coverage() {
    let cell = Cell::new();
    rtdb_unit_store::birth_records::write_birth(cell.store.as_ref(), DATABASE, DATABASE).await.unwrap();
    let database = DatabaseId::from(DATABASE);
    let cluster = TestCluster::builder().build();
    let held = Arc::new(AtomicBool::new(true));
    let log = Adapter::bind(RetentionHold { log: cluster.log(Node(0)), held: held.clone() });
    let records = CollectionRecords::new(cell.store.as_ref());
    let images = Images(rtdb_keys::memory::memory_bucket("recovery"));
    log.birth(database, root_digest(b"empty")).await.unwrap();
    let writer = log.open_writer(database).await.unwrap();
    let generation = writer.generation();
    let frame = Frame { cut: Cut::new(database.0, 1), epoch: generation.epoch(), body: Bytes::from(vec![7; 75]) };
    let packet = AppendBatch::new(Lsn(1), std::slice::from_ref(&frame)).unwrap();
    let AppendOutcome::Committed(receipt) = writer.append_on(generation, packet).await else {
        panic!("the initial append must commit");
    };
    let image = Bytes::from_static(b"parked image");
    let digest = root_digest(&image);
    images.0.put_if("image", image.clone(), Condition::Absent).await.unwrap();
    writer.park(receipt.cursor().through(), digest).await.unwrap();
    let root = log.durable_root(database).await.unwrap().unwrap();
    let reopened = log.open_writer(database).await.unwrap();
    let evidence = || TrimEvidence::Parked(root.clone());
    assert!(matches!(records.trim_basis(&log, evidence(), &images).await.unwrap(), Err(TrimRefusal::Unregistered)));
    assert_eq!(records.log_retirement(DATABASE).await.unwrap().through(), Lsn(0));
    records.write_root_register(DATABASE, reopened.generation().epoch().0, [(1, digest)], []).await.unwrap();
    assert!(records.read_root_register(DATABASE).await.unwrap().unwrap().selects_seal(&root));
    let missing = Images(rtdb_keys::memory::memory_bucket("missing"));
    assert!(records.trim_basis(&log, evidence(), &missing).await.is_err());
    let basis = records.trim_basis(&log, evidence(), &images).await.unwrap().unwrap();
    let database_writer = cell.storage.writer_core(DATABASE).await.unwrap();
    let view = database_writer.write_view();
    let refused = view.trim_history(&log, &basis).await.unwrap_err();
    assert_eq!(refused.code, crate::errors::PARK_TAIL_RETAINED);
    assert_eq!(records.log_retirement(DATABASE).await.unwrap().through(), Lsn(0));

    let domain = database_writer.options().domain.as_str();
    rtdb_reclaim_ledger::seal_archive::seed_retired_prefix(cell.store.as_ref(), domain, DATABASE, Lsn(1)).await.unwrap();
    let owed = view.trim_history(&log, &basis).await.unwrap();
    assert!(owed.is_owed());
    assert_eq!(owed.through(), Lsn(1));
    let fresh = CollectionRecords::new(cell.store.as_ref());
    let archive = AccountedHistory::read(cell.store.as_ref(), domain, DATABASE, Lsn(1)).await.unwrap().unwrap();
    assert_eq!(fresh.retire_through(&log, &basis, &archive).await.unwrap(), owed);
    assert_eq!(images.0.get("image").await.unwrap().unwrap().0, image);
    // A parked cut covers Lsn(1) via its sealed predecessor, so `read` reports it retired while `RetentionHold` holds retirement.
    assert!(matches!(log.read(database, Lsn(1), Lsn(1)).unwrap().try_collect::<Vec<_>>().await, Err(StorageRefusal::Gone)));

    let now = log.time_window().await.unwrap().into();
    let retained = [(Lsn(1), frame)];
    let budget = |first: u64| LogBudget {
        byte_limit: Some(100),
        retained_bytes: retained.iter().filter(|(at, _)| at.0 >= first).map(|(_, frame)| frame.body.len() as u64).sum(),
        evidence_has_room: true, erasures_past_limit: 0,
    };
    let first = owed.first_retained(now).position;
    assert_eq!(first, 1);
    let Err(pressure) = budget(first).admit([1].into_iter(), LogAppend::Client) else { panic!("expected pressure") };
    assert_eq!(pressure.code, crate::errors::LOG_FLUSH_PRESSURE);
    assert!(budget(first).admit([1].into_iter(), LogAppend::Flush).is_ok());
    held.store(false, Ordering::Release);
    let caught_up = fresh.retire_through(&log, &basis, &archive).await.unwrap();
    assert!(!caught_up.is_owed());
    assert_eq!(fresh.log_retirement(DATABASE).await.unwrap(), caught_up);
    let first = caught_up.first_retained(now).position;
    assert_eq!(first, 2);
    assert!(budget(first).admit([1].into_iter(), LogAppend::Client).is_ok());
    assert_eq!(log.state(database).await.unwrap(), Some(rtdb_log::State::Writing(reopened.generation())));
    let next = Frame { cut: Cut::new(database.0, 2), epoch: reopened.generation().epoch(), body: "after trim".into() };
    let packet = AppendBatch::new(Lsn(2), &[next]).unwrap();
    assert!(matches!(reopened.append_on(reopened.generation(), packet).await, AppendOutcome::Committed(_)));
}
