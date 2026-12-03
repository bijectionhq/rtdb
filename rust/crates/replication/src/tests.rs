use std::collections::BTreeMap;
use std::sync::{Arc, atomic::Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::Mutex;
use rtdb_columnar::MemoryBudget;
use rtdb_format::{database::proto::DatabaseConfig, envelope::{ReplicaBody, ReplicaEnvelope, SourceBody, SourceMessage}, keys::CURRENT_STORAGE_VERSION, log::proto::{self, resolved_tx::DbOp}};
use rtdb_storage::{MemoryStore, ObjectKey, ObjectStore, cache::BufferPool, log::{LocalLog, LocalLogOptions, Log, LogMetadata, LogOffset, LogRecord, MemoryLog, ReadOnlyLocalLog, ReadOnlyLocalLogOptions}};
use rtdb_trie::TrieConfig;
use rtdb_tx::{ResolveContext, SourceTransaction, SubmitOptions, TransactionAuthorization};
use rtdb_types::{Anomaly, ReplicaPosition, Result, SourcePosition, StorageEpoch, TableRef, Term, TermSequence, Timestamp, TransactionKey, TxId};
use tokio::sync::oneshot;
use tokio::sync::oneshot::error::TryRecvError::Empty;
use tokio_util::sync::CancellationToken;

use super::intake::source_decode_bound;
use super::{Applied, ReplayRead, read_replay_head, start_poll};
use crate::*;
use crate::logs::replica_decode_bound;

struct NoEffects;
#[async_trait]
impl DatabaseEffects for NoEffects {
    fn check_db_op(&self, _: &DbOp) -> Result<()> { Ok(()) }
    async fn apply_db_op(&self, _: &DbOp) -> Result<()> { Ok(()) }
}
struct AllowRoles;
impl TransactionAuthorization for AllowRoles { fn check_role_membership(&self, _: &str, _: Option<&str>) -> Result<()> { Ok(()) } }
struct Fixture {
    driver: ReplicationDriver, handle: ReplicationHandle, logs: Arc<PartitionLogs>, store: Arc<MemoryStore>, memory: Arc<MemoryBudget>, source: Arc<MemoryLog>, replica: Arc<MemoryLog>,
}

impl Fixture {
    fn register_tables(&self, tables: impl IntoIterator<Item = TableRef>) {
        let head = self.driver.partition.value().head().unwrap();
        let registry = head.snapshot.table_catalog().with_entries_for(tables).unwrap();
        self.driver.partition.install_head(
            Arc::new(head.catalog.with_table_catalog(Arc::new(registry))),
            head.meta,
            Arc::clone(head.snapshot.trie_catalog_ref()),
        );
    }

    fn install_current_format(&mut self) {
        let installed = self.driver.fold.meta().raise_format_floor(rtdb_format::FORMAT_VERSION);
        self.driver.fold.install_meta(Arc::new(installed));
    }

    async fn promote_with_installed_format(&mut self) {
        self.install_current_format();
        self.driver.fence.admit(Term(1), Some(TermSequence(0))).unwrap();
        self.driver.promote().await.unwrap();
    }
}

async fn fixture(config: ReplicationConfig, replica_message_limit: usize) -> Fixture {
    let mut fixture = open_fixture(config, replica_message_limit).await;
    fixture.install_current_format();
    fixture
}

async fn open_fixture(config: ReplicationConfig, replica_message_limit: usize) -> Fixture {
    fixture_with_clock(config, replica_message_limit, None).await
}

async fn fixture_with_clock(config: ReplicationConfig, replica_message_limit: usize, clock: Option<ReplicationClock>) -> Fixture {
    fixture_with_replica(config, replica_message_limit, clock, |replica| replica).await
}

async fn fixture_with_replica(config: ReplicationConfig, replica_message_limit: usize, clock: Option<ReplicationClock>,
    wrap_replica: impl FnOnce(Arc<MemoryLog>) -> Arc<dyn Log>) -> Fixture {
    let store = Arc::new(MemoryStore::default());
    fixture_over(config, replica_message_limit, clock, wrap_replica, Arc::clone(&store), store).await
}

/// The driver reads `store` through `objects`.
async fn fixture_over(config: ReplicationConfig, replica_message_limit: usize, clock: Option<ReplicationClock>,
    wrap_replica: impl FnOnce(Arc<MemoryLog>) -> Arc<dyn Log>, store: Arc<MemoryStore>, objects: Arc<dyn ObjectStore>) -> Fixture {
    fixture_observed_over(config, replica_message_limit, clock, wrap_replica, store, objects, None, MemoryBudget::new(1 << 30)).await
}

async fn fixture_observed_over(config: ReplicationConfig, replica_message_limit: usize, clock: Option<ReplicationClock>,
    wrap_replica: impl FnOnce(Arc<MemoryLog>) -> Arc<dyn Log>, store: Arc<MemoryStore>, objects: Arc<dyn ObjectStore>,
    execution_observer: Option<Arc<dyn rtdb_plan::ExecutionObserver>>, memory: Arc<MemoryBudget>) -> Fixture {
    let source = Arc::new(MemoryLog::new(1 << 28));
    let replica = Arc::new(MemoryLog::new(replica_message_limit));
    let cache = Arc::new(BufferPool::new(Arc::clone(&objects), 1 << 27));
    let logs = PartitionLogs::new(source.clone(), wrap_replica(replica.clone()), StorageEpoch(0), StorageEpoch(0), CURRENT_STORAGE_VERSION, StorageEpoch(0), Arc::clone(&objects), Arc::clone(&cache), Arc::clone(&memory)).unwrap();
    let pages = rtdb_index::catalog::PageCache::new(MemoryBudget::new(1 << 24));
    let recovered = crate::open_from_root(&logs, [7; 16], pages, TrieConfig::new(2, 2).unwrap(), rtdb_index::fold_meta::FoldMetaLimits::default(), rtdb_types::LineageKeys::for_tests(), crate::Replay::All, &CancellationToken::new()).await.unwrap();
    let progress = ProgressMonitor::new(recovered.progress.clone());
    let resolve = Arc::new(ResolveContext { footprint_grants: Default::default(), decision_clock: None, write_event_origins: false, owned_witness_scope: None, world_constraints: None, database: "xtdb".into(), storage: cache, memory: Arc::clone(&memory), query_options: Default::default(), scan_accelerators: Default::default(), cancellation: CancellationToken::new(), default_tz: "UTC".into(), authorization: Arc::new(AllowRoles), execution_observer, tracer: None });
    let effects = Arc::new(NoEffects);
    let cancellation = CancellationToken::new();
    let (handle, driver) = match clock {
        Some(clock) => ReplicationDriver::new_with_clock(
            config, Arc::clone(&logs), recovered, progress, resolve, effects, cancellation, clock,
        ),
        None => ReplicationDriver::new(
            config, Arc::clone(&logs), recovered, progress, resolve, effects, cancellation,
        ),
    }.unwrap();
    Fixture { driver, handle, logs, store, memory, source, replica }
}
#[tokio::test]
async fn recovery_refuses_a_source_behind_the_restored_watermark_before_starting() {
    let fixture = fixture(ReplicationConfig::default(), 1 << 20).await;
    for (enabled, external_source, restored_epoch) in [(true, false, 0), (false, true, 1)] {
        let cancellation = CancellationToken::new();
        let watermark = SourcePosition::from_epoch_offset(StorageEpoch(restored_epoch), 0).unwrap();
        let recovered = crate::open_from_root(
            &fixture.logs,
            [7; 16],
            rtdb_index::catalog::PageCache::new(MemoryBudget::new(1 << 24)),
            TrieConfig::default(),
            rtdb_index::fold_meta::FoldMetaLimits::default(),
            rtdb_types::LineageKeys::for_tests(),
            crate::Replay::All,
            &cancellation,
        )
        .await
        .unwrap()
        .with_source_floor(watermark);
        let progress = ProgressMonitor::new(recovered.progress.clone());
        let error = ReplicationDriver::new(
            ReplicationConfig {
                enabled,
                may_lead: false,
                external_source,
                ..Default::default()
            },
            Arc::clone(&fixture.logs),
            recovered,
            progress,
            Arc::clone(&fixture.driver.resolve),
            Arc::clone(&fixture.driver.effects),
            cancellation,
        )
        .err()
        .expect("a source behind the restored watermark must fail open");
        assert_eq!(error.code, "xtdb/out-of-sync-log");
        assert_eq!(fixture.source.latest().unwrap(), LogOffset(-1));
    }
}

fn raw(position: i64, term: i64, sequence: i64, body: ReplicaBody) -> LogRecord {
    LogRecord::new(LogMetadata { offset: LogOffset(position), timestamp: Timestamp(position * 100 + 1) },
        ReplicaEnvelope { term: Term(term), term_sequence: Some(TermSequence(sequence)), message: body }.encode().into())
}
fn unrecognized_replica_frame(term: u8, sequence: u8, unknown_field: bool) -> Bytes {
    let mut frame = vec![rtdb_format::PROTOBUF_LOG_HEADER, 7 << 3, term, 9 << 3, sequence];
    if unknown_field { frame.extend([15 << 3 | 2, 0]); }
    let frame = Bytes::from(frame);
    assert!(ReplicaEnvelope::decode(&frame).unwrap().is_none());
    frame
}
fn resolved(id: i64, source: i64) -> ReplicaBody { ReplicaBody::ResolvedTx(proto::ResolvedTx { tx_id: Some(id), system_time_micros: Some(id * 100 + 100), committed: Some(true), src_msg_id: Some(source), ..Default::default() }) }

#[tokio::test]
async fn admission_refuses_classic_trie_removal() {
    let mut fixture = fixture(
        ReplicationConfig { may_lead: false, idle_heartbeat: false, ..Default::default() },
        1 << 27,
    )
    .await;
    fixture.driver.consume(raw(0, 1, 0, ReplicaBody::NoOp(Default::default()))).await.unwrap();
    let deletion = ReplicaBody::TriesDeleted(proto::TriesDeleted {
        table_name: Some("public/inventory".into()),
        trie_keys: vec!["l01-rc-b00".into()],
    });
    let error = fixture.driver.consume(raw(1, 1, 1, deletion)).await.unwrap_err();
    assert_eq!(error.code, "rtdb.replication/legacy-trie-deletion");
}




#[test]
fn admission_kernel_readback_uses_the_providers_stored_digest() {
    use crate::logs::{DecodedReplica, ReplicaFrameAttestation};
    use rtdb_format::envelope::{
        chained::{ChainedBody, ChainedReplicaFrame},
        seal_header::{SealCoordinate, SealHeader},
    };
    use rtdb_storage::log::AuthenticatedFrame;
    use rtdb_types::kernel::{Header, Removed};

    let store = Arc::new(MemoryStore::default());
    let cache = Arc::new(BufferPool::new(store.clone(), 1 << 20));
    let logs = PartitionLogs::new(
        Arc::new(MemoryLog::new(1 << 20)),
        Arc::new(MemoryLog::new(1 << 20)),
        StorageEpoch(0),
        StorageEpoch(0),
        CURRENT_STORAGE_VERSION,
        StorageEpoch(0),
        store,
        cache,
        MemoryBudget::new(1 << 20),
    )
    .unwrap();

    let frame = ChainedReplicaFrame {
        header: Header {
            prev: [0x52; 32],
            replay_from: None,
        },
        term: Term(2),
        sequence: TermSequence(1),
        body: ChainedBody::Removed(Removed { names: vec![] }),
    };
    let record = LogRecord::new(
        LogMetadata {
            offset: LogOffset(0),
            timestamp: Timestamp(11),
        },
        frame.encode().unwrap().into(),
    );
    let digest = [0x7d; 32];
    assert_ne!(
        digest,
        rtdb_fold::digest::stored_frame_digest(&record.payload)
    );
    let attest = |term| {
        Some(ReplicaFrameAttestation {
            digest,
            authenticated: Some(AuthenticatedFrame {
                header: SealHeader {
                    stream: [0x33; 32],
                    coordinate: SealCoordinate::Replica { term, sequence: 1 },
                },
                generation: 1,
            }),
        })
    };

    let decoded = logs
        .decode_readback(record.clone(), attest(2), None, None, None)
        .unwrap();
    let DecodedReplica::Kernel(delivery) = decoded else {
        panic!("expected a kernel frame");
    };
    assert_eq!(delivery.stored, digest);
    assert_eq!(delivery.metadata.position, ReplicaPosition(0));

    let error = logs
        .decode_readback(record.clone(), attest(3), None, None, None)
        .err()
        .unwrap();
    assert_eq!(error.code, "rtdb/log-regressed");
    assert!(logs.decode_replica(record.clone()).unwrap().is_none());
    let error = logs
        .decode_readback(record, None, None, None, None)
        .err()
        .unwrap();
    assert_eq!(error.code, "rtdb.storage/stored-replay-unsupported");
}

#[tokio::test]
async fn admission_checks_the_ordinary_selector_even_on_the_prepared_transaction_path() {
    use crate::logs::{DecodedReplica, ReplicaFrameAttestation};
    use rtdb_format::envelope::seal_header::{SealCoordinate, SealHeader};
    use rtdb_storage::log::AuthenticatedFrame;

    let fixture = fixture(ReplicationConfig::default(), 1 << 20).await;
    let record = raw(4, 2, 1, resolved(5, 0));
    let fingerprint = crate::readback_identity::fingerprint(&record.payload);
    let attest = |sequence| Some(ReplicaFrameAttestation {
        digest: [0x61; 32],
        authenticated: Some(AuthenticatedFrame {
            header: SealHeader { stream: [0x33; 32], coordinate: SealCoordinate::Replica { term: 2, sequence } },
            generation: 1,
        }),
    });
    let expected = |sequence| (sequence == Some(TermSequence(1))).then_some(fingerprint);
    let decoded = fixture.logs.decode_readback(record.clone(), attest(1), None, Some(Term(2)), Some(&expected)).unwrap();
    assert!(matches!(decoded, DecodedReplica::Known(record) if record.fingerprint == Some(fingerprint)));
    for pending in [Some(&expected as &dyn Fn(_) -> _), None] {
        let refused = fixture.logs.decode_readback(record.clone(), attest(2), None, Some(Term(2)), pending).err().unwrap();
        assert_eq!(refused.code, "rtdb/log-regressed");
    }
}

#[tokio::test]
async fn admission_consumes_a_chained_claim_before_the_following_record() {
    use crate::logs::ReplicaFrameAttestation;
    use rtdb_format::envelope::chained::{ChainedBody, ChainedReplicaFrame};
    use rtdb_types::kernel::Header;

    let mut fixture = fixture(ReplicationConfig { may_lead: false, ..Default::default() }, 1 << 20).await;
    let header = fixture.driver.fold.header();
    let frame = |header, sequence, body| ChainedReplicaFrame {
        header, term: Term(2), sequence: TermSequence(sequence), body,
    }.encode().unwrap();
    let claim = frame(header, 0, ChainedBody::Claim([0x21; 16]));
    let stored_claim = rtdb_fold::digest::stored_frame_digest(&claim);
    let floor = frame(Header {
        prev: rtdb_fold::digest::chain_link(header.prev, stored_claim),
        replay_from: None,
    }, 1, ChainedBody::FormatFloor { version: rtdb_format::FORMAT_VERSION });
    for (offset, payload) in [(0, claim), (1, floor)] {
        let attestation = ReplicaFrameAttestation {
            digest: rtdb_fold::digest::stored_frame_digest(&payload),
            authenticated: None,
        };
        let record = LogRecord::new(LogMetadata { offset: LogOffset(offset), timestamp: Timestamp(10) }, payload.into());
        fixture.driver.consume_record(record, Some(attestation), None).await.unwrap();
    }
    assert_eq!(fixture.driver.fence.highest_term(), Term(2));
    assert_eq!(fixture.driver.fence.position(), crate::TermPosition::Expecting(TermSequence(2)));
    assert_eq!(fixture.handle.status().replica_position, ReplicaPosition(1));
    assert!(fixture.driver.partition.value().live().latest_completed_tx().is_none());
}

#[tokio::test]
async fn admission_links_an_ordinary_transaction_before_the_following_kernel_frame() {
    use crate::logs::ReplicaFrameAttestation;
    use rtdb_format::envelope::chained::{ChainedBody, ChainedReplicaFrame};
    use rtdb_types::kernel::Header;

    let mut fixture = fixture(ReplicationConfig { may_lead: false, ..Default::default() }, 1 << 20).await;
    let initial = fixture.driver.fold.header();
    let make = |offset, header, body| {
        let payload = ChainedReplicaFrame {
            header, term: Term(2), sequence: TermSequence(offset), body,
        }.encode().unwrap();
        LogRecord::new(LogMetadata { offset: LogOffset(offset), timestamp: Timestamp(10) }, payload.into())
    };
    let attest = |digest| Some(ReplicaFrameAttestation { digest, authenticated: None });
    let claim = make(0, initial, ChainedBody::Claim([0x21; 16]));
    let stored_claim = [0x30; 32];
    fixture.driver.consume_record(claim, attest(stored_claim), None).await.unwrap();

    let before_transaction = Header {
        prev: rtdb_fold::digest::chain_link(initial.prev, stored_claim),
        replay_from: None,
    };
    let transaction = make(1, before_transaction, ChainedBody::Replica(resolved(2, 0)));
    let stored_transaction = [0x31; 32];
    assert_ne!(stored_transaction, rtdb_fold::digest::stored_frame_digest(&transaction.payload));
    fixture.driver.consume_record(transaction, attest(stored_transaction), None).await.unwrap();
    assert_eq!(fixture.driver.partition.value().live().latest_completed_tx().unwrap().tx_id.0, 2);

    let floor = make(
        2,
        before_transaction,
        ChainedBody::FormatFloor { version: rtdb_format::FORMAT_VERSION },
    );
    let refused = fixture.driver.consume_record(floor, attest([0x32; 32]), None).await.unwrap_err();
    assert_eq!(refused.code, "rtdb/log-regressed");
    assert_eq!(fixture.handle.status().replica_position, ReplicaPosition(1));
}

#[tokio::test]
async fn admission_consumes_a_barrier_without_changing_the_writer_fence() {
    use crate::logs::ReplicaFrameAttestation;
    use rtdb_format::envelope::{
        barrier::Barrier,
        seal_header::{SealCoordinate, SealHeader},
    };
    use rtdb_storage::log::AuthenticatedFrame;

    let mut fixture = fixture(ReplicationConfig { may_lead: false, ..Default::default() }, 1 << 20).await;
    fixture.driver.fence.admit(Term(2), Some(TermSequence(0))).unwrap();
    let nonce = [0x73; 16];
    let barrier = Barrier::new(Term(8), nonce).unwrap().encode();
    let record = |offset| LogRecord::new(
        LogMetadata { offset: LogOffset(offset), timestamp: Timestamp(10) },
        Bytes::copy_from_slice(&barrier),
    );
    let attest = |nonce| Some(ReplicaFrameAttestation {
        digest: [0x92; 32],
        authenticated: Some(AuthenticatedFrame {
            header: SealHeader { stream: [0x33; 32], coordinate: SealCoordinate::Barrier { term: 8, nonce } },
            generation: 1,
        }),
    });
    fixture.driver.consume_record(record(0), attest(nonce), None).await.unwrap();
    assert_eq!(fixture.handle.status().replica_position, ReplicaPosition(0));
    assert_eq!(fixture.driver.fence.highest_term(), Term(2));
    assert_eq!(fixture.driver.fence.position(), crate::TermPosition::Expecting(TermSequence(1)));
    assert!(fixture.driver.partition.value().live().latest_completed_tx().is_none());

    let refused = fixture.driver.consume_record(record(1), attest([0x74; 16]), None).await.unwrap_err();
    assert_eq!(refused.code, "rtdb/log-regressed");
    assert_eq!(fixture.handle.status().replica_position, ReplicaPosition(0));
}

#[tokio::test]
async fn fold_offload_links_the_reference_and_preserves_the_original_replica_body() {
    use crate::logs::ReplicaFrameAttestation;
    use crate::readback_identity::fingerprint;
    use rtdb_format::envelope::chained::ChainedReplicaFrame;
    use rtdb_types::kernel::{Header, Pos};

    let fixture = fixture(ReplicationConfig { may_lead: false, ..Default::default() }, 512).await;
    let body = ReplicaBody::ResolvedTx(proto::ResolvedTx {
        tx_id: Some(1),
        src_msg_id: Some(0),
        system_time_micros: Some(40),
        committed: Some(true),
        table_data: [("xt/test".into(), Bytes::from(vec![7; 8192]))].into(),
        ..Default::default()
    });
    let header = Header { prev: [3; 32], replay_from: None };
    let mut stamp = None;
    let queued = fixture.logs.enqueue_replica_in(
        Term(1), Some(TermSequence(1)), &body, Some(header), || Timestamp(41), true,
        |bytes| { stamp = Some(fingerprint(bytes)); Ok(()) }, &fixture.memory,
    ).await.unwrap();
    let (_, stored) = queued.durable_at(Pos(1)).await.unwrap();
    let persisted = fixture.replica.read_range(LogOffset(0), LogOffset(1)).await.unwrap().pop().unwrap();
    let stored = stored.unwrap();
    assert_eq!(stored, rtdb_storage::log::stored_frame_digest(&persisted.payload));
    let frame = ChainedReplicaFrame::decode(persisted.payload.clone()).unwrap();
    assert_eq!(frame.header, header);
    let decoded = fixture.logs.decode_readback(
        persisted, Some(ReplicaFrameAttestation { digest: stored, authenticated: None }), None, Some(Term(1)), None,
    ).unwrap();
    let crate::logs::DecodedReplica::Known(decoded) = decoded else { panic!("expected a replica reference"); };
    assert!(matches!(decoded.envelope.message, ReplicaBody::OversizedMessage(_)));
    let opened = fixture.logs.resolve_oversized(decoded).await.unwrap();
    assert_eq!(opened.envelope.message, body);
    assert_eq!(opened.fingerprint, stamp);
    assert_eq!(opened.link, Some((header, stored)));
}

#[tokio::test]
async fn db_op_applies_a_typed_retirement_batch_at_the_admitted_position() {
    use crate::logs::ReplicaFrameAttestation;
    use rtdb_format::envelope::chained::{ChainedBody, ChainedReplicaFrame, DropTableBatch};
    use rtdb_index::catalog::TableRetirement;
    use rtdb_types::kernel::Pos;

    let mut fixture = fixture(ReplicationConfig { may_lead: false, ..Default::default() }, 1 << 20).await;
    fixture.driver.consume(raw(0, 1, 0, ReplicaBody::NoOp(Default::default()))).await.unwrap();

    let tables = [TableRef::new("public", "first"), TableRef::new("public", "second")];
    fixture.register_tables(tables.clone());
    let as_of = Timestamp(42);
    let batch = DropTableBatch::new(tables.to_vec(), as_of).unwrap();
    let frame = ChainedReplicaFrame {
        header: fixture.driver.fold.header(),
        term: Term(1),
        sequence: TermSequence(1),
        body: ChainedBody::DropTables(batch),
    }.encode().unwrap();
    let attestation = ReplicaFrameAttestation {
        digest: rtdb_fold::digest::stored_frame_digest(&frame),
        authenticated: None,
    };
    let record = LogRecord::new(LogMetadata { offset: LogOffset(1), timestamp: Timestamp(100) }, frame.into());
    fixture.driver.consume_record(record, Some(attestation), None).await.unwrap();

    let head = fixture.driver.partition.value().head().unwrap();
    for table in &tables {
        assert_eq!(head.catalog.retirement(table), Some(TableRetirement { at: Pos(2), as_of }));
        assert_eq!(head.snapshot.trie_catalog().retired_as_of(table), Some(as_of));
    }
    assert_eq!(fixture.handle.status().installed.unwrap().replica, ReplicaPosition(1));
}

#[tokio::test]
async fn db_op_legacy_retirement_uses_the_ordered_catalog() {
    use rtdb_index::catalog::TableRetirement;
    use rtdb_types::kernel::Pos;

    let mut fixture = fixture(ReplicationConfig { may_lead: false, ..Default::default() }, 1 << 20).await;
    let tables = [TableRef::new("public", "first"), TableRef::new("public", "second")];
    fixture.register_tables(tables.clone());
    fixture.driver.consume(raw(0, 1, 0, ReplicaBody::NoOp(Default::default()))).await.unwrap();
    let empty = ReplicaBody::TablesRetired(proto::TablesRetired { table_names: vec![], as_of_micros: None });
    fixture.driver.consume(raw(1, 1, 1, empty)).await.unwrap();
    assert_eq!(fixture.handle.status().installed.unwrap().replica, ReplicaPosition(1));

    let message = ReplicaBody::TablesRetired(proto::TablesRetired {
        table_names: vec!["public/second".into(), "public/first".into(), "public/second".into()],
        as_of_micros: Some(42),
    });
    fixture.driver.consume(raw(2, 1, 2, message)).await.unwrap();

    let head = fixture.driver.partition.value().head().unwrap();
    let as_of = Timestamp(42);
    for table in tables {
        assert_eq!(head.catalog.retirement(&table), Some(TableRetirement { at: Pos(3), as_of }));
        assert_eq!(head.snapshot.trie_catalog().retired_as_of(&table), Some(as_of));
    }
    assert_eq!(fixture.handle.status().installed.unwrap().replica, ReplicaPosition(2));
}

#[tokio::test]
async fn db_op_writer_acknowledges_the_exact_typed_table_retirement() {
    use rtdb_format::envelope::chained::{ChainedBody, ChainedReplicaFrame};
    use rtdb_index::catalog::TableRetirement;
    use rtdb_types::kernel::Pos;

    let fixture = fixture(ReplicationConfig { idle_heartbeat: false, ..Default::default() }, 1 << 20).await;
    let tables: Vec<_> = (0..400).map(|id| TableRef::new("public", format!("retired_table_{id:03}"))).collect();
    fixture.register_tables(tables.iter().cloned());
    let partition = Arc::clone(&fixture.driver.partition);
    let mut status = fixture.handle.watch_status();
    let driver = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(fixture.driver.run()));
    let timeout = Duration::from_secs(5);
    tokio::time::timeout(timeout, status.wait_for(|status| matches!(status.role, Role::Leading(_))))
        .await.unwrap().unwrap();

    let requested = tables.iter().rev().chain(tables.first()).cloned().collect();
    let as_of = Timestamp(42);
    let term = fixture.handle.term().unwrap();
    let before = fixture.logs.latest_replica_position().unwrap();
    let unregistered = term.publish_retirements(vec![TableRef::new("public", "absent")], as_of).await.unwrap_err();
    assert_eq!(unregistered.code, "rtdb.replication/unregistered-table-retirement");
    assert_eq!(fixture.logs.latest_replica_position().unwrap(), before);
    tokio::time::timeout(timeout, term.publish_retirements(requested, as_of)).await.unwrap().unwrap();

    let records = fixture.replica.read_range(LogOffset(0), LogOffset(10)).await.unwrap();
    let (at, retired) = records.into_iter().find_map(|record| {
        let frame = ChainedReplicaFrame::decode(record.payload).ok()?;
        let ChainedBody::DropTables(retired) = frame.body else { return None; };
        Some((Pos::from_zero_based_offset(record.metadata.offset.0).unwrap(), retired))
    }).unwrap();
    assert_eq!(retired.tables(), tables.as_slice());
    assert_eq!(retired.as_of(), as_of);
    let head = partition.value().head().unwrap();
    for table in &tables {
        assert_eq!(head.catalog.retirement(table), Some(TableRetirement { at, as_of }));
    }

    fixture.handle.shutdown();
    driver.await.unwrap().unwrap();
}

#[tokio::test]
async fn db_op_retirement_holds_source_resolution_until_exact_read_back() {
    use crate::logs::ReplicaFrameAttestation;
    use rtdb_format::envelope::chained::DropTableBatch;

    let mut fixture = fixture(ReplicationConfig { may_lead: false, idle_heartbeat: false, ..Default::default() }, 1 << 20).await;
    let table = TableRef::new("public", "docs");
    fixture.register_tables([table.clone()]);
    fixture.promote_with_installed_format().await;
    assert!(fixture.driver.leader.as_ref().unwrap().can_poll_source());

    let (completion, result) = oneshot::channel();
    fixture.driver.command(super::Command::Retire {
        term: Term(1),
        batch: DropTableBatch::new(vec![table], Timestamp(42)).unwrap(),
        completion,
    }).await.unwrap();
    assert!(!fixture.driver.leader.as_ref().unwrap().can_poll_source());

    let mut tail = fixture.replica.tail(LogOffset(-1)).await.unwrap();
    let record = tail.poll(Duration::from_secs(5)).await.unwrap().pop().unwrap();
    let stored = rtdb_storage::log::stored_frame_digest(&record.payload);
    fixture.driver.consume_record(record, Some(ReplicaFrameAttestation { digest: stored, authenticated: None }), None).await.unwrap();
    assert!(matches!(result.await.unwrap().unwrap(), Applied::Control));
    assert!(fixture.driver.leader.as_ref().unwrap().can_poll_source());
    fixture.driver.demote().await.unwrap();
}

#[tokio::test]
async fn admission_refuses_a_moved_or_substituted_pending_kernel_record() {
    use crate::logs::ReplicaFrameAttestation;
    use rtdb_format::envelope::chained::{ChainedBody, ChainedReplicaFrame};
    use rtdb_types::kernel::Removed;

    for (offset_delta, body) in [
        (1, ChainedBody::Removed(Removed { names: vec![] })),
        (0, ChainedBody::FormatFloor { version: rtdb_format::FORMAT_VERSION }),
    ] {
        let config = ReplicationConfig { may_lead: false, idle_heartbeat: false, ..Default::default() };
        let mut fixture = fixture(config, 1 << 20).await;
        fixture.promote_with_installed_format().await;
        let catalog_at = fixture.driver.fold.catalog().at();
        let (completion, mut result) = oneshot::channel();
        fixture.driver.command(super::Command::Remove {
            term: Term(1), removed: Removed { names: vec![] }, completion,
        }).await.unwrap();

        let mut tail = fixture.replica.tail(LogOffset(-1)).await.unwrap();
        let record = tail.poll(Duration::from_secs(5)).await.unwrap().pop().unwrap();
        let mut frame = ChainedReplicaFrame::decode(record.payload).unwrap();
        frame.body = body;
        let metadata = LogMetadata {
            offset: LogOffset(record.metadata.offset.0 + offset_delta),
            ..record.metadata
        };
        let payload = frame.encode().unwrap();
        let attestation = ReplicaFrameAttestation {
            digest: rtdb_storage::log::stored_frame_digest(&payload),
            authenticated: None,
        };
        let error = fixture.driver.consume_record(
            LogRecord::new(metadata, payload.into()), Some(attestation), None,
        ).await.unwrap_err();
        let expected = if offset_delta == 0 {
            "Read-back changed the writer's kernel record"
        } else {
            "Read-back changed the writer's reserved position"
        };
        assert_eq!(error.message.as_deref(), Some(expected));
        assert_eq!(fixture.driver.fold.catalog().at(), catalog_at);
        assert!(matches!(result.try_recv(), Err(Empty)));
        fixture.driver.demote().await.unwrap();
    }
}

#[tokio::test]
async fn admission_sketch_drop_reserves_and_appends_the_full_table_list() {
    use crate::appender::{PendingWrite, WriteBody};
    use rtdb_format::{
        envelope::chained::{ChainedBody, ChainedReplicaFrame},
        db_log::DroppedSketches,
    };

    let tables: Vec<_> = (u32::MAX - 1499..=u32::MAX)
        .map(|oid| DroppedSketches { oid, through: i64::MIN })
        .collect();
    let limited = MemoryBudget::new(1 << 14);
    let queued = WriteBody::Kernel(ChainedBody::SketchesDropped(tables.clone()));
    assert!(PendingWrite::new(queued, None, &limited).is_err());
    assert_eq!(limited.used_bytes(), 0);

    let fixture = fixture(ReplicationConfig::default(), 1 << 20).await;
    let frame = ChainedReplicaFrame {
        header: fixture.driver.fold.header(),
        term: Term(1),
        sequence: TermSequence(1),
        body: ChainedBody::SketchesDropped(tables),
    };
    let (metadata, digest) = fixture.logs.append_kernel(frame.clone(), Timestamp(1), &fixture.memory).await.unwrap();
    assert_eq!(metadata.position, ReplicaPosition(0));
    let records = fixture.replica.read_range(LogOffset(0), LogOffset(1)).await.unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(rtdb_storage::log::stored_frame_digest(&records[0].payload), digest);
    assert_eq!(ChainedReplicaFrame::decode(records[0].payload.clone()).unwrap(), frame);
}

#[tokio::test]
async fn admission_removal_reserves_and_appends_every_object_name() {
    use crate::appender::{PendingWrite, WriteBody};
    use rtdb_format::envelope::chained::{
        ChainedBody, ChainedReplicaFrame, removal_encoded_len_bound,
    };
    use rtdb_types::kernel::{DatabaseId, ObjectName, Removed};

    let names = (u64::MAX - 1499..=u64::MAX)
        .map(|seq| ObjectName {
            database_id: DatabaseId([3; 32]),
            seq,
        })
        .collect::<Vec<_>>();
    let body = ChainedBody::Removed(Removed { names });
    let limited = MemoryBudget::new(1 << 14);
    let queued = WriteBody::Kernel(body.clone());
    assert!(PendingWrite::new(queued, None, &limited).is_err());
    assert_eq!(limited.used_bytes(), 0);
    assert!(removal_encoded_len_bound(usize::MAX).is_none());

    let fixture = fixture(ReplicationConfig::default(), 1 << 20).await;
    let frame = ChainedReplicaFrame {
        header: fixture.driver.fold.header(),
        term: Term(i64::MAX),
        sequence: TermSequence(i64::MAX),
        body,
    };
    let (metadata, digest) = fixture
        .logs
        .append_kernel(frame.clone(), Timestamp(1), &fixture.memory)
        .await
        .unwrap();
    assert_eq!(metadata.position, ReplicaPosition(0));
    let records = fixture
        .replica
        .read_range(LogOffset(0), LogOffset(1))
        .await
        .unwrap();
    assert_eq!(records.len(), 1);
    assert!(records[0].payload.len() <= removal_encoded_len_bound(1500).unwrap());
    assert_eq!(
        rtdb_storage::log::stored_frame_digest(&records[0].payload),
        digest
    );
    assert_eq!(
        ChainedReplicaFrame::decode(records[0].payload.clone()).unwrap(),
        frame
    );
}

#[tokio::test]
async fn two_ready_local_tails_leave_room_to_read_and_decode_the_selected_head() {
    let directory = tempfile::tempdir().unwrap();
    let options = || LocalLogOptions { maximum_message_bytes: 1 << 20, queue_capacity: 2 };
    let (source, source_driver) = LocalLog::open(directory.path().join("LOG"), options()).unwrap();
    let (replica, replica_driver) = LocalLog::open(directory.path().join("REPLICA_LOG"), options()).unwrap();
    let writers = CancellationToken::new();
    let source_writer = tokio::spawn(source_driver.run(writers.clone()));
    let replica_writer = tokio::spawn(replica_driver.run(writers.clone()));
    let tx_ops = Bytes::from(vec![0xff; 2048]);
    let source_payload: Bytes = SourceMessage::Protobuf(SourceBody::Tx(proto::Tx {
        tx_ops: Some(tx_ops.clone()), ..Default::default()
    })).encode().unwrap().into();
    let source_payload_len = source_payload.len();
    let source_metadata = source.enqueue(source_payload, Timestamp(11)).await.unwrap().durable().await.unwrap();
    let replica_record = raw(0, 1, 0, resolved(0, 0));
    let replica_payload_len = replica_record.payload.len();
    let replica_metadata = replica.enqueue(replica_record.payload, Timestamp(12)).await.unwrap().durable().await.unwrap();

    let source_decode_bytes = source_decode_bound(source_payload_len).unwrap();
    let replica_decode_bytes = replica_decode_bound(replica_payload_len).unwrap();
    let source_read_bytes = 256 + source_payload_len;
    let replica_read_bytes = 256 + replica_payload_len;
    let replica_needed = replica_read_bytes + replica_decode_bytes;
    let memory = MemoryBudget::new(source_read_bytes + source_decode_bytes);
    let store = Arc::new(MemoryStore::default());
    let cache = Arc::new(BufferPool::new(store.clone(), 1 << 20));
    let logs = PartitionLogs::new(source.clone(), replica.clone(), StorageEpoch(0), StorageEpoch(0), CURRENT_STORAGE_VERSION,
        StorageEpoch(0), store, cache, Arc::clone(&memory)).unwrap();
    let source_tail = logs.source_replay(logs.source_floor().unwrap()).await.unwrap();
    let replica_tail = logs.replica_replay(logs.replica_floor().unwrap()).await.unwrap();
    let ((mut source_tail, source_ready), (mut replica_tail, replica_ready)) =
        tokio::join!(start_poll(source_tail, Duration::ZERO), start_poll(replica_tail, Duration::ZERO));
    let source_head = source_ready.unwrap().unwrap();
    let replica_head = replica_ready.unwrap().unwrap();
    assert_eq!(source_head.metadata, source_metadata);
    assert_eq!(source_head.allocation_bound, source_read_bytes);
    assert_eq!(replica_head.metadata, replica_metadata);
    assert_eq!(replica_head.allocation_bound, replica_read_bytes);
    assert_eq!(memory.used_bytes(), 0);
    assert!(source_read_bytes < replica_needed);

    let running = CancellationToken::new();
    let blocker_bytes = memory.limit_bytes() - replica_needed;
    let one_byte_short = memory.reserve(blocker_bytes + 1).unwrap();
    let refusal = read_replay_head(&mut replica_tail, replica_head, logs.memory(), ReplayRead::Replica, &running).await
        .err().expect("expected a replay admission failure");
    assert_eq!(refusal.code, "rtdb/memory-budget-exceeded");
    assert_eq!(memory.used_bytes(), blocker_bytes + 1);
    assert_eq!(replica_tail.poll_head(Duration::ZERO).await.unwrap(), Some(replica_head));
    drop(one_byte_short);

    let blocker = memory.reserve(blocker_bytes).unwrap();
    let record = read_replay_head(&mut replica_tail, replica_head, logs.memory(), ReplayRead::Replica, &running).await.unwrap().unwrap();
    assert_eq!(memory.used_bytes(), memory.limit_bytes());
    let decoded = logs.decode_reserved_replica(record.raw, record.decode_reservation).unwrap().unwrap();
    assert_eq!(decoded.envelope.term, Term(1));
    assert_eq!(decoded.envelope.term_sequence, Some(TermSequence(0)));
    assert!(matches!(&decoded.envelope.message, ReplicaBody::ResolvedTx(message) if message.tx_id == Some(0)));
    assert_eq!(decoded.metadata.timestamp, Timestamp(12));
    assert_eq!(memory.used_bytes(), blocker_bytes + replica_decode_bytes);
    drop(decoded);
    drop(blocker);
    assert_eq!(memory.used_bytes(), 0);
    assert_eq!(replica_tail.poll_head(Duration::ZERO).await.unwrap(), None);

    let cancelled = CancellationToken::new();
    cancelled.cancel();
    assert!(read_replay_head(&mut source_tail, source_head, &memory, ReplayRead::Source, &cancelled).await.unwrap().is_none());
    assert_eq!(memory.used_bytes(), 0);
    assert_eq!(source_tail.poll_head(Duration::ZERO).await.unwrap(), Some(source_head));
    let record = read_replay_head(&mut source_tail, source_head, &memory, ReplayRead::Source, &running).await.unwrap().unwrap();
    assert_eq!(record.raw.metadata, source_metadata);
    assert_eq!(memory.used_bytes(), memory.limit_bytes());
    let message = SourceMessage::decode(&record.raw.payload).unwrap().unwrap();
    drop(record.raw);
    let SourceMessage::Protobuf(SourceBody::Tx(tx)) = message else { panic!("expected transaction"); };
    assert_eq!(tx.tx_ops, Some(tx_ops));
    assert_eq!(memory.used_bytes(), source_decode_bytes);
    drop(record.decode_reservation);
    assert_eq!(memory.used_bytes(), 0);
    assert_eq!(source_tail.poll_head(Duration::ZERO).await.unwrap(), None);

    let read_only = ReadOnlyLocalLog::open(directory.path().join("REPLICA_LOG"), ReadOnlyLocalLogOptions::default()).unwrap();
    let (mut tail, ready) = start_poll(read_only.tail(LogOffset(-1)).await.unwrap(), Duration::ZERO).await;
    let read_only_head = ready.unwrap().unwrap();
    assert_eq!(read_only_head, replica_head);
    assert_eq!(memory.used_bytes(), 0);
    let record = read_replay_head(&mut tail, read_only_head, &memory, ReplayRead::Replica, &running).await.unwrap().unwrap();
    assert_eq!(record.raw.metadata, replica_metadata);
    let message = ReplicaEnvelope::decode(&record.raw.payload).unwrap().unwrap();
    assert_eq!(message.term_sequence, Some(TermSequence(0)));
    assert!(tail.poll_head(Duration::ZERO).await.unwrap().is_none());

    writers.cancel();
    source_writer.await.unwrap().unwrap();
    replica_writer.await.unwrap().unwrap();
    source.close_and_wait().await;
    replica.close_and_wait().await;
}


#[tokio::test]
async fn replay_admission_refusal_keeps_the_read_position_and_reports_the_budget_error() {
    let mut fixture = fixture(ReplicationConfig::default(), 1 << 27).await;
    let opening = raw(0, 1, 0, ReplicaBody::NoOp(proto::NoOp { src_msg_id: None, ..Default::default() }));
    fixture.replica.enqueue(opening.payload.clone(), opening.metadata.timestamp).await.unwrap().durable().await.unwrap();
    fixture.driver.consume(opening).await.unwrap();
    let read_position = fixture.handle.status().replica_position;
    assert_eq!(fixture.handle.status().highest_term, Term(1));
    let next = raw(1, 1, 1, resolved(0, 0));
    let needed = 256 + replica_decode_bound(next.payload.len()).unwrap();
    let next_metadata = fixture.replica.enqueue(next.payload, next.metadata.timestamp).await.unwrap().durable().await.unwrap();
    let blocker = fixture.memory.reserve(fixture.memory.limit_bytes() - fixture.memory.used_bytes() - needed + 1).unwrap();

    let error = tokio::time::timeout(Duration::from_secs(5), fixture.driver.run()).await.unwrap().unwrap_err();
    assert_eq!(error.code, "rtdb/memory-budget-exceeded");
    assert_eq!(fixture.handle.progress().fault(), Some(error));
    assert_eq!(fixture.handle.status().replica_position, read_position);
    assert_eq!(fixture.handle.status().highest_term, Term(1));
    assert_eq!(fixture.replica.latest().unwrap(), next_metadata.offset);
    drop(blocker);
    let mut retry = fixture.replica.tail(LogOffset(0)).await.unwrap();
    assert_eq!(retry.poll(Duration::ZERO).await.unwrap()[0].metadata, next_metadata);
}

#[tokio::test]
async fn shutting_down_a_live_leader_joins_the_append_pump_without_an_ingestion_fault() {
    for election_seed in 0..64 {
        let fixture = fixture(ReplicationConfig { assertion_interval: Duration::from_millis(1), election_seed, ..Default::default() }, 1 << 27).await;
        let mut status = fixture.handle.watch_status();
        let driver = tokio::spawn(fixture.driver.run());
        tokio::time::timeout(Duration::from_secs(5), async {
            while !matches!(status.borrow_and_update().role, Role::Leading(_)) { status.changed().await.unwrap(); }
        }).await.unwrap();
        fixture.handle.shutdown();
        tokio::time::timeout(Duration::from_secs(5), driver).await.unwrap().unwrap().unwrap();
        assert!(fixture.handle.progress().fault().is_none());
        assert_eq!(fixture.handle.status().role, Role::Stopped);
    }
}


#[tokio::test]
async fn skipped_malformed_arrow_keeps_diagnostics_and_orders_the_original_attempt() {
    let mut fixture = fixture(ReplicationConfig { skipped_transactions: [SourcePosition(0)].into_iter().collect(), ..Default::default() }, 1 << 27).await;
    let scope = rtdb_types::PlacedAttemptScope::new("deployment/1/replica", 7).unwrap();
    Arc::get_mut(&mut fixture.driver.resolve).unwrap().owned_witness_scope = Some(scope);
    let seed = scope.issue();
    use rtdb_format::envelope::{SourceBody, SourceMessage};

    let diagnostic = proto::Tx {
        tx_ops: Some(vec![1, 2, 3].into()), default_tz: Some("UTC".into()),
        user: Some("alice".into()), ..Default::default()
    };
    let message = SourceMessage::Protobuf(SourceBody::Tx(proto::Tx {
        user_metadata: Some(vec![4, 5, 6].into()), placed_attempt_seed: Some(seed.encode().to_vec().into()),
        bounded_retry: Some(proto::BoundedRetry {
            nonce: Some(b"0123456789abcdef0123456789abcdef".to_vec()),
            not_after_micros: Some(100_000),
        }),
        ..diagnostic.clone()
    }));
    let expected = SourceMessage::Protobuf(SourceBody::Tx(diagnostic)).encode().unwrap();
    let handle = fixture.handle.clone();
    let driver = tokio::spawn(fixture.driver.run());
    let position = handle.submit_source(&message, Timestamp(100)).await.unwrap();
    assert_eq!(position, SourcePosition(0));
    let result = tokio::time::timeout(Duration::from_secs(5), handle.await_tx(TxId(0), &CancellationToken::new())).await.unwrap().unwrap().unwrap();
    assert_eq!(result.error().unwrap().code, "xtdb/skipped-tx");
    assert_eq!(result.tx_key().system_time, Timestamp(100));
    assert_eq!(fixture.store.get(&rtdb_storage::ObjectKey::new("skipped-txs/00").unwrap()).await.unwrap().as_ref(), expected.as_slice());
    let latest = fixture.replica.latest().unwrap().0;
    let installed = fixture.replica.read_range(LogOffset(0), LogOffset(latest + 1)).await.unwrap().into_iter()
        .find_map(|raw| {
            let record = fixture.logs.decode_replica(raw).unwrap()?;
            match &record.envelope.message {
                ReplicaBody::ResolvedTx(resolved) => Some(resolved.clone()),
                _ => None,
            }
        }).unwrap();
    let attempt = rtdb_format::envelope::decode_replica_outcome_attempt(installed.placed_attempt.as_deref().unwrap()).unwrap();
    assert_eq!(attempt, seed.identify(position, Some("alice")).unwrap());
    assert!(installed.table_data.contains_key("xt/placed_attempt_outcomes"));
    handle.shutdown();
    driver.await.unwrap().unwrap();
}

#[tokio::test]
async fn disabled_indexing_retains_submission_without_starting_replica_consumption() {
    let fixture = fixture(ReplicationConfig { enabled: false, ..Default::default() }, 1 << 27).await;
    let handle = fixture.handle.clone();
    let driver = tokio::spawn(fixture.driver.run());
    let source = SourceTransaction::new(Vec::new(), SubmitOptions::default(), &fixture.memory).unwrap();
    let position = handle.submit_source_encoded(source.encode().unwrap().into_bytes(), Timestamp(1)).await.unwrap();
    assert_eq!(position, SourcePosition(0));
    let cancellation = CancellationToken::new();
    assert!(tokio::time::timeout(Duration::from_millis(20), handle.await_source(position, &cancellation)).await.is_err());
    assert_eq!(handle.progress().current().source_position, SourcePosition(-1));
    assert_eq!(fixture.replica.latest().unwrap(), LogOffset(-1));
    handle.shutdown();
    driver.await.unwrap().unwrap();
}











#[tokio::test]
async fn sequence_gap_voids_the_term_and_later_records_cannot_apply() {
    let mut fixture = fixture(ReplicationConfig { may_lead: false, ..Default::default() }, 1 << 27).await;
    fixture.driver.consume(raw(0, 1, 0, resolved(0, 0))).await.unwrap();
    fixture.driver.consume(raw(1, 1, 2, resolved(1, 1))).await.unwrap();
    fixture.driver.consume(raw(2, 1, 3, resolved(2, 2))).await.unwrap();
    assert_eq!(fixture.handle.progress().current().tx_id(), TxId(0));
    assert_eq!(fixture.driver.fence.position(), TermPosition::Voided);
    fixture.driver.consume(raw(3, 2, 0, resolved(3, 3))).await.unwrap();
    assert_eq!(fixture.handle.progress().current().tx_id(), TxId(3));
}








#[cfg(target_os = "macos")]

#[cfg(target_os = "macos")]

#[cfg(target_os = "macos")]


#[cfg(target_os = "macos")]

#[cfg(target_os = "macos")]


































#[tokio::test]
async fn fold_barrier_requires_a_readback_capability() {
    let fixture = fixture(ReplicationConfig::default(), 1 << 20).await;
    fixture.replica.enqueue(Bytes::new(), Timestamp(1)).await.unwrap()
        .durable().await.unwrap();
    assert_eq!(fixture.logs.latest_replica_position().unwrap(), ReplicaPosition(0));
    let refused = fixture.logs.replica_barrier(Term(0)).await.unwrap_err();
    assert_eq!(refused.code, "rtdb.storage/barrier-unsupported");
}

#[tokio::test]
async fn recovery_readiness_waits_for_the_applied_prefix_to_reach_the_reader() {
    let mut fixture = fixture(ReplicationConfig { may_lead: false, ..Default::default() }, 1 << 20).await;
    fixture.driver.update_installed_prefix().unwrap();
    let start = fixture.driver.installed.unwrap();
    assert_eq!(start.replica, ReplicaPosition(-1));

    fixture.driver.read_position = ReplicaPosition(1);
    fixture.driver.apply_prepared(super::PreparedReplica::Inert(ReplicaPosition(0))).await.unwrap();
    fixture.driver.update_installed_prefix().unwrap();
    assert_eq!(fixture.driver.installed, Some(start));

    fixture.driver.apply_prepared(super::PreparedReplica::Inert(ReplicaPosition(1))).await.unwrap();
    fixture.driver.update_installed_prefix().unwrap();
    assert_eq!(fixture.driver.installed.unwrap().replica, ReplicaPosition(1));
}

#[tokio::test]
async fn fold_legacy_redelivery_refuses_without_applying_an_effect_twice() {
    let mut fixture = fixture(
        ReplicationConfig {
            may_lead: false,
            idle_heartbeat: false,
            ..Default::default()
        },
        1 << 20,
    )
    .await;
    let envelope = ReplicaEnvelope {
        term: Term(1),
        term_sequence: Some(TermSequence(0)),
        message: ReplicaBody::NoOp(Default::default()),
    };
    let record = LogRecord::new(
        LogMetadata {
            offset: LogOffset(0),
            timestamp: Timestamp(10),
        },
        envelope.encode().into(),
    );

    fixture.driver.consume(record.clone()).await.unwrap();
    let installed = fixture.driver.installed;
    let value = fixture.driver.partition.value();
    let error = fixture.driver.consume(record).await.unwrap_err();
    assert_eq!(error.code, "rtdb.replication/invalid-transition");
    assert_eq!(fixture.driver.read_position, ReplicaPosition(0));
    assert_eq!(fixture.driver.installed, installed);
    assert!(Arc::ptr_eq(&fixture.driver.partition.value(), &value));
}

struct WaitingWriter {
    started: Option<tokio::sync::oneshot::Sender<()>>,
    dropped: Arc<std::sync::atomic::AtomicBool>,
}
impl Drop for WaitingWriter { fn drop(&mut self) { self.dropped.store(true, std::sync::atomic::Ordering::Release); } }
#[async_trait]
impl rtdb_tx::TransactionWriter for WaitingWriter {
    async fn write(&mut self, _: &mut rtdb_tx::OpenTransaction<'_>) -> Result<rtdb_tx::WriterResult> {
        if let Some(started) = self.started.take() { let _ = started.send(()); }
        futures::future::pending().await
    }
}

#[tokio::test]
async fn higher_term_drops_an_inflight_external_writer_and_replays_held_prefix_before_the_new_term() {
    use crate::logs::ReplicaFrameAttestation;
    use rtdb_format::envelope::chained::{ChainedBody, ChainedReplicaFrame};
    use rtdb_types::kernel::{Pos, Removed};

    let mut fixture = fixture(ReplicationConfig { may_lead: false, external_source: true, ..Default::default() }, 1 << 27).await;
    fixture.driver.fence.admit(Term(1), Some(TermSequence(0))).unwrap();
    fixture.driver.promote().await.unwrap();
    let (started, receiver) = tokio::sync::oneshot::channel();
    let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (completion, result) = tokio::sync::oneshot::channel();
    fixture.driver.command(super::Command::External { term: Term(1), writer: Box::new(WaitingWriter { started: Some(started), dropped: Arc::clone(&dropped) }), system_time: None, token: None, completion }).await.unwrap();
    {
        let resolution = &mut fixture.driver.leader.as_mut().unwrap().resolution;
        tokio::select! { _ = super::pending_resolution(resolution) => panic!("waiting writer completed"), _ = tokio::task::yield_now() => {} }
    }
    receiver.await.unwrap();
    fixture.driver.consume(raw(0, 1, 1, ReplicaBody::NoOp(proto::NoOp { src_msg_id: Some(0), ..Default::default() }))).await.unwrap();
    let catalog_cut = fixture.driver.fold.catalog().at();
    let header = fixture.driver.fold.header();
    let frame = ChainedReplicaFrame {
        header,
        term: Term(1),
        sequence: TermSequence(2),
        body: ChainedBody::Removed(Removed { names: vec![] }),
    }.encode().unwrap();
    let stored = rtdb_fold::digest::stored_frame_digest(&frame);
    let record = LogRecord::new(LogMetadata { offset: LogOffset(1), timestamp: Timestamp(1) }, frame.into());
    fixture.driver.consume_record(record, Some(ReplicaFrameAttestation { digest: stored, authenticated: None }), None).await.unwrap();
    assert_eq!(fixture.driver.fold.catalog().at(), catalog_cut);
    assert_eq!(fixture.driver.fold.header().prev, rtdb_fold::digest::chain_link(header.prev, stored));
    assert_eq!(fixture.handle.progress().current().source_position, SourcePosition(-1));
    assert_eq!(fixture.driver.applied_position, ReplicaPosition(-1));
    fixture.driver.consume(raw(2, 1, 3, ReplicaBody::NoOp(Default::default()))).await.unwrap();
    fixture.driver.consume(raw(3, 1, 4, ReplicaBody::NoOp(Default::default()))).await.unwrap();
    fixture.driver.consume(raw(4, 2, 0, ReplicaBody::NoOp(proto::NoOp { src_msg_id: Some(1), ..Default::default() }))).await.unwrap();
    assert!(dropped.load(std::sync::atomic::Ordering::Acquire));
    assert_eq!(result.await.unwrap().unwrap_err().code, "xtdb/leader-term-ended");
    assert_eq!(fixture.driver.fold.catalog().at(), Pos(2));
    assert_eq!(fixture.driver.applied_position, ReplicaPosition(4));
    assert_eq!(fixture.handle.progress().current().source_position, SourcePosition(1));
    assert!(fixture.handle.progress().fault().is_none());
}

#[tokio::test]
async fn demotion_fails_queued_gc_publication_without_failing_the_progress_monitor() {
    let mut fixture = fixture(ReplicationConfig { may_lead: false, ..Default::default() }, 1 << 27).await;
    fixture.driver.fence.admit(Term(1), Some(TermSequence(0))).unwrap();
    fixture.driver.promote().await.unwrap();
    let (completion, result) = tokio::sync::oneshot::channel();
    fixture.driver.command(super::Command::Remove {
        term: Term(1), removed: rtdb_types::kernel::Removed { names: vec![] }, completion,
    }).await.unwrap();
    fixture.driver.consume(raw(0, 2, 0, ReplicaBody::NoOp(proto::NoOp { src_msg_id: None, ..Default::default() }))).await.unwrap();
    assert_eq!(result.await.unwrap().unwrap_err().code, "xtdb/leader-term-ended");
    assert!(fixture.handle.progress().fault().is_none());
}




#[tokio::test]
async fn claim_read_back_before_durability_promotes_only_after_its_matching_receipt() {
    let mut fixture = fixture(ReplicationConfig::default(), 1 << 27).await;
    fixture.driver.claiming = Some(super::Claim { term: Term(1), observed: None, future: Box::pin(futures::future::pending()) });
    let record = raw(0, 1, 0, ReplicaBody::NoOp(proto::NoOp::default()));
    fixture.replica.enqueue(record.payload.clone(), record.metadata.timestamp).await.unwrap().durable().await.unwrap();
    fixture.driver.consume(record).await.unwrap();
    assert!(fixture.driver.leader.is_none());
    fixture.driver.claim_finished(Ok(ReplicaMetadata { position: rtdb_types::ReplicaPosition(0), timestamp: Timestamp(1) })).await.unwrap();
    assert_eq!(fixture.driver.role(), Role::Leading(Term(1)));
    fixture.driver.demote().await.unwrap();
}

#[tokio::test]
async fn admission_accepts_a_durable_claim_before_the_initial_read_back() {
    let mut fixture = fixture(ReplicationConfig::default(), 1 << 27).await;
    let record = raw(0, 1, 0, ReplicaBody::NoOp(proto::NoOp::default()));
    fixture.replica.enqueue(record.payload.clone(), record.metadata.timestamp).await.unwrap().durable().await.unwrap();
    fixture.driver.claiming = Some(super::Claim { term: Term(1), observed: None, future: Box::pin(futures::future::pending()) });
    fixture.driver.claim_finished(Ok(ReplicaMetadata { position: rtdb_types::ReplicaPosition(0), timestamp: Timestamp(1) })).await.unwrap();
    assert_eq!(fixture.driver.role(), Role::Following);
    fixture.driver.consume(record).await.unwrap();
    assert_eq!(fixture.driver.role(), Role::Leading(Term(1)));
    fixture.driver.demote().await.unwrap();
}

#[tokio::test]
async fn admission_refuses_a_substituted_claim_after_its_durable_receipt() {
    let mut fixture = fixture(ReplicationConfig::default(), 1 << 27).await;
    fixture.driver.claiming = Some(super::Claim { term: Term(1), observed: None, future: Box::pin(futures::future::pending()) });
    fixture.driver.claim_finished(Ok(ReplicaMetadata { position: rtdb_types::ReplicaPosition(0), timestamp: Timestamp(1) })).await.unwrap();
    let replaced = raw(0, 2, 0, ReplicaBody::NoOp(proto::NoOp::default()));
    let refusal = fixture.driver.consume(replaced).await.unwrap_err();
    assert_eq!(refusal.message.as_deref(), Some("The replica record differs from the committed claim"));
    assert_eq!(fixture.driver.role(), Role::Following);
}

#[tokio::test]
async fn admission_refuses_a_transaction_id_from_another_replica_slot() {
    let mut fixture = fixture(ReplicationConfig { may_lead: false, ..Default::default() }, 1 << 27).await;
    fixture.driver.fence.admit(Term(1), Some(TermSequence(0))).unwrap();
    let record = raw(0, 1, 1, ReplicaBody::ResolvedTx(proto::ResolvedTx {
        tx_id: Some(2),
        src_msg_id: Some(0),
        committed: Some(false),
        ..Default::default()
    }));
    let error = fixture.driver.consume(record).await.unwrap_err();
    assert_eq!(error.code, "xtdb.indexer/leader-read-back-mismatch");
    assert!(fixture.driver.partition.value().live().latest_completed_tx().is_none());
}

#[tokio::test]
async fn losing_same_term_claim_never_promotes_after_durability() {
    let mut fixture = fixture(ReplicationConfig::default(), 1 << 27).await;
    fixture.driver.claiming = Some(super::Claim { term: Term(1), observed: None, future: Box::pin(futures::future::pending()) });
    fixture.driver.consume(raw(0, 1, 0, ReplicaBody::NoOp(proto::NoOp { src_msg_id: None, ..Default::default() }))).await.unwrap();
    fixture.driver.consume(raw(1, 1, 0, ReplicaBody::NoOp(proto::NoOp { src_msg_id: None, ..Default::default() }))).await.unwrap();
    fixture.driver.claim_finished(Ok(ReplicaMetadata { position: rtdb_types::ReplicaPosition(1), timestamp: Timestamp(1) })).await.unwrap();
    assert!(fixture.driver.leader.is_none());
}

struct HeldDatabaseEffect {
    called: Mutex<Option<oneshot::Sender<DbOp>>>,
    release: Mutex<Option<oneshot::Receiver<Result<()>>>>,
}

#[async_trait]
impl DatabaseEffects for HeldDatabaseEffect {
    fn check_db_op(&self, _: &DbOp) -> Result<()> { Ok(()) }

    async fn apply_db_op(&self, operation: &DbOp) -> Result<()> {
        let release = self.release.lock().take().unwrap();
        self.called.lock().take().unwrap().send(operation.clone()).unwrap();
        release.await.unwrap()
    }

}

async fn queued_attach_readback(fixture: &mut Fixture, operation: &DbOp, position: SourcePosition) -> (TransactionKey, oneshot::Receiver<Result<Applied>>, LogRecord) {
    fixture.promote_with_installed_format().await;

    let snapshot = fixture.driver.partition.value().snapshot();
    let resolve = Arc::clone(&fixture.driver.resolve);
    let effects = Arc::clone(&fixture.driver.effects);
    let resolver = fixture.driver.leader.as_mut().unwrap().resolver_mut().unwrap();
    let verdict = super::check_db_op(effects.as_ref(), resolver, fixture.driver.fold.meta(), operation);
    let reservation = fixture.driver.leader.as_ref().unwrap().appender.reserve().unwrap();
    let resolver = fixture.driver.leader.as_mut().unwrap().resolver_mut().unwrap();
    let staged = resolver.resolve_db_op(snapshot, reservation.pos(), position, Timestamp(100), operation.clone(), verdict, &resolve).await.unwrap();
    let key = staged.result().tx_key();
    let (completion, receipt) = oneshot::channel();
    fixture.driver.enqueue_resolved(reservation, staged, Some(completion), None).await.unwrap();

    let mut tail = fixture.logs.replica_tail(fixture.driver.read_position).await.unwrap();
    let mut records = tail.poll(Duration::from_secs(5)).await.unwrap();
    assert_eq!(records.len(), 1);
    let readback = records.pop().unwrap();
    (key, receipt, readback)
}







async fn attach_readback_fixture(replica_message_limit: usize) -> (Fixture, DbOp, oneshot::Receiver<DbOp>, oneshot::Sender<Result<()>>) {
    let mut fixture = fixture(ReplicationConfig {
        may_lead: false, assertion_interval: Duration::from_secs(3600), ..Default::default()
    }, replica_message_limit).await;
    let (operation, called, finish) = hold_catalog_effect(&mut fixture);
    (fixture, operation, called, finish)
}

fn hold_catalog_effect(fixture: &mut Fixture) -> (DbOp, oneshot::Receiver<DbOp>, oneshot::Sender<Result<()>>) {
    let (entered, called) = oneshot::channel();
    let (finish, release) = oneshot::channel();
    fixture.driver.effects = Arc::new(HeldDatabaseEffect { called: Mutex::new(Some(entered)), release: Mutex::new(Some(release)) });
    let operation = DbOp::AttachDatabase(proto::AttachDatabase {
        db_name: Some("secondary".into()), config: Some(DatabaseConfig::default()),
    });
    (operation, called, finish)
}

struct EnqueueReturnGate {
    log: Arc<MemoryLog>,
    release: Arc<tokio::sync::Notify>,
}

#[async_trait]
impl Log for EnqueueReturnGate {
    async fn enqueue(&self, payload: Bytes, timestamp: Timestamp) -> rtdb_storage::Result<rtdb_storage::log::AppendReceipt> {
        let receipt = self.log.enqueue(payload, timestamp).await?;
        self.release.notified().await;
        Ok(receipt)
    }

    fn latest(&self) -> rtdb_storage::Result<LogOffset> { self.log.latest() }
    async fn tail(&self, after: LogOffset) -> rtdb_storage::Result<Box<dyn rtdb_storage::log::LogTail>> { self.log.tail(after).await }
    async fn range(&self, from: LogOffset, to: LogOffset) -> rtdb_storage::Result<Box<dyn rtdb_storage::log::LogRange>> { self.log.range(from, to).await }
    async fn read_range(&self, from: LogOffset, to: LogOffset) -> rtdb_storage::Result<Vec<LogRecord>> { self.log.read_range(from, to).await }
}

#[tokio::test]
async fn own_transaction_can_apply_before_the_provider_returns_its_append_receipt() {
    let release = Arc::new(tokio::sync::Notify::new());
    let mut fixture = fixture_with_replica(ReplicationConfig { may_lead: false, idle_heartbeat: false, ..Default::default() },
        1 << 27, None, |log| Arc::new(EnqueueReturnGate { log, release: Arc::clone(&release) })).await;
    let (operation, mut called, finish) = hold_catalog_effect(&mut fixture);
    let (key, mut receipt, record) = queued_attach_readback(&mut fixture, &operation, SourcePosition(0)).await;
    finish.send(Ok(())).unwrap();

    tokio::time::timeout(Duration::from_secs(5), fixture.driver.consume(record)).await.unwrap().unwrap();
    assert_eq!(called.try_recv().unwrap(), operation);
    assert!(matches!(receipt.try_recv().unwrap().unwrap(), Applied::Transaction(result) if result.tx_key() == key));
    assert_eq!(fixture.handle.progress().current().tx_key, Some(key));
    release.notify_one();
    fixture.driver.demote().await.unwrap();
}

#[tokio::test]
async fn a_format_floor_above_this_build_stops_the_reader_and_a_supported_one_is_folded() {
    use crate::logs::ReplicaFrameAttestation;
    use rtdb_format::envelope::chained::{ChainedBody, ChainedReplicaFrame};

    let mut fixture = open_fixture(ReplicationConfig { may_lead: false, idle_heartbeat: false, ..Default::default() }, 1 << 27).await;
    fixture.driver.consume(raw(0, 1, 0, ReplicaBody::NoOp(Default::default()))).await.unwrap();
    let floor = |driver: &super::ReplicationDriver, offset: i64, version: u32| {
        let frame = ChainedReplicaFrame { header: driver.fold.header(), term: Term(1), sequence: TermSequence(offset), body: ChainedBody::FormatFloor { version } };
        let record = LogRecord::new(LogMetadata { offset: LogOffset(offset), timestamp: Timestamp(1) }, frame.encode().unwrap().into());
        let attestation = ReplicaFrameAttestation { digest: [offset as u8; 32], authenticated: None };
        (record, Some(attestation))
    };

    let (supported, attestation) = floor(&fixture.driver, 1, rtdb_format::FORMAT_VERSION);
    fixture.driver.consume_record(supported, attestation, None).await.unwrap();
    assert_eq!(fixture.driver.fold.meta().format_floor(), rtdb_format::FORMAT_VERSION);

    let (newer, attestation) = floor(&fixture.driver, 2, rtdb_format::FORMAT_VERSION + 1);
    assert_eq!(fixture.driver.consume_record(newer, attestation, None).await.unwrap_err().code, rtdb_format::FORMAT_UNSUPPORTED);
    assert_eq!(fixture.driver.fold.meta().format_floor(), rtdb_format::FORMAT_VERSION, "a refused floor is not folded");
}

#[tokio::test]
async fn recovery_read_back_refuses_source_progress_before_a_supported_format_floor() {
    let config = ReplicationConfig { may_lead: false, idle_heartbeat: false, ..Default::default() };
    let mut fixture = open_fixture(config, 1 << 20).await;
    fixture.driver.consume(raw(0, 1, 0, ReplicaBody::NoOp(Default::default()))).await.unwrap();
    let advancing = raw(1, 1, 1, ReplicaBody::NoOp(proto::NoOp { src_msg_id: Some(0), ..Default::default() }));
    let refused = fixture.driver.consume(advancing).await.unwrap_err();
    assert_eq!(refused.code, rtdb_format::FORMAT_BELOW_FLOOR);
    assert_eq!(fixture.driver.read_position, ReplicaPosition(0));
    assert_eq!(fixture.handle.progress().current().source_position, SourcePosition(-1));
}

#[tokio::test]
async fn recovery_read_back_refuses_catalog_effects_before_a_supported_format_floor() {
    use crate::logs::ReplicaFrameAttestation;
    use rtdb_format::envelope::chained::{ChainedBody, ChainedReplicaFrame};
    use rtdb_types::kernel::Removed;

    let config = ReplicationConfig { may_lead: false, idle_heartbeat: false, ..Default::default() };
    let mut fixture = open_fixture(config, 1 << 20).await;
    fixture.driver.consume(raw(0, 1, 0, ReplicaBody::NoOp(Default::default()))).await.unwrap();
    let header = fixture.driver.fold.header();
    let frame = ChainedReplicaFrame {
        header, term: Term(1), sequence: TermSequence(1),
        body: ChainedBody::Removed(Removed { names: vec![] }),
    }.encode().unwrap();
    let attestation = ReplicaFrameAttestation {
        digest: rtdb_fold::digest::stored_frame_digest(&frame), authenticated: None,
    };
    let record = LogRecord::new(LogMetadata { offset: LogOffset(1), timestamp: Timestamp(1) }, frame.into());
    let refused = fixture.driver.consume_record(record, Some(attestation), None).await.unwrap_err();
    assert_eq!(refused.code, rtdb_format::FORMAT_BELOW_FLOOR);
    assert_eq!(fixture.driver.read_position, ReplicaPosition(0));
    assert_eq!(fixture.driver.fold.header(), header);
}

#[tokio::test]
async fn with_native_serving_attached_a_flush_freezes_the_folds_attached_databases_and_format_floor() {
    use crate::serving::NativeServingAuthority;

    let mut fixture = fixture(ReplicationConfig { may_lead: false, idle_heartbeat: false, ..Default::default() }, 1 << 27).await;
    let (operation, _called, finish) = hold_catalog_effect(&mut fixture);
    let (_, _receipt, record) = queued_attach_readback(&mut fixture, &operation, SourcePosition(0)).await;
    let serving = fixture.driver.attach_native_serving(fixture.handle.clone(), NativeServingAuthority { database_id: [7; 16], checkpoints: None })
        .await.unwrap();
    finish.send(Ok(())).unwrap();
    tokio::time::timeout(Duration::from_secs(5), fixture.driver.consume(record)).await.unwrap().unwrap();

    fixture.driver.rebase_serving().unwrap();
    let viewed = serving.view.borrow().head.meta.clone();
    assert_eq!(viewed.attached_databases().map(|(name, _)| name).collect::<Vec<_>>(), ["secondary"], "serving reads the fold's metadata");

    fixture.driver.start_flush().unwrap();
    let Some(super::Flushing::Writing { cut, .. }) = &fixture.driver.leader.as_ref().unwrap().flushing else { panic!("expected a flush") };
    let restored = fixture.driver.fold.catalog().with_fold_meta(cut.meta()).unwrap().fold_meta().unwrap().unwrap();
    assert_eq!(restored.attached_databases().map(|(name, _)| name).collect::<Vec<_>>(), ["secondary"]);
    assert_eq!(restored.format_floor(), rtdb_format::FORMAT_VERSION);
    fixture.driver.demote().await.unwrap();
}

#[tokio::test]
async fn a_committed_attach_enters_the_fold_metadata_that_checks_later_operations() {
    let mut fixture = fixture(ReplicationConfig { may_lead: false, idle_heartbeat: false, ..Default::default() }, 1 << 27).await;
    let (operation, _called, finish) = hold_catalog_effect(&mut fixture);
    let (_, _receipt, record) = queued_attach_readback(&mut fixture, &operation, SourcePosition(0)).await;
    finish.send(Ok(())).unwrap();
    tokio::time::timeout(Duration::from_secs(5), fixture.driver.consume(record)).await.unwrap().unwrap();
    assert_eq!(fixture.driver.fold.meta().attached_databases().map(|(name, _)| name).collect::<Vec<_>>(), ["secondary"]);

    let unknown = DbOp::DetachDatabase(proto::DetachDatabase { db_name: Some("other".into()) });
    let resolver = fixture.driver.leader.as_mut().unwrap().resolver_mut().unwrap();
    let verdict = super::check_db_op(fixture.driver.effects.as_ref(), resolver, fixture.driver.fold.meta(), &unknown);
    assert_eq!(verdict.unwrap_err().code, "xtdb/no-such-db", "the effects accept every operation, so the fold refused it");
    fixture.driver.demote().await.unwrap();
}

#[tokio::test]
async fn mismatched_readback_faults_before_buffering_during_resolution() {
    let mut fixture = fixture(ReplicationConfig { may_lead: false, idle_heartbeat: false, external_source: true, ..Default::default() }, 1 << 27).await;
    let (operation, mut called, _finish) = hold_catalog_effect(&mut fixture);
    let (_, mut receipt, mut readback) = queued_attach_readback(&mut fixture, &operation, SourcePosition(0)).await;
    let before = fixture.driver.partition.value();
    let (completion, mut waiting) = oneshot::channel();
    let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
    fixture.driver.command(super::Command::External {
        term: Term(1), writer: Box::new(WaitingWriter { started: None, dropped: Arc::clone(&dropped) }),
        system_time: None, token: None, completion,
    }).await.unwrap();
    {
        let leader = fixture.driver.leader.as_mut().unwrap();
        assert!(leader.resolver.is_none());
        let resolution = super::pending_resolution(&mut leader.resolution);
        tokio::pin!(resolution);
        assert!(futures::poll!(&mut resolution).is_pending());
    }
    let mut envelope = ReplicaEnvelope::decode(&readback.payload).unwrap().unwrap();
    let ReplicaBody::ResolvedTx(message) = &mut envelope.message else { panic!("expected transaction"); };
    message.db_op = None;
    readback.payload = envelope.encode().into();

    let error = tokio::time::timeout(Duration::from_secs(5), fixture.driver.consume(readback)).await.unwrap().unwrap_err();
    assert_eq!(error.code, "xtdb.indexer/leader-read-back-mismatch");
    assert_eq!(receipt.try_recv().unwrap().unwrap_err(), error);
    assert!(Arc::ptr_eq(&fixture.driver.partition.value(), &before));
    assert!(matches!(called.try_recv(), Err(Empty)));
    assert!(fixture.handle.progress().current().tx_key.is_none());
    assert!(fixture.driver.demote().await.unwrap().is_empty());
    assert!(dropped.load(Ordering::Acquire));
    assert_eq!(waiting.try_recv().unwrap().unwrap_err().code, "xtdb/leader-term-ended");
}

#[tokio::test]
async fn own_attach_readback_mismatch_leaves_partition_catalog_and_progress_unchanged() {
    let (mut fixture, operation, mut called, _finish) = attach_readback_fixture(1 << 27).await;
    let (key, mut receipt, mut readback) = queued_attach_readback(&mut fixture, &operation, SourcePosition(1)).await;
    let before = fixture.driver.partition.value();
    let mut envelope = ReplicaEnvelope::decode(&readback.payload).unwrap().unwrap();
    let ReplicaBody::ResolvedTx(message) = &mut envelope.message else { panic!("expected an attach readback"); };
    let mismatched_id = key.tx_id.0 + 1;
    message.tx_id = Some(mismatched_id);
    readback.payload = envelope.encode().into();

    let error = {
        let consumed = fixture.driver.consume(readback);
        tokio::pin!(consumed);
        let std::task::Poll::Ready(Err(error)) = futures::poll!(&mut consumed) else {
            panic!("mismatched readback did not fail immediately");
        };
        error
    };
    assert_eq!(error, Anomaly::fault("xtdb.indexer/leader-read-back-mismatch", "Replica transaction does not match the oldest staged transaction")
        .with_context("replica-tx-id", mismatched_id.into()));
    assert!(matches!(called.try_recv(), Err(Empty)));
    assert!(Arc::ptr_eq(&fixture.driver.partition.value(), &before));
    let progress = fixture.handle.progress().current();
    assert_eq!(progress.source_position, SourcePosition(-1));
    assert!(progress.tx_key.is_none());
    assert!(progress.latest_result.is_none());
    assert_eq!(receipt.try_recv().unwrap().unwrap_err(), error);
    fixture.driver.demote().await.unwrap();
}

#[tokio::test]
async fn own_readback_requires_the_frame_written_for_the_staged_head() {
    let mutations: [(&str, fn(&mut proto::ResolvedTx)); 7] = [
        ("absent zero id", |message| message.tx_id = None),
        ("absent system time", |message| message.system_time_micros = None),
        ("changed commit status", |message| message.committed = Some(false)),
        ("changed source position", |message| message.src_msg_id = Some(17)),
        ("unwritten external token", |message| message.external_source_token = Some(vec![17])),
        ("missing catalog operation", |message| message.db_op = None),
        ("unwritten error bytes", |message| message.error = Some(vec![17].into())),
    ];
    for (field, mutate) in mutations {
        let (mut fixture, operation, mut called, _finish) = attach_readback_fixture(1 << 27).await;
        let (key, mut receipt, mut readback) = queued_attach_readback(&mut fixture, &operation, SourcePosition(0)).await;
        assert_eq!(key.tx_id, TxId(0));
        let before = fixture.driver.partition.value();
        let mut envelope = ReplicaEnvelope::decode(&readback.payload).unwrap().unwrap();
        let ReplicaBody::ResolvedTx(message) = &mut envelope.message else { panic!("expected an attach readback"); };
        mutate(message);
        readback.payload = envelope.encode().into();

        let error = {
            let consumed = fixture.driver.consume(readback);
            tokio::pin!(consumed);
            let std::task::Poll::Ready(Err(error)) = futures::poll!(&mut consumed) else {
                panic!("{field} did not fail before partition apply");
            };
            error
        };
        assert_eq!(error.code, "xtdb.indexer/leader-read-back-mismatch", "{field}");
        assert!(matches!(called.try_recv(), Err(Empty)), "{field}");
        assert!(Arc::ptr_eq(&fixture.driver.partition.value(), &before), "{field}");
        assert!(fixture.handle.progress().current().tx_key.is_none(), "{field}");
        assert_eq!(receipt.try_recv().unwrap().unwrap_err(), error, "{field}");
        fixture.driver.demote().await.unwrap();
    }
}

#[tokio::test]
async fn control_readback_cannot_replace_a_pending_transaction() {
    for src_msg_id in [None, Some(17)] {
        let (mut fixture, operation, mut called, _finish) = attach_readback_fixture(1 << 27).await;
        let (_, mut receipt, mut readback) = queued_attach_readback(&mut fixture, &operation, SourcePosition(0)).await;
        let before = fixture.driver.partition.value();
        let mut envelope = ReplicaEnvelope::decode(&readback.payload).unwrap().unwrap();
        envelope.message = ReplicaBody::NoOp(proto::NoOp { src_msg_id, ..Default::default() });
        readback.payload = envelope.encode().into();

        let error = fixture.driver.consume(readback).await.unwrap_err();
        assert_eq!(error.code, "xtdb.indexer/leader-read-back-mismatch");
        assert_eq!(receipt.try_recv().unwrap().unwrap_err(), error);
        assert!(Arc::ptr_eq(&fixture.driver.partition.value(), &before));
        assert!(matches!(called.try_recv(), Err(Empty)));
        assert_eq!(fixture.handle.progress().current().source_position, SourcePosition(-1));
        fixture.driver.demote().await.unwrap();
    }
}

#[tokio::test]
async fn foreign_term_readback_cannot_acknowledge_a_pending_write() {
    let (mut fixture, operation, mut called, finish) = attach_readback_fixture(1 << 27).await;
    let (key, mut receipt, readback) = queued_attach_readback(&mut fixture, &operation, SourcePosition(0)).await;
    assert!(matches!(receipt.try_recv(), Err(Empty)));
    let offset = readback.metadata.offset.0;
    let mut foreign = ReplicaEnvelope::decode(&readback.payload).unwrap().unwrap();
    foreign.term = Term(2);
    assert_eq!(foreign.term_sequence, Some(TermSequence(1)));

    fixture.driver.consume(raw(offset, 2, 0, ReplicaBody::NoOp(Default::default()))).await.unwrap();
    assert_eq!(receipt.try_recv().unwrap().unwrap_err().code, "xtdb/leader-term-ended");
    finish.send(Ok(())).unwrap();
    fixture.driver.consume(raw(offset + 1, 2, 1, foreign.message)).await.unwrap();

    assert_eq!(called.try_recv().unwrap(), operation);
    assert_eq!(fixture.handle.progress().current().tx_key, Some(key));
}

#[tokio::test]
async fn own_transaction_requires_a_pending_append_for_its_sequence() {
    let mut fixture = fixture(ReplicationConfig { may_lead: false, idle_heartbeat: false, ..Default::default() }, 1 << 27).await;
    fixture.driver.fence.admit(Term(1), Some(TermSequence(0))).unwrap();
    fixture.driver.promote().await.unwrap();
    let before = fixture.driver.partition.value();

    let error = fixture.driver.consume(raw(0, 1, 1, resolved(0, 0))).await.unwrap_err();
    assert_eq!(error.code, "xtdb.indexer/leader-read-back-mismatch");
    assert!(Arc::ptr_eq(&fixture.driver.partition.value(), &before));
    assert!(fixture.handle.progress().current().tx_key.is_none());
    fixture.driver.demote().await.unwrap();
}

#[tokio::test]
async fn unrecognized_readback_only_faults_an_admitted_pending_transaction() {
    for unknown_field in [false, true] {
        let (mut fixture, operation, mut called, _finish) = attach_readback_fixture(1 << 27).await;
        let (_, mut receipt, readback) = queued_attach_readback(&mut fixture, &operation, SourcePosition(0)).await;
        let before = fixture.driver.partition.value();
        let mut discarded = readback.clone();
        discarded.payload = unrecognized_replica_frame(1, 0, unknown_field);
        fixture.driver.consume(discarded).await.unwrap();
        assert!(fixture.driver.recognized_prefix);
        let advanced = fixture.driver.read_position;
        assert!(matches!(receipt.try_recv(), Err(Empty)));

        let mut own = readback;
        own.metadata.offset = LogOffset(own.metadata.offset.0 + 1);
        own.payload = unrecognized_replica_frame(1, 1, unknown_field);
        let error = fixture.driver.consume(own).await.unwrap_err();
        assert_eq!(error.code, "xtdb.indexer/leader-read-back-mismatch");
        assert_eq!(receipt.try_recv().unwrap().unwrap_err(), error);
        assert!(matches!(called.try_recv(), Err(Empty)));
        assert!(Arc::ptr_eq(&fixture.driver.partition.value(), &before));
        assert!(fixture.handle.progress().current().tx_key.is_none());
        assert_eq!(fixture.driver.read_position, advanced);
        fixture.driver.demote().await.unwrap();
    }
}

#[tokio::test]
async fn confirmed_append_cannot_publish_without_its_staged_head() {
    let (mut fixture, operation, mut called, _finish) = attach_readback_fixture(1 << 27).await;
    let (_, mut receipt, readback) = queued_attach_readback(&mut fixture, &operation, SourcePosition(0)).await;
    fixture.driver.leader.as_mut().unwrap().resolver_mut().unwrap().take_head().unwrap();
    let before = fixture.driver.partition.value();

    let error = fixture.driver.consume(readback).await.unwrap_err();
    assert_eq!(error.code, "xtdb.indexer/leader-read-back-mismatch");
    assert_eq!(receipt.try_recv().unwrap().unwrap_err(), error);
    assert!(matches!(called.try_recv(), Err(Empty)));
    assert!(Arc::ptr_eq(&fixture.driver.partition.value(), &before));
    assert!(fixture.handle.progress().current().tx_key.is_none());
    fixture.driver.demote().await.unwrap();
}

#[tokio::test]
async fn an_unrecognized_higher_term_fences_the_previous_leaders_readback() {
    for sequence in [0, 1] {
        let (mut fixture, operation, mut called, _finish) = attach_readback_fixture(1 << 27).await;
        let (_, mut receipt, mut readback) = queued_attach_readback(&mut fixture, &operation, SourcePosition(0)).await;
        let before = fixture.driver.partition.value();
        let mut foreign = readback.clone();
        foreign.payload = unrecognized_replica_frame(2, sequence, true);
        fixture.driver.consume(foreign).await.unwrap();
        assert_eq!(fixture.handle.status().highest_term, Term(2));
        assert_eq!(fixture.handle.status().role, Role::Following);
        assert_eq!(fixture.driver.recognized_prefix, sequence != 0);
        assert_eq!(receipt.try_recv().unwrap().unwrap_err(), super::term_ended());

        readback.metadata.offset = LogOffset(readback.metadata.offset.0 + 1);
        fixture.driver.consume(readback).await.unwrap();
        assert!(matches!(called.try_recv(), Err(Empty)));
        assert!(Arc::ptr_eq(&before, &fixture.driver.partition.value()));
        assert!(fixture.handle.progress().current().tx_key.is_none());
    }
}



#[tokio::test]
async fn own_attach_readback_applies_before_the_effect_and_awaits_it_before_progress_and_receipt() {
    for effect in [Ok(()), Err(Anomaly::incorrect("test/attach-failed", "Applying the database attach failed"))] {
        let (mut fixture, operation, mut called, finish) = attach_readback_fixture(1 << 27).await;
        let (key, mut receipt, readback) = queued_attach_readback(&mut fixture, &operation, SourcePosition(1)).await;
        assert!(matches!(receipt.try_recv(), Err(Empty)));
        let partition = Arc::clone(&fixture.driver.partition);
        let progress = Arc::clone(fixture.handle.progress());

        let result = {
            let consumed = fixture.driver.consume(readback);
            tokio::pin!(consumed);
            assert!(futures::poll!(&mut consumed).is_pending());
            assert_eq!(called.try_recv().unwrap(), operation);
            assert_eq!(partition.value().live().latest_completed_tx(), Some(key));
            let before = progress.current();
            assert_eq!(before.source_position, SourcePosition(-1));
            assert!(before.tx_key.is_none());
            assert!(before.latest_result.is_none());
            assert!(matches!(receipt.try_recv(), Err(Empty)));

            finish.send(effect.clone()).unwrap();
            consumed.await
        };
        let after = progress.current();
        match effect {
            Ok(()) => {
                result.unwrap();
                assert_eq!(after.source_position, SourcePosition(1));
                assert_eq!(after.tx_key, Some(key));
                let Applied::Transaction(applied) = receipt.try_recv().unwrap().unwrap() else {
                    panic!("expected a transaction receipt");
                };
                assert_eq!(applied.tx_key(), key);
                assert!(applied.committed());
                assert!(std::ptr::eq(applied.as_ref(), after.latest_result.as_ref().unwrap().result()));
            }
            Err(error) => {
                assert_eq!(result.unwrap_err(), error);
                assert_eq!(after.source_position, SourcePosition(-1));
                assert!(after.tx_key.is_none());
                assert!(after.latest_result.is_none());
                assert_eq!(receipt.try_recv().unwrap().unwrap_err(), error);
            }
        }
        fixture.driver.demote().await.unwrap();
    }
}

struct CommitExternal;
#[async_trait]
impl rtdb_tx::TransactionWriter for CommitExternal {
    async fn write(&mut self, _: &mut rtdb_tx::OpenTransaction<'_>) -> Result<rtdb_tx::WriterResult> {
        Ok(rtdb_tx::WriterResult::Committed { user_metadata: None })
    }
}



async fn queue_external_write(fixture: &mut Fixture, token: &[u8]) -> (ExternalReceipt, TransactionKey) {
    let receipt = fixture.handle.term().unwrap()
        .submit_external(Box::new(CommitExternal), Some(Timestamp(100)), Some(token.to_vec()))
        .await.unwrap();
    let command = fixture.driver.commands.try_recv().unwrap();
    fixture.driver.command(command).await.unwrap();
    let resolution = &mut fixture.driver.leader.as_mut().unwrap().resolution;
    let (resolver, result) = super::pending_resolution(resolution).await;
    let key = result.as_ref().unwrap().result().tx_key();
    fixture.driver.resolution_finished(resolver, result).await.unwrap();
    (receipt, key)
}


async fn queued_external_readback() -> (Fixture, [ExternalReceipt; 2], LogRecord, TransactionKey) {
    let mut fixture = fixture(ReplicationConfig { may_lead: false, external_source: true, ..Default::default() }, 1 << 27).await;
    fixture.promote_with_installed_format().await;
    let (mut first, key) = queue_external_write(&mut fixture, b"first").await;
    let (mut sibling, sibling_key) = queue_external_write(&mut fixture, b"sibling").await;
    let mut tail = fixture.logs.replica_tail(fixture.driver.read_position).await.unwrap();
    let readback = tokio::time::timeout(Duration::from_secs(5), async {
        let mut first = None;
        loop {
            for raw in tail.poll(Duration::from_secs(5)).await.unwrap() {
                let record = fixture.logs.decode_replica(raw.clone()).unwrap().unwrap();
                match &record.envelope.message {
                    ReplicaBody::ResolvedTx(message) => {
                        if let Some(readback) = first.take() {
                            assert_eq!(message.tx_id, Some(sibling_key.tx_id.0));
                            return readback;
                        }
                        assert_eq!(message.tx_id, Some(key.tx_id.0));
                        first = Some(raw);
                    }
                    ReplicaBody::NoOp(message) if message.src_msg_id.is_none() => {
                        if first.is_none() {
                            fixture.driver.consume(raw).await.unwrap();
                        }
                    }
                    _ => panic!("unexpected record in external transaction readback"),
                }
            }
        }
    }).await.unwrap();
    assert!(matches!(first.receiver.try_recv(), Err(Empty)));
    assert!(matches!(sibling.receiver.try_recv(), Err(Empty)));
    (fixture, [first, sibling], readback, key)
}

async fn assert_external_readback_fault(
    fixture: &mut Fixture,
    [first, sibling]: [ExternalReceipt; 2],
    readback: LogRecord,
    expected: Anomaly,
) {
    let driver_result = fixture.driver.consume(readback).await;
    let first = first.applied();
    let sibling = sibling.applied();
    tokio::pin!(first, sibling);
    let first_result = futures::poll!(&mut first);
    let sibling_result = futures::poll!(&mut sibling);

    tokio::time::timeout(Duration::from_secs(5), fixture.driver.demote()).await.unwrap().unwrap();

    assert_eq!(driver_result.unwrap_err(), expected);
    let std::task::Poll::Ready(Err(receipt_error)) = first_result else {
        panic!("the popped transaction receipt did not fail before demotion");
    };
    assert_eq!(receipt_error, expected);
    assert!(sibling_result.is_pending());
    let sibling_error = tokio::time::timeout(Duration::from_secs(5), sibling).await.unwrap().unwrap_err();
    assert_eq!(sibling_error, super::term_ended());
}


#[tokio::test]
async fn own_external_progress_fault_reaches_the_popped_transaction_receipt() {
    let (mut fixture, receipts, readback, key) = queued_external_readback().await;
    let previous_token = b"published";
    fixture.handle.progress().applied(Some(SourcePosition(0)), None, Some(previous_token.to_vec())).unwrap();

    let expected = Anomaly::fault("rtdb.replication/source-regression", "Applied source watermark moved backwards");
    assert_external_readback_fault(&mut fixture, receipts, readback, expected).await;

    assert_eq!(fixture.driver.partition.value().live().latest_completed_tx(), Some(key));
    let progress = fixture.handle.progress().current();
    assert_eq!(progress.source_position, SourcePosition(0));
    assert!(progress.tx_key.is_none());
    assert!(progress.latest_result.is_none());
    assert_eq!(progress.external_token.as_deref(), Some(&previous_token[..]));
}

#[test]
fn replacement_clears_only_the_terminal_progress_it_was_prepared_for() {
    let monitor = ProgressMonitor::new(AppliedProgress {
        source_position: SourcePosition(-1), tx_key: None, latest_result: None, external_token: None,
    });
    let first = Anomaly::fault("test/first-fault", "First ingestion fault");
    assert!(monitor.prepare_driver_restart().is_none());
    monitor.driver_initialized(None).unwrap();
    monitor.ingestion_failed(first.clone());
    assert_eq!(monitor.driver_initialized(None).unwrap_err(), first);

    let restart = monitor.prepare_driver_restart();
    assert!(restart.is_some());
    monitor.driver_initialized(restart).unwrap();
    monitor.applied(Some(SourcePosition(0)), None, None).unwrap();

    monitor.ingestion_failed(first.clone());
    let restart = monitor.prepare_driver_restart();
    monitor.ingestion_failed(first.clone());
    assert_eq!(monitor.driver_initialized(restart).unwrap_err(), first);
    let restart = monitor.prepare_driver_restart();
    monitor.ingestion_failed(Anomaly::fault("test/later-fault", "Later ingestion fault"));
    assert_eq!(monitor.driver_initialized(restart).unwrap_err(), first);
    assert_eq!(monitor.fault(), Some(first));
    assert_eq!(monitor.current().source_position, SourcePosition(0));

    monitor.driver_restarted();
    monitor.stopped();
    let restart = monitor.prepare_driver_restart();
    monitor.stopped();
    assert_eq!(monitor.driver_initialized(restart).unwrap_err(), crate::progress::stopped());
    let restart = monitor.prepare_driver_restart();
    monitor.driver_initialized(restart).unwrap();
    monitor.applied(Some(SourcePosition(1)), None, None).unwrap();
}

async fn placed_driver(replica: Arc<MemoryLog>, config: ReplicationConfig) -> (ReplicationHandle, ReplicationDriver) {
    let store = Arc::new(MemoryStore::default());
    let memory = MemoryBudget::new(1 << 28);
    let cache = Arc::new(BufferPool::new(store.clone(), 1 << 25));
    let logs = PartitionLogs::new(Arc::new(MemoryLog::new(1 << 20)), replica, StorageEpoch(0), StorageEpoch(0), CURRENT_STORAGE_VERSION, StorageEpoch(0),
        store, Arc::clone(&cache), Arc::clone(&memory)).unwrap();
    let recovered = crate::open_from_root(&logs, [7; 16], rtdb_index::catalog::PageCache::new(MemoryBudget::new(1 << 24)), TrieConfig::default(), rtdb_index::fold_meta::FoldMetaLimits::default(), rtdb_types::LineageKeys::for_tests(), crate::Replay::All, &CancellationToken::new()).await.unwrap();
    let progress = ProgressMonitor::new(recovered.progress.clone());
    let resolve = Arc::new(ResolveContext { footprint_grants: Default::default(), decision_clock: None, write_event_origins: false, owned_witness_scope: None, world_constraints: None, database: "xtdb".into(), storage: cache, memory, query_options: Default::default(), scan_accelerators: Default::default(),
        cancellation: CancellationToken::new(), default_tz: "UTC".into(), authorization: Arc::new(AllowRoles),
        execution_observer: None, tracer: None });
    ReplicationDriver::new(config, logs, recovered, progress, resolve, Arc::new(NoEffects), CancellationToken::new()).unwrap()
}

#[tokio::test]
async fn a_placed_writer_claims_without_an_election_wait_and_an_idle_term_appends_nothing() {
    let replica = Arc::new(MemoryLog::new(1 << 20));
    // A previous term exists, so the claim is not the first-ever one that ClaimWhenNoTermHasLed makes at once.
    replica.enqueue(raw(0, 1, 0, ReplicaBody::NoOp(proto::NoOp { src_msg_id: None, ..Default::default() })).payload, Timestamp(0)).await.unwrap().durable().await.unwrap();
    let config = ReplicationConfig { assertion_interval: Duration::from_secs(3600), claim_wait: Some(Duration::from_millis(10)), idle_heartbeat: false, ..Default::default() };
    let (handle, driver) = placed_driver(Arc::clone(&replica), config).await;
    let task = tokio::spawn(driver.run());
    let mut status = handle.watch_status();
    tokio::time::timeout(Duration::from_secs(5), status.wait_for(|status| matches!(status.role, Role::Leading(_)))).await
        .expect("the writer claims within the claim wait, not the hour-long election wait").unwrap();
    let after_claim = replica.latest().unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(replica.latest().unwrap(), after_claim, "an idle term without heartbeats appends nothing");
    handle.shutdown();
    task.await.unwrap().unwrap();
}







#[tokio::test]
async fn admission_claim_receipt_binds_the_stored_replica_slot_and_nonce() {
    use rtdb_fold::cursor::Cursor;
    use rtdb_storage::object_store::ReadReservation;
    use rtdb_types::kernel::{Epoch, DatabaseId, Pos};

    use super::{replay_frame::{KafkaReplayFrame, WriteStamp}, writer_session::append_claim};

    let f = fixture(ReplicationConfig::default(), 1 << 20).await;
    let cursor = Cursor::new(DatabaseId([1; 32]));
    let nonce = [3; 16];
    let expected = append_claim(&f.logs, &cursor, Epoch(1), nonce, Timestamp(10)).await.unwrap();
    let mut tail = f.logs.replica_replay(f.logs.replica_floor().unwrap()).await.unwrap();
    let head = tail.poll_head(Duration::ZERO).await.unwrap().unwrap();
    let reservation = ReadReservation::new(head.allocation_bound, f.memory.reserve(head.allocation_bound).unwrap());
    let record = tail.read_stored_head(head, reservation).await.unwrap();
    let replay = KafkaReplayFrame::decode(&record).unwrap();
    assert_eq!(expected.raw, Pos(1));
    assert_eq!(replay.at, expected.raw);
    assert_eq!(expected.stored, replay.stored);
    assert_eq!(replay.write_stamp(), Some(WriteStamp::Claim { term: Term(1), nonce }));
}

#[tokio::test]
async fn recovery_reads_a_bookmark_at_its_exact_stored_replica_position() {
    use rtdb_storage::log::stored_frame_digest;
    use rtdb_types::kernel::Pos;

    let f = fixture(ReplicationConfig::default(), 1 << 20).await;
    for payload in [b"first", b"later"] {
        f.replica.enqueue(Bytes::copy_from_slice(payload), Timestamp(10)).await.unwrap().durable().await.unwrap();
    }
    let reread = f.logs.read_kafka_replica_at(Pos(1), Duration::ZERO).await.unwrap();
    assert_eq!(reread.record.metadata.offset, LogOffset(0));
    assert_eq!(reread.digest, stored_frame_digest(b"first"));
    let not_present = f.logs.read_kafka_replica_at(Pos(3), Duration::ZERO).await.err().unwrap();
    assert_eq!(not_present.code, "rtdb.replication/missing-replay-frame");
}
