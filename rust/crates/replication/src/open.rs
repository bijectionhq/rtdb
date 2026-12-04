use std::sync::Arc;
use std::time::Duration;

use rtdb_columnar::MemoryBudget;
use rtdb_format::{
    database::proto::DatabaseConfig,
    envelope::{
        ReplicaBody, ReplicaFrame, ReplicaPeek, ReplicaPeekBody,
        barrier::Barrier,
        chained::{self, ChainedBody, ChainedReplicaFrame},
    },
};
use rtdb_index::{
    LiveIndex, PartitionState, PartitionValue, TableCatalog,
    catalog::{BoundedCatalog, pages::read::PageCache, root_name},
    fold_meta::{FoldMeta, FoldMetaLimits},
    head::HeadState,
};
use rtdb_storage::{
    Error as StorageError,
    log::{LogReplayTail, ReplayHead},
    object_store::ReadReservation,
    reclaim::names::legacy_database_id,
};
use rtdb_trie::TrieConfig;
use rtdb_types::{
    Anomaly, LineageKeys, ReplicaPosition, Result, SourcePosition, Term, TermSequence, TransactionKey, TxId,
    kernel::{RootPublish, Digest, Header, DatabaseId, ObjectRef, Pos},
};
use tokio_util::sync::CancellationToken;

use crate::logs::{PartitionReplay, ReplicaReplayStart, replica_decode_bound};
use crate::{AppliedProgress, PartitionLogs, TermFence, Verdict};

/// The first bounded catalog image codec.
pub(crate) const CATALOG_CODEC: u64 = 1;
const CATALOG_CODEC_UNSUPPORTED: &str = "rtdb/codec-unsupported";

pub(crate) fn require_catalog_codec(codec: u64) -> Result<()> {
    if codec == CATALOG_CODEC {
        return Ok(());
    }
    Err(Anomaly::unsupported(
        CATALOG_CODEC_UNSUPPORTED,
        format!("This reader cannot open catalog image codec {codec}"),
    ))
}

/// The newest `RootPublish` at or below the head when the database was opened, and where it was read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RootPublished {
    pub at: ReplicaPosition,
    pub term: Term,
    pub root_publish: RootPublish,
}

/// How far an open replays the retained log above its root.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Replay {
    /// Every retained record, and then whatever is appended: a database that may write or follow its writer.
    All,
    /// The records through this exact position, so a quarantined database serves the state just before the record it
    /// could not fold. The open installs the newest root published at or below it.
    Through(Pos),
}

/// A database opened from its catalog root, ready to replay the retained log.
pub struct RecoveredPartition {
    pub partition: Arc<PartitionState>,
    pub catalog: Arc<BoundedCatalog>,
    pub root_published: Option<RootPublished>,
    pub progress: AppliedProgress,
    pub fence: TermFence,
    replay_after: ReplicaPosition,
    replay_header: Option<Header>,
    replay_tail: Option<PreparedReplay>,
    replay_through: Option<ReplicaPosition>,
}

struct PreparedReplay {
    logs: Arc<PartitionLogs>,
    after: ReplicaPosition,
    tail: PartitionReplay,
}

impl RecoveredPartition {
    /// The secondary databases attached as of the installed root; the driver applies the replayed tail's operations
    /// through `DatabaseEffects` as it reads them.
    pub fn attached_databases(&self) -> Result<std::collections::BTreeMap<String, DatabaseConfig>> {
        Ok(self.partition.value().head()?.meta.attachments().attached_databases()
            .map(|(name, config)| (name.to_owned(), config.clone())).collect())
    }

    pub(crate) fn take_replay_tail(
        &mut self,
        logs: &Arc<PartitionLogs>,
        after: ReplicaPosition,
    ) -> Result<Option<PartitionReplay>> {
        let Some(prepared) = self.replay_tail.take() else {
            return Ok(None);
        };
        if !Arc::ptr_eq(&prepared.logs, logs) || prepared.after != after {
            return Err(invalid(
                "The prepared replica cursor belongs to a different log or root",
            ));
        }
        Ok(Some(prepared.tail))
    }

    /// Replay starts at the retained floor, which the leader trims through the previous publish.
    /// Transactions at or below the root's cut and kernel frames at or below its position are already in the root.
    pub(crate) fn replica_start(&self) -> ReplicaPosition {
        self.replay_after
    }

    pub(crate) fn replica_header(&self) -> Option<Header> {
        self.replay_header
    }

    /// The last replica position a `Replay::Through` open folds; `None` when it replays everything.
    pub(crate) fn replay_through(&self) -> Option<ReplicaPosition> {
        self.replay_through
    }

    /// Selects initial source progress for the configured log epoch while retaining persisted identities.
    pub fn with_source_floor(mut self, source_floor: SourcePosition) -> Self {
        self.progress.source_position = self.progress.source_position.max(source_floor);
        self
    }
}

/// Every open, follower catch-up and promotion: the newest `RootPublish` at or below the head,
/// `BoundedCatalog::install` of its root, then a replay cursor over the retained log.
///
/// The log is trimmed through the previous publish, so the scan for the newest one reads at most two flush intervals.
/// `lineage_keys` is the key of the database's lineage, which every iid it writes or reads is derived under.
#[allow(clippy::too_many_arguments)]
pub async fn open_from_root(
    logs: &Arc<PartitionLogs>,
    database_id: [u8; 16],
    cache: Arc<PageCache>,
    config: TrieConfig,
    limits: FoldMetaLimits,
    lineage_keys: LineageKeys,
    replay: Replay,
    cancellation: &CancellationToken,
) -> Result<RecoveredPartition> {
    let work = async {
        let kernel = legacy_database_id(uuid::Uuid::from_bytes(database_id));
        let retained = logs.retained_replica_start().await?;
        let after = retained.after;
        let observed = logs.latest_replica_position()?;
        let replay_through = match replay {
            Replay::All => None,
            Replay::Through(through) => {
                let head = kernel_prefix(observed, logs)?;
                if through > head {
                    return Err(recovery_head_regressed()
                        .with_context("observed-head", head.0.into())
                        .with_context("required-position", through.0.into()));
                }
                Some(logs.replica_position(through)?)
            }
        };
        let observed = recovery_head_at(after, observed, replay_through)?;
        let trimmed = after > logs.replica_floor()?;
        let replay_header = (!trimmed).then(|| Header {
            prev: rtdb_fold::digest::chain_seed(kernel),
            replay_from: None,
        });
        let (root_published, fence) = if after < observed {
            newest_publish(logs, retained, observed, replay_header, logs.memory()).await?
        } else if trimmed {
            return Err(missing_retained_publication());
        } else {
            (None, TermFence::from_boundary(Term(0), None)?)
        };
        // A root that cannot be installed is refused at its publication, so the caller quarantines the database.
        let published_at = root_published.as_ref().map(|root_published| kernel_position(root_published.at, logs)).transpose()?;
        let refuse = |error| match published_at { Some(at) => crate::quarantine::install_refused(at.0, error), None => error };
        let catalog = Arc::new(match &root_published {
            Some(root_published) => {
                let retained_through = kernel_prefix(after, logs)?;
                let through = root_published.root_publish.through;
                if through < retained_through {
                    return Err(Anomaly::fault(
                        "rtdb/log-regressed",
                        "The published root does not cover the retained log floor",
                    )
                    .with_context("published-through", through.0.into())
                    .with_context("retained-through", retained_through.0.into()));
                }
                require_catalog_codec(root_published.root_publish.codec)?;
                let root = root_of(kernel, &root_published.root_publish);
                let catalog = BoundedCatalog::install(root, logs.store(), lineage_keys.object_names().clone(), cache).await.map_err(refuse)?;
                validate_open_image(
                    &catalog,
                    root,
                    kernel_position(root_published.at, logs)?,
                    &root_published.root_publish,
                ).map_err(refuse)?;
                catalog
            }
            None => BoundedCatalog::empty(
                kernel,
                TableCatalog::default().with_system_tables()?,
                logs.store(),
                lineage_keys.object_names().clone(),
                cache,
            ),
        });
        let meta = Arc::new(if root_published.is_some() {
            catalog
                .fold_meta()
                .and_then(|meta| meta.ok_or_else(|| invalid("The published catalog has no Fold metadata")))
                .map_err(refuse)?
        } else {
            FoldMeta::new(database_id)
        }.with_limits(limits));
        // A rootless scan checks the format floor before accepting a state-changing record.
        if root_published.is_some() { rtdb_format::require_format(meta.format_floor())?; }
        let flushed = root_published
            .as_ref()
            .map(|root_published| root_cut(&meta, database_id, &root_published.root_publish))
            .transpose()
            .map_err(refuse)?;
        let head = HeadState::from_parts(
            catalog.as_ref().clone(),
            meta,
            LiveIndex::new(flushed, config),
            lineage_keys.clone(),
        ).map_err(refuse)?;
        let partition = Arc::new(PartitionState::new(PartitionValue::loaded(
            head.snapshot.trie_catalog().clone(),
            catalog.table_catalog().as_ref().clone(),
            flushed,
            config,
            lineage_keys,
        )));
        partition.install_head(
            Arc::clone(&head.catalog),
            Arc::clone(&head.meta),
            Arc::clone(head.snapshot.trie_catalog_ref()),
        );
        let progress = AppliedProgress {
            source_position: installed_source_position(
                logs.source_floor()?,
                root_published.as_ref().map(|_| catalog.fold().intake_hw),
            )?,
            tx_key: flushed,
            latest_result: None,
            external_token: None,
        };
        let mut recovered = RecoveredPartition {
            partition,
            catalog,
            root_published,
            progress,
            fence,
            replay_after: after,
            replay_header,
            replay_tail: None,
            replay_through,
        };
        if after < observed {
            recovered.replay_tail = logs.recovery_tail(after).await?.map(|tail| PreparedReplay {
                logs: Arc::clone(logs),
                after,
                tail,
            });
        }
        Ok(recovered)
    };
    cancellation
        .run_until_cancelled(work)
        .await
        .ok_or_else(crate::progress::cancelled)?
}

fn recovery_head_at(
    after: ReplicaPosition,
    observed: ReplicaPosition,
    requested: Option<ReplicaPosition>,
) -> Result<ReplicaPosition> {
    if observed < after || requested.is_some_and(|through| through > observed) {
        return Err(recovery_head_regressed()
        .with_context("observed-head", observed.0.into())
        .with_context("required-position", requested.unwrap_or(after).max(after).0.into()));
    }
    if requested.is_some_and(|through| through < after) {
        return Err(invalid("The replay bound precedes the retained log"));
    }
    Ok(requested.unwrap_or(observed))
}

fn recovery_head_regressed() -> Anomaly {
    Anomaly::fault(
        "rtdb/log-regressed",
        "The observed replica head does not cover the required recovery position",
    )
}

fn installed_source_position(
    floor: SourcePosition,
    intake_high_watermark: Option<u64>,
) -> Result<SourcePosition> {
    let Some(watermark) = intake_high_watermark else {
        return Ok(floor);
    };
    let watermark = i64::try_from(watermark)
        .map(SourcePosition)
        .map_err(|_| invalid("The intake watermark exceeds the source log"))?;
    Ok(watermark.max(floor))
}

fn validate_open_image(
    catalog: &BoundedCatalog,
    root: ObjectRef,
    published_at: Pos,
    root_publication: &RootPublish,
) -> Result<()> {
    if root_publication.through >= published_at
        || root.name != root_name(catalog.database_id(), root_publication.through)
        || catalog.at() >= published_at
    {
        return Err(invalid("The catalog top page has a different position"));
    }
    if catalog.top_digest()? != root_publication.root {
        return Err(invalid("The decoded catalog top page differs from the published root"));
    }
    if catalog.fold_digest()? != root_publication.fold {
        return Err(invalid(
            "The catalog differs from the published Fold digest",
        ));
    }
    if catalog.fold().t_through != root_publication.t_through.0 {
        return Err(invalid("The catalog time differs from the published time"));
    }
    if !catalog.image_complete(root_publication.through) {
        return Err(invalid("The catalog does not cover the published cut"));
    }
    Ok(())
}

/// The top page a publish names: the catalog database id's page for the published position.
pub(crate) fn root_of(database_id: DatabaseId, root_publish: &RootPublish) -> ObjectRef {
    ObjectRef { name: root_name(database_id, root_publish.through), digest: root_publish.root }
}

/// The transaction cut named by both the image and the publication.
fn root_cut(meta: &FoldMeta, database_id: [u8; 16], root_publish: &RootPublish) -> Result<TransactionKey> {
    let cut = meta.head();
    if cut.basis.database_id() != database_id
        || cut.basis.position() != root_publish.through.0
        || cut.system_time != root_publish.t_through
    {
        return Err(invalid("The Fold metadata has a different cut"));
    }
    let tx_id = i64::try_from(root_publish.through.0)
        .map_err(|_| invalid("The published cut exceeds the replica log"))?;
    Ok(TransactionKey {
        tx_id: TxId(tx_id),
        system_time: cut.system_time,
    })
}

async fn newest_publish(
    logs: &PartitionLogs,
    retained: ReplicaReplayStart,
    head: ReplicaPosition,
    start: Option<Header>,
    memory: &Arc<MemoryBudget>,
) -> Result<(Option<RootPublished>, TermFence)> {
    let after = retained.after;
    let mut replay = logs.replica_replay(after).await?;
    let mut newest = None;
    let mut read = after;
    let mut fence = TermFence::from_boundary(Term(0), None)?;
    let mut scan_fence = fence.clone();
    let mut previous_header = start;
    let mut awaiting_format = start.is_some() && rtdb_format::require_format(0).is_err();
    while read < head {
        let needs_anchor = start.is_none() && read == after;
        let previous = read;
        let next = recovery_head(replay.as_mut()).await?;
        if ReplicaPosition::from_epoch_offset(logs.replica_epoch, next.metadata.offset.0)? > head {
            return Err(Anomaly::fault("rtdb/log-regressed", "The retained scan skipped its required last record"));
        }

        let reservation = memory.reserve(next.allocation_bound)?;
        let stored = replay
            .read_stored_head(
                next,
                ReadReservation::new(next.allocation_bound, reservation),
            )
            .await?;
        let record = stored.record;
        if record.metadata != next.metadata || record.payload.len() != next.payload_len {
            return Err(invalid(
                "The replay provider replaced the prepared replica frame",
            ));
        }
        read = ReplicaPosition::from_epoch_offset(logs.replica_epoch, record.metadata.offset.0)?;
        if read <= previous {
            return Err(invalid("The retained replica scan did not advance"));
        }
        if read > head {
            return Err(invalid(
                "The retained scan passed the observed replica head",
            ));
        }
        if needs_anchor && record.metadata.offset != retained.first {
            return Err(missing_retained_publication());
        }
        if chained::decode_header(&record.payload).is_err() {
            if needs_anchor {
                return Err(missing_retained_publication());
            }
            let selector = stored.authenticated.map(|frame| frame.header.coordinate);
            if let Some(barrier) = Barrier::decode(&record.payload)? {
                if selector.is_some_and(|selector| !barrier.matches_selector(selector)) {
                    return Err(invalid("The barrier disagrees with the authenticated selector"));
                }
                continue;
            }
            let (term, sequence, empty) = match ReplicaPeek::read(&record.payload) {
                Some(frame) => (frame.term, frame.term_sequence, matches!(frame.body, ReplicaPeekBody::NoOp(None))),
                None => {
                    let _decode = memory.reserve(replica_decode_bound(record.payload.len())?)?;
                    let frame = ReplicaFrame::decode_bytes(record.payload)?;
                    let empty = matches!(frame.message, Some(ReplicaBody::NoOp(noop)) if noop == Default::default());
                    (frame.term, frame.term_sequence, empty)
                }
            };
            if selector.is_some_and(|selector| !selector.matches_replica(term, sequence)) {
                return Err(invalid("The replica record disagrees with the authenticated selector"));
            }
            if scan_fence.admit(term, sequence)?.verdict == Verdict::Apply && awaiting_format && !empty {
                rtdb_format::require_format(0)?;
            }
            continue;
        }
        let _decode = memory.reserve(replica_decode_bound(record.payload.len())?)?;
        let frame = ChainedReplicaFrame::decode(record.payload.clone())?;
        if let Some(authenticated) = stored.authenticated
            && !frame.matches_replica_selector(authenticated.header.coordinate)
        {
            return Err(invalid(
                "The publication disagrees with the authenticated selector",
            ));
        }
        if needs_anchor {
            if frame.term.0 <= 0 || !matches!(&frame.body, ChainedBody::RootPublish(_)) {
                return Err(missing_retained_publication());
            }
            fence = TermFence::from_boundary(frame.term, Some(TermSequence(frame.sequence.0 - 1)))?;
            scan_fence = fence.clone();
        }
        if scan_fence.admit(frame.term, Some(frame.sequence))?.verdict != Verdict::Apply {
            continue;
        }
        previous_header = Some(link_header(previous_header, &frame, kernel_position(read, logs)?, stored.digest)?);
        match frame.body {
            ChainedBody::FormatFloor { version } => {
                rtdb_format::require_format(version)?;
                awaiting_format = false;
            }
            ChainedBody::Claim(_) => {}
            ChainedBody::Replica(ReplicaBody::NoOp(noop)) if noop == Default::default() => {}
            _ if awaiting_format => rtdb_format::require_format(0)?,
            ChainedBody::RootPublish(root_publish) => newest = Some(RootPublished { at: read, term: frame.term, root_publish }),
            _ => {}
        }
    }
    Ok((newest, fence))
}

pub(crate) fn link_header(previous: Option<Header>, frame: &ChainedReplicaFrame, at: Pos, stored: Digest) -> Result<Header> {
    let root_publication = matches!(&frame.body, ChainedBody::RootPublish(_)).then_some(at);
    link_stored_frame(previous, frame.header, root_publication, stored)
}

pub(crate) fn link_stored_frame(previous: Option<Header>, header: Header, root_publication: Option<Pos>, stored: Digest) -> Result<Header> {
    if previous.is_some_and(|expected| expected != header) {
        return Err(Anomaly::fault(
            "rtdb/log-regressed",
            "The kernel frame disagrees with the stored predecessor or replay pointer",
        ));
    }
    Ok(Header {
        prev: rtdb_fold::digest::chain_link(header.prev, stored),
        replay_from: root_publication.or(header.replay_from),
    })
}

fn missing_retained_publication() -> Anomaly {
    invalid("The retained replica log has no recovery publication at its floor")
}

async fn recovery_head(replay: &mut dyn LogReplayTail) -> Result<ReplayHead> {
    loop {
        match replay.poll_head(Duration::from_millis(100)).await {
            Err(StorageError::LogFetchPending { .. }) => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Ok(Some(head)) => return Ok(head),
            Ok(None) => return Err(invalid("The retained scan ended before the observed replica head")),
            Err(error) => return Err(error.into()),
        }
    }
}

/// The kernel position of a replica record.
pub(crate) fn kernel_position(position: ReplicaPosition, logs: &PartitionLogs) -> Result<Pos> {
    let at = logs.kernel_position(position)?;
    if at == Pos(0) {
        return Err(invalid("The replica position precedes the log"));
    }
    Ok(at)
}

pub(crate) fn kernel_prefix(position: ReplicaPosition, logs: &PartitionLogs) -> Result<Pos> {
    if position == logs.replica_floor()? {
        return Ok(Pos(0));
    }
    kernel_position(position, logs)
}

fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::fault("rtdb.replication/invalid-root", message)
}

#[cfg(test)]
mod tests {
    use rtdb_index::catalog::{CatalogEvent, FoldImage};
    use rtdb_storage::{MemoryStore, ObjectStore};
    use rtdb_types::{TableRef, Timestamp};

    use super::*;

    #[test]
    fn recovery_open_refuses_a_bound_above_the_observed_head() {
        let after = ReplicaPosition(5);
        let head = ReplicaPosition(9);
        let requested = ReplicaPosition(10);
        let refused = recovery_head_at(after, head, Some(requested)).unwrap_err();
        assert_eq!(refused.code, "rtdb/log-regressed");
        assert_eq!(refused.context["observed-head"].as_i64(), Some(9));
        assert_eq!(refused.context["required-position"].as_i64(), Some(10));
        assert_eq!(recovery_head_at(after, head, Some(after)).unwrap(), after);
        assert_eq!(recovery_head_at(after, head, None).unwrap(), head);
    }

    #[tokio::test]
    async fn recovery_open_waits_for_a_retained_frame_the_provider_has_observed() {
        use rtdb_storage::log::{LogMetadata, LogOffset, LogRecord};

        struct LaggedTail {
            head: ReplayHead,
            delayed: bool,
        }

        #[async_trait::async_trait]
        impl LogReplayTail for LaggedTail {
            async fn poll_head(&mut self, timeout: Duration) -> rtdb_storage::Result<Option<ReplayHead>> {
                assert!(!timeout.is_zero());
                if std::mem::replace(&mut self.delayed, false) {
                    return Err(StorageError::LogFetchPending { requested: 0, tip: 0 });
                }
                Ok(Some(self.head))
            }

            async fn read_head(&mut self, _: ReplayHead, _: ReadReservation) -> rtdb_storage::Result<LogRecord> {
                panic!("a head is prepared before it is read")
            }
        }

        let head = ReplayHead {
            metadata: LogMetadata { offset: LogOffset(0), timestamp: Timestamp(42) },
            payload_len: 32,
            allocation_bound: 64,
        };
        let mut tail = LaggedTail { head, delayed: true };
        assert_eq!(recovery_head(&mut tail).await.unwrap(), head);
        assert!(!tail.delayed);
    }

    #[tokio::test]
    async fn recovery_open_refuses_a_trimmed_log_without_a_retained_publication() {
        use bytes::Bytes;
        use rtdb_storage::{
            cache::BufferPool,
            log::{Log, LogOffset, MemoryLog},
        };
        use rtdb_types::StorageEpoch;

        let replica = Arc::new(MemoryLog::new(1 << 20));
        for message in [
            Bytes::from_static(b"trimmed"),
            Bytes::from_static(b"retained"),
        ] {
            replica
                .enqueue(message, Timestamp(17))
                .await
                .unwrap()
                .durable()
                .await
                .unwrap();
        }
        replica.truncate_before(LogOffset(1)).unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let cache = Arc::new(BufferPool::new(Arc::clone(&store), 1 << 20));
        let logs = PartitionLogs::new(
            Arc::new(MemoryLog::new(1 << 20)),
            replica,
            StorageEpoch(0),
            StorageEpoch(0),
            rtdb_format::keys::CURRENT_STORAGE_VERSION,
            StorageEpoch(0),
            store,
            cache,
            MemoryBudget::new(1 << 20),
        )
        .unwrap();
        let start = logs.retained_replica_start().await.unwrap();
        assert_eq!(start.after, ReplicaPosition(0));
        assert_eq!(start.first, LogOffset(1));
        let error = open_from_root(
            &logs,
            [3; 16],
            PageCache::new(MemoryBudget::new(1 << 20)),
            TrieConfig::default(),
            FoldMetaLimits::default(),
            LineageKeys::for_tests(),
            Replay::All,
            &CancellationToken::new(),
        )
        .await
        .err()
        .unwrap();
        assert_eq!(
            error.message.as_deref(),
            Some("The retained replica log has no recovery publication at its floor")
        );
    }

    #[tokio::test]
    async fn recovery_open_rejects_a_root_below_the_retained_prefix() {
        use bytes::Bytes;
        use rtdb_storage::{
            cache::BufferPool,
            log::{Log, LogOffset, MemoryLog},
        };
        use rtdb_types::StorageEpoch;

        let replica = Arc::new(MemoryLog::new(1 << 20));
        for _ in 0..2 {
            replica
                .enqueue(Bytes::from_static(b"trimmed"), Timestamp(41))
                .await
                .unwrap()
                .durable()
                .await
                .unwrap();
        }
        let publication = ChainedReplicaFrame {
            header: Header {
                prev: [3; 32],
                replay_from: None,
            },
            term: Term(2),
            sequence: TermSequence(3),
            body: ChainedBody::RootPublish(RootPublish {
                through: Pos(1),
                root: [1; 32],
                codec: CATALOG_CODEC,
                chain: [2; 32],
                fold: [3; 32],
                t_through: Timestamp(41),
            }),
        }
        .encode()
        .unwrap();
        replica
            .enqueue(publication.into(), Timestamp(42))
            .await
            .unwrap()
            .durable()
            .await
            .unwrap();
        replica.truncate_before(LogOffset(2)).unwrap();

        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let buffers = Arc::new(BufferPool::new(Arc::clone(&store), 1 << 20));
        let memory = MemoryBudget::new(1 << 20);
        let logs = PartitionLogs::new(
            Arc::new(MemoryLog::new(1 << 20)),
            replica,
            StorageEpoch(0),
            StorageEpoch(0),
            rtdb_format::keys::CURRENT_STORAGE_VERSION,
            StorageEpoch(0),
            store,
            buffers,
            Arc::clone(&memory),
        )
        .unwrap();
        let refused = open_from_root(
            &logs,
            [3; 16],
            PageCache::new(memory),
            TrieConfig::default(),
            FoldMetaLimits::default(),
            LineageKeys::for_tests(),
            Replay::All,
            &CancellationToken::new(),
        )
        .await
        .err()
        .unwrap();
        assert_eq!(refused.code, "rtdb/log-regressed");
        assert_eq!(refused.context["published-through"].as_i64(), Some(1));
        assert_eq!(refused.context["retained-through"].as_i64(), Some(2));
    }

    #[tokio::test]
    async fn recovery_open_seeds_admission_from_the_first_retained_publication() {
        use rtdb_storage::{
            cache::BufferPool,
            log::{Log, LogOffset, MemoryLog},
        };
        use rtdb_types::{StorageEpoch, kernel::Header};

        let replica = Arc::new(MemoryLog::new(1 << 20));
        let frame = |header, through, term, sequence| ChainedReplicaFrame {
            header,
            term,
            sequence,
            body: ChainedBody::RootPublish(RootPublish {
                through,
                root: [1; 32],
                codec: 1,
                chain: [2; 32],
                fold: [3; 32],
                t_through: Timestamp(42),
            }),
        }.encode().unwrap();
        let first = Header { prev: [0; 32], replay_from: None };
        let anchor = frame(first, Pos(1), Term(2), TermSequence(3));
        let after_anchor = Header {
            prev: rtdb_fold::digest::chain_link(first.prev, rtdb_fold::digest::stored_frame_digest(&anchor)),
            replay_from: Some(Pos(2)),
        };
        let claim = ChainedReplicaFrame {
            header: after_anchor,
            term: Term(3),
            sequence: TermSequence(0),
            body: ChainedBody::Claim([4; 16]),
        }.encode().unwrap();
        let after_claim = Header {
            prev: rtdb_fold::digest::chain_link(after_anchor.prev, rtdb_fold::digest::stored_frame_digest(&claim)),
            replay_from: Some(Pos(2)),
        };
        for bytes in [
            bytes::Bytes::from_static(b"trimmed"),
            anchor.into(),
            claim.into(),
            frame(after_claim, Pos(1), Term(3), TermSequence(1)).into(),
            frame(first, Pos(2), Term(2), TermSequence(4)).into(),
        ] {
            replica.enqueue(bytes, Timestamp(42)).await.unwrap().durable().await.unwrap();
        }
        replica.truncate_before(LogOffset(1)).unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let cache = Arc::new(BufferPool::new(Arc::clone(&store), 1 << 20));
        let logs = PartitionLogs::new(
            Arc::new(MemoryLog::new(1 << 20)),
            replica.clone(),
            StorageEpoch(0),
            StorageEpoch(0),
            rtdb_format::keys::CURRENT_STORAGE_VERSION,
            StorageEpoch(0),
            store,
            cache,
            MemoryBudget::new(1 << 20),
        ).unwrap();
        let (newest, mut admission) = newest_publish(
            &logs,
            logs.retained_replica_start().await.unwrap(),
            logs.latest_replica_position().unwrap(),
            None,
            logs.memory(),
        ).await.unwrap();
        let newest = newest.unwrap();
        assert_eq!(newest.term, Term(3));
        assert_eq!(newest.root_publish.through, Pos(1));
        assert_eq!(admission.highest_term(), Term(2));
        assert_eq!(admission.position(), crate::TermPosition::Expecting(TermSequence(3)));
        assert_eq!(admission.admit(Term(2), Some(TermSequence(3))).unwrap().verdict, crate::Verdict::Apply);

        replica.enqueue(frame(first, Pos(2), Term(3), TermSequence(2)).into(), Timestamp(43))
            .await.unwrap().durable().await.unwrap();
        let refused = newest_publish(
            &logs,
            logs.retained_replica_start().await.unwrap(),
            logs.latest_replica_position().unwrap(),
            None,
            logs.memory(),
        ).await.err().unwrap();
        assert_eq!(refused.code, "rtdb/log-regressed");
    }

    #[tokio::test]
    async fn recovery_open_uses_the_retained_local_record_offset() {
        use bytes::Bytes;
        use rtdb_storage::{
            cache::BufferPool,
            log::{
                AppendReceipt, LocalLog, LocalLogOptions, Log, LogOffset, LogRange, LogRecord,
                LogTail, MemoryLog, RetainedReplayStart,
            },
        };
        use rtdb_types::StorageEpoch;

        struct RetainedLocal {
            log: Arc<LocalLog>,
            start: RetainedReplayStart,
        }

        #[async_trait::async_trait]
        impl Log for RetainedLocal {
            async fn enqueue(
                &self,
                payload: Bytes,
                timestamp: Timestamp,
            ) -> rtdb_storage::Result<AppendReceipt> {
                self.log.enqueue(payload, timestamp).await
            }
            fn latest(&self) -> rtdb_storage::Result<LogOffset> {
                Log::latest(self.log.as_ref())
            }
            fn position_at_offset(&self, offset: LogOffset) -> rtdb_storage::Result<Pos> {
                self.log.position_at_offset(offset)
            }
            async fn retained_replay_start(
                &self,
            ) -> rtdb_storage::Result<Option<RetainedReplayStart>> {
                Ok(Some(self.start))
            }
            async fn tail(&self, after: LogOffset) -> rtdb_storage::Result<Box<dyn LogTail>> {
                self.log.tail(after).await
            }
            async fn range(
                &self,
                from: LogOffset,
                to: LogOffset,
            ) -> rtdb_storage::Result<Box<dyn LogRange>> {
                self.log.range(from, to).await
            }
            async fn read_range(
                &self,
                from: LogOffset,
                to: LogOffset,
            ) -> rtdb_storage::Result<Vec<LogRecord>> {
                self.log.read_range(from, to).await
            }
        }

        let directory = tempfile::tempdir().unwrap();
        let (log, writer) = LocalLog::open(
            directory.path().join("replica.log"),
            LocalLogOptions {
                maximum_message_bytes: 4096,
                queue_capacity: 2,
            },
        )
        .unwrap();
        let cancel = CancellationToken::new();
        let worker = tokio::spawn(writer.run(cancel.clone()));
        let previous = log
            .enqueue(Bytes::from_static(b"previous frame"), Timestamp(41))
            .await
            .unwrap()
            .durable()
            .await
            .unwrap();
        let publish = RootPublish {
            through: Pos(1),
            root: [1; 32],
            codec: CATALOG_CODEC,
            chain: [2; 32],
            fold: [3; 32],
            t_through: Timestamp(41),
        };
        let frame = ChainedReplicaFrame {
            header: Header {
                prev: [3; 32],
                replay_from: None,
            },
            term: Term(2),
            sequence: TermSequence(3),
            body: ChainedBody::RootPublish(publish.clone()),
        }
        .encode()
        .unwrap();
        let first = log
            .enqueue(frame.into(), Timestamp(42))
            .await
            .unwrap()
            .durable()
            .await
            .unwrap();
        assert!(first.offset.0 > previous.offset.0 + 1);

        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let cache = Arc::new(BufferPool::new(Arc::clone(&store), 1 << 20));
        let logs = PartitionLogs::new(
            Arc::new(MemoryLog::new(1 << 20)),
            Arc::new(RetainedLocal {
                log,
                start: RetainedReplayStart {
                    after: previous.offset,
                    first: first.offset,
                },
            }),
            StorageEpoch(0),
            StorageEpoch(0),
            rtdb_format::keys::CURRENT_STORAGE_VERSION,
            StorageEpoch(0),
            store,
            cache,
            MemoryBudget::new(1 << 20),
        )
        .unwrap();
        let retained = logs.retained_replica_start().await.unwrap();
        let observed = logs.latest_replica_position().unwrap();
        let (opened, _) = newest_publish(&logs, retained, observed, None, logs.memory())
            .await
            .unwrap();
        assert_eq!(opened.unwrap().root_publish, publish);

        let substituted = ReplicaReplayStart {
            first: LogOffset(retained.first.0 + 1),
            ..retained
        };
        let refused = newest_publish(&logs, substituted, observed, None, logs.memory())
            .await
            .err()
            .unwrap();
        assert_eq!(
            refused.message.as_deref(),
            Some("The retained replica log has no recovery publication at its floor")
        );
        cancel.cancel();
        worker.await.unwrap().unwrap();
    }

    #[test]
    fn recovery_open_without_an_image_keeps_the_first_source_record() {
        let floor = SourcePosition(-1);
        assert_eq!(installed_source_position(floor, None).unwrap(), floor);
        assert_eq!(
            installed_source_position(floor, Some(0)).unwrap(),
            SourcePosition(0)
        );
        assert_eq!(
            installed_source_position(SourcePosition(5), Some(0)).unwrap(),
            SourcePosition(5)
        );
        assert!(installed_source_position(floor, Some(u64::MAX)).is_err());
    }

    #[tokio::test]
    async fn fold_clock_independence_installs_only_the_published_root_and_its_recorded_time() {
        use rtdb_format::{envelope::{ReplicaBody, ReplicaEnvelope}, log::proto};
        use rtdb_storage::{cache::BufferPool, log::{Log, MemoryLog}};
        use rtdb_types::{StorageEpoch, rtdb_v1::Basis};

        let database_id = [3; 16];
        let kernel = legacy_database_id(uuid::Uuid::from_bytes(database_id));
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let memory = MemoryBudget::new(1 << 20);
        let cache = Arc::new(BufferPool::new(Arc::clone(&store), 1 << 20));
        let pages = PageCache::new(Arc::clone(&memory));
        let replica = Arc::new(MemoryLog::new(1 << 20));
        let epoch = StorageEpoch(0);
        let logs = PartitionLogs::new(
            Arc::new(MemoryLog::new(1 << 20)), replica.clone(), epoch, epoch,
            rtdb_format::keys::CURRENT_STORAGE_VERSION, epoch, Arc::clone(&store), cache, Arc::clone(&memory),
        ).unwrap();
        let through = Pos(3);
        let recorded_time = Timestamp(i64::MAX - 1);
        let meta = FoldMeta::new(database_id).raise_format_floor(rtdb_format::FORMAT_VERSION).advance(rtdb_index::Cut {
            basis: Basis::new(database_id, through.0), system_time: recorded_time,
        }).unwrap();
        let empty = BoundedCatalog::empty(kernel, TableCatalog::default(), &store, rtdb_types::ObjectNameKey::for_tests(), Arc::clone(&pages));
        let candidate = empty.with_fold(FoldImage { t_through: recorded_time.0, ..Default::default() })
            .with_fold_meta(&meta).unwrap();
        let (root, _) = crate::flush::write_root(&candidate, &empty, through, &store).await.unwrap();
        let claim = ReplicaEnvelope { term: Term(1), term_sequence: Some(TermSequence(0)), message: ReplicaBody::NoOp(Default::default()) };
        replica.enqueue(claim.encode().into(), Timestamp(7)).await.unwrap().durable().await.unwrap();
        let seed = rtdb_fold::digest::chain_seed(kernel);
        let floor = ChainedReplicaFrame {
            header: Header { prev: seed, replay_from: None },
            term: Term(1), sequence: TermSequence(1),
            body: ChainedBody::FormatFloor { version: rtdb_format::FORMAT_VERSION },
        }.encode().unwrap();
        let chain = rtdb_fold::digest::chain_link(seed, rtdb_fold::digest::stored_frame_digest(&floor));
        replica.enqueue(floor.into(), Timestamp(7)).await.unwrap().durable().await.unwrap();
        let transaction = ReplicaEnvelope {
            term: Term(1), term_sequence: Some(TermSequence(2)),
            message: ReplicaBody::ResolvedTx(proto::ResolvedTx {
                tx_id: Some(3), src_msg_id: Some(0), committed: Some(true),
                system_time_micros: Some(recorded_time.0), ..Default::default()
            }),
        };
        replica.enqueue(transaction.encode().into(), Timestamp(7)).await.unwrap().durable().await.unwrap();
        let cancel = CancellationToken::new();
        let reopen = |cache| open_from_root(&logs, database_id, cache, TrieConfig::default(), FoldMetaLimits::default(), LineageKeys::for_tests(), Replay::All, &cancel);
        let before_publish = reopen(Arc::clone(&pages)).await.unwrap();
        assert!(before_publish.root_published.is_none());
        assert!(before_publish.progress.tx_key.is_none());

        let frame = ChainedReplicaFrame {
            header: Header { prev: chain, replay_from: None },
            term: Term(1), sequence: TermSequence(3),
            body: ChainedBody::RootPublish(RootPublish {
                through, root: root.digest, codec: 1, chain,
                fold: candidate.fold_digest().unwrap(), t_through: recorded_time,
            }),
        };
        let frame = frame.encode().unwrap();
        let stored = rtdb_fold::digest::stored_frame_digest(&frame);
        replica.enqueue(frame.into(), Timestamp(8)).await.unwrap().durable().await.unwrap();
        let first = reopen(pages).await.unwrap();
        let clean_cache = PageCache::new(MemoryBudget::new(1 << 20));
        let second = reopen(clean_cache).await.unwrap();
        let key = TransactionKey { tx_id: TxId(3), system_time: recorded_time };
        assert_eq!(first.progress.tx_key, Some(key));
        assert_eq!(second.progress.tx_key, Some(key));
        assert_eq!(first.root_published, second.root_published);
        assert_eq!(first.catalog.top_digest().unwrap(), root.digest);

        let root_published = second.root_published.unwrap();
        let unsupported = ChainedReplicaFrame {
            header: Header {
                prev: rtdb_fold::digest::chain_link(chain, stored),
                replay_from: Some(Pos(4)),
            },
            term: Term(1),
            sequence: TermSequence(4),
            body: ChainedBody::RootPublish(RootPublish { codec: CATALOG_CODEC + 1, ..root_published.root_publish }),
        };
        replica.enqueue(unsupported.encode().unwrap().into(), Timestamp(9)).await.unwrap().durable().await.unwrap();
        let error = reopen(PageCache::new(MemoryBudget::new(1 << 20))).await.err().unwrap();
        assert_eq!(error.code, CATALOG_CODEC_UNSUPPORTED);
    }

    #[tokio::test]
    async fn recovery_open_refuses_a_state_changing_record_before_the_format_floor() {
        use rtdb_format::envelope::ReplicaEnvelope;
        use rtdb_storage::{cache::BufferPool, log::{Log, MemoryLog}};
        use rtdb_types::{StorageEpoch, Timestamp};

        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let memory = MemoryBudget::new(1 << 20);
        let cache = Arc::new(BufferPool::new(Arc::clone(&store), 1 << 20));
        let replica = Arc::new(MemoryLog::new(1 << 20));
        let epoch = StorageEpoch(0);
        let logs = PartitionLogs::new(
            Arc::new(MemoryLog::new(1 << 20)), replica.clone(), epoch, epoch,
            rtdb_format::keys::CURRENT_STORAGE_VERSION, epoch, store, cache, Arc::clone(&memory),
        ).unwrap();
        let cancel = CancellationToken::new();
        let reopen = || open_from_root(
            &logs, [3; 16], PageCache::new(Arc::clone(&memory)), TrieConfig::default(),
            FoldMetaLimits::default(), LineageKeys::for_tests(), Replay::All, &cancel,
        );
        let claim = ReplicaEnvelope {
            term: Term(1), term_sequence: Some(TermSequence(0)),
            message: ReplicaBody::NoOp(Default::default()),
        };
        replica.enqueue(claim.encode().into(), Timestamp(5)).await.unwrap().durable().await.unwrap();
        assert!(reopen().await.unwrap().root_published.is_none());

        let intake = ReplicaEnvelope {
            term: Term(1), term_sequence: Some(TermSequence(1)),
            message: ReplicaBody::NoOp(rtdb_format::log::proto::NoOp { src_msg_id: Some(0), ..Default::default() }),
        };
        replica.enqueue(intake.encode().into(), Timestamp(6)).await.unwrap().durable().await.unwrap();
        assert_eq!(reopen().await.err().unwrap().code, rtdb_format::FORMAT_BELOW_FLOOR);
    }

    #[tokio::test]
    async fn recovery_open_requires_the_authenticated_time_and_complete_catalog_cut() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let empty = BoundedCatalog::empty(
            DatabaseId([3; 32]),
            TableCatalog::default(),
            &store,
            rtdb_types::ObjectNameKey::for_tests(),
            PageCache::new(MemoryBudget::new(1 << 20)),
        );
        let at = Pos(1);
        let mut root_publication = RootPublish {
            through: at,
            root: [0; 32],
            codec: 1,
            chain: [0; 32],
            fold: [0; 32],
            t_through: Timestamp(42),
        };
        let database_id = [3; 16];
        let meta = FoldMeta::new(database_id)
            .advance(rtdb_index::Cut {
                basis: rtdb_types::rtdb_v1::Basis::new(database_id, at.0),
                system_time: Timestamp(42),
            })
            .unwrap();
        let complete = empty
            .step(at, &CatalogEvent::Floor(Pos(0)))
            .unwrap()
            .with_fold(FoldImage {
                t_through: 42,
                ..FoldImage::default()
            })
            .with_fold_meta(&meta)
            .unwrap();
        let (root, written) = crate::flush::write_root(&complete, &empty, at, &store)
            .await
            .unwrap();
        root_publication.root = root.digest;
        root_publication.fold = written.fold_digest().unwrap();
        assert_eq!(root_of(empty.database_id(), &root_publication), root);
        let names = rtdb_types::ObjectNameKey::for_tests();
        let object = rtdb_index::catalog::pages::root_key(&root, &names).unwrap();
        let damaged: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        damaged
            .put(&object, bytes::Bytes::from_static(b"substituted catalog root"))
            .await
            .unwrap();
        let error = BoundedCatalog::install(
            root, &damaged, names.clone(), PageCache::new(MemoryBudget::new(1 << 20)),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "rtdb.storage/corrupt-unit");
        let installed = BoundedCatalog::install(root, &store, names, PageCache::new(MemoryBudget::new(1 << 20)))
            .await
            .unwrap();
        validate_open_image(&installed, root, Pos(2), &root_publication).unwrap();
        let future_cut = RootPublish { through: Pos(2), ..root_publication.clone() };
        let future_root = root_of(installed.database_id(), &future_cut);
        assert!(validate_open_image(&installed, future_root, Pos(2), &future_cut).is_err());
        let substituted = RootPublish { root: [0x25; 32], ..root_publication.clone() };
        let substituted_root = root_of(installed.database_id(), &substituted);
        let error = validate_open_image(&installed, substituted_root, Pos(2), &substituted).unwrap_err();
        assert_eq!(error.message.as_deref(), Some("The decoded catalog top page differs from the published root"));
        let recovered = installed.fold_meta().unwrap().unwrap();
        assert_eq!(
            root_cut(&recovered, database_id, &root_publication).unwrap(),
            TransactionKey {
                tx_id: TxId(1),
                system_time: Timestamp(42)
            },
        );
        assert!(root_cut(&recovered, [9; 16], &root_publication).is_err());
        assert!(root_cut(&recovered, database_id, &future_cut).is_err());

        let fold = root_publication.fold;
        root_publication.fold = root_publication.root;
        let error = validate_open_image(&installed, root, Pos(2), &root_publication).unwrap_err();
        assert_eq!(
            error.message.as_deref(),
            Some("The catalog differs from the published Fold digest")
        );

        root_publication.fold = fold;
        root_publication.t_through = Timestamp(43);
        assert!(validate_open_image(&installed, root, Pos(2), &root_publication).is_err());

        let at = Pos(2);
        let incomplete = complete
            .with_allocations_of(&complete.table_catalog().with_entries_for([TableRef::new("public", "inventory")]).unwrap())
            .unwrap()
            .step(
                at,
                &CatalogEvent::BatchTouch {
                    tables: vec![TableRef::new("public", "inventory")],
                    at,
                },
            )
            .unwrap();
        let (root, _) = crate::flush::write_root(&incomplete, &empty, at, &store)
            .await
            .unwrap();
        root_publication.through = at;
        root_publication.t_through = Timestamp(42);
        root_publication.root = root.digest;
        let installed = BoundedCatalog::install(root, &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)))
            .await
            .unwrap();
        root_publication.fold = installed.fold_digest().unwrap();
        let error = validate_open_image(&installed, root, Pos(3), &root_publication).unwrap_err();
        assert_eq!(
            error.message.as_deref(),
            Some("The catalog does not cover the published cut")
        );
    }
}
