use std::collections::BTreeMap;
use std::sync::Arc;

use futures::future::BoxFuture;
use rtdb_format::{PublishRecord, envelope::chained::{ChainedBody, ChainedReplicaFrame}, log::proto::resolved_tx::DbOp};
use rtdb_index::{
    Cut, PartitionState,
    catalog::{BoundedCatalog, CatalogEvent, Decision, FoldImage},
    fold_meta::FoldMeta,
    head::{CatalogApplyOutcome, HeadState},
    snapshot::Snapshot,
};
use rtdb_types::{
    ReplicaPosition, Result, SourcePosition, TermSequence, TransactionKey,
    kernel::{Announce, Digest, Header, Pos, Removed},
    rtdb_v1::Basis,
};

use super::{LeaderState, ReplicationDriver, invalid, term_ended};
use crate::appender::{Applied, PendingWrite, WriteBody};
use crate::flush::{flush_cut, write_root};
use crate::logs::KernelRecord;
use crate::open::{Announced, RecoveredPartition, kernel_position};

/// The codec an `Announce` names for the catalog's paged image.
const CATALOG_CODEC: u64 = 1;

/// What every node folds from the kernel frames it reads back: the catalog and its file view, the newest announced
/// root, the kernel chain, and the live transactions a flush tail can end at.
/// Only the writer moves `root`, the image its next delta is written against.
///
/// `head`'s live index is the one at open and is never read: the partition owns the live rows, and each catalog step
/// is taken over them, so a publication that completes a flush tail absorbs its rows as it lands.
pub(super) struct CatalogFold {
    head: HeadState,
    announced: Option<Announced>,
    root: Arc<BoundedCatalog>,
    /// The next kernel header, seeded from read-back when reopening a retained prefix.
    header: Option<Header>,
    live: BTreeMap<Pos, LiveTransaction>,
}

/// A transaction the live index holds, with the source-log position its batch consumed through.
#[derive(Clone, Copy)]
struct LiveTransaction { key: TransactionKey, source: SourcePosition }

impl CatalogFold {
    pub(super) fn open(recovered: &RecoveredPartition) -> Result<Self> {
        let header = recovered.announced.is_none().then(|| Header {
            prev: rtdb_fold::digest::chain_seed(recovered.catalog.incarnation()),
            replay_from: None,
        });
        Ok(Self {
            head: recovered.partition.value().head()?,
            announced: recovered.announced.clone(),
            root: Arc::clone(&recovered.catalog),
            header,
            live: BTreeMap::new(),
        })
    }

    pub(super) fn catalog(&self) -> &Arc<BoundedCatalog> { &self.head.catalog }
    /// The database's one durable `FoldMeta`: what the next cut freezes, and what native serving rebases onto.
    pub(super) fn meta(&self) -> &Arc<FoldMeta> { &self.head.meta }

    /// Takes the metadata a native serving record folded to, staged over this fold's own metadata.
    pub(super) fn install_meta(&mut self, meta: Arc<FoldMeta>) { self.head.meta = meta; }

    fn raise_format_floor(&mut self, version: u32) {
        self.head.meta = Arc::new(self.head.meta.raise_format_floor(version));
    }

    /// Applies a committed database operation's effect to the metadata the next cut freezes.
    pub(super) fn apply_db_op(&mut self, operation: &DbOp) -> Result<()> {
        self.head.meta = Arc::new(self.head.meta.apply(super::db_op::fold_effect(operation)?)?);
        Ok(())
    }
    pub(super) fn announced(&self) -> Option<&Announced> { self.announced.as_ref() }

    pub(super) fn header(&self) -> Header {
        self.header.unwrap_or_else(|| Header {
            prev: rtdb_fold::digest::chain_seed(self.head.catalog.incarnation()),
            replay_from: None,
        })
    }

    /// Records where a transaction that the live index now holds was read back.
    pub(super) fn applied_transaction(&mut self, at: Pos, key: TransactionKey, source: SourcePosition) {
        self.live.insert(at, LiveTransaction { key, source });
    }

    /// The newest live transaction and its log position: the cut a flush freezes at.
    fn head(&self) -> Option<(Pos, TransactionKey)> { self.live.last_key_value().map(|(at, tx)| (*at, tx.key)) }

    fn link(&mut self, frame: &ChainedReplicaFrame, at: Pos, stored: Digest) -> Result<()> {
        if self.header.is_some_and(|header| header != frame.header) {
            return Err(invalid("The kernel frame disagrees with the stored predecessor or replay pointer"));
        }
        let replay_from = if matches!(&frame.body, ChainedBody::Announce(_)) {
            Some(at)
        } else {
            frame.header.replay_from
        };
        self.header = Some(Header {
            prev: rtdb_fold::digest::chain_link(frame.header.prev, stored),
            replay_from,
        });
        Ok(())
    }

    /// Steps the catalog and its file view over the partition's live rows, loading the leaf pages the event decides
    /// against first. A step that absorbs a flush tail drops the tail's rows from the partition in the same turn.
    async fn step(&mut self, at: Pos, event: &CatalogEvent, partition: &PartitionState) -> Result<Decision> {
        let live = Arc::clone(partition.value().live());
        let current = HeadState {
            snapshot: Snapshot::new(Arc::clone(self.head.snapshot.trie_catalog_ref()), Arc::clone(self.head.catalog.table_catalog()), Arc::clone(&live)),
            catalog: Arc::clone(&self.head.catalog), meta: Arc::clone(&self.head.meta),
        };
        let stepped = match current.apply_catalog_event(at, event).await? {
            CatalogApplyOutcome::Applied(stepped) => stepped,
            CatalogApplyOutcome::Unchanged(refusal) => return Ok(refusal.0),
        };
        let absorbed = if !Arc::ptr_eq(stepped.snapshot.live_ref(), &live) {
            let CatalogEvent::Publish(record) = event else { return Err(invalid("Only a flush publication absorbs live rows")); };
            let (_, hi) = record.publication().tail.ok_or_else(|| invalid("Only a flush tail absorbs live rows"))?;
            Some(self.live.get(&hi).ok_or_else(|| invalid("A flush tail ends at no live transaction"))?.key)
        } else {
            None
        };
        partition.install_head(Arc::clone(&stepped.catalog), Arc::clone(&stepped.meta), Arc::clone(stepped.snapshot.trie_catalog_ref()));
        if let Some(key) = absorbed {
            partition.absorb(key)?;
            self.live.retain(|_, tx| tx.key.tx_id > key.tx_id);
        }
        self.head = stepped;
        Ok(Decision::Applied)
    }

    /// The source-log position a cut at `hi` consumed through.
    fn source_through(&self, hi: TransactionKey) -> Result<SourcePosition> {
        self.live.values().find(|tx| tx.key == hi).map(|tx| tx.source)
            .ok_or_else(|| invalid("A flush cut ends at no live transaction"))
    }
}

/// The transaction and Fold metadata captured before the cut starts writing files.
#[derive(Clone)]
pub(super) struct FrozenCut {
    hi: TransactionKey,
    meta: Arc<FoldMeta>,
    /// Captured with the cut, since the step that absorbs the tail drops `hi` from the fold's live transactions.
    source: SourcePosition,
}

impl FrozenCut {
    #[cfg(test)]
    pub(super) fn meta(&self) -> &Arc<FoldMeta> { &self.meta }

    fn capture(hi: TransactionKey, through: Pos, source: SourcePosition, metadata: &FoldMeta) -> Result<Self> {
        let head = metadata.head();
        let basis = Basis::new(head.basis.incarnation(), through.0);
        let cut = Cut {
            basis,
            system_time: hi.system_time,
        };
        let at_cut = if head == cut {
            metadata.clone()
        } else {
            metadata.advance(cut)?
        };
        Ok(Self {
            hi,
            meta: Arc::new(at_cut),
            source,
        })
    }
}

/// A leader's flush cut, from writing its files to reading back its `Announce`.
/// Admission keeps running throughout: rows above the cut stay in the live index.
pub(super) enum Flushing {
    Writing { cut: FrozenCut, files: BoxFuture<'static, Result<Vec<PublishRecord>>> },
    /// The cut's publications are appended; its root is written once the last of them is read back.
    Publishing { cut: FrozenCut, pending: Vec<Arc<PendingWrite>> },
    Announcing {
        expected: PendingAnnouncement,
        durable: BoxFuture<'static, Result<()>>,
    },
    AwaitingReadback(PendingAnnouncement),
}

pub(super) struct PendingAnnouncement {
    at: Pos,
    body: Announce,
    image: Arc<BoundedCatalog>,
}

impl PendingAnnouncement {
    fn check(&self, at: Pos, body: &ChainedBody) -> Result<()> {
        if self.at != at
            || !matches!(body, ChainedBody::Announce(announce) if announce == &self.body)
        {
            return Err(invalid(
                "Flush read-back differs from the queued announcement",
            ));
        }
        Ok(())
    }
}

impl Flushing {
    fn announcement(&self) -> Option<&PendingAnnouncement> {
        match self {
            Self::Announcing { expected, .. } | Self::AwaitingReadback(expected) => Some(expected),
            Self::Writing { .. } | Self::Publishing { .. } => None,
        }
    }

    fn publication_index(
        &self,
        sequence: TermSequence,
        record: &PublishRecord,
    ) -> Result<Option<usize>> {
        let Self::Publishing { pending, .. } = self else {
            return Ok(None);
        };
        let Some((index, write)) = pending
            .iter()
            .enumerate()
            .find(|(_, write)| write.sequence() == Some(sequence))
        else {
            return Ok(None);
        };
        match &write.body {
            WriteBody::Kernel(ChainedBody::Publication(expected)) if expected == record => {
                Ok(Some(index))
            }
            _ => Err(invalid(
                "Flush read-back differs from the queued publication",
            )),
        }
    }
}

pub(super) enum FlushEvent {
    Written(Result<Vec<PublishRecord>>),
    Announced(Result<()>),
}

pub(super) async fn pending_flush(flushing: &mut Option<Flushing>) -> FlushEvent {
    match flushing {
        Some(Flushing::Writing { files, .. }) => FlushEvent::Written(files.as_mut().await),
        Some(Flushing::Announcing { durable, .. }) => FlushEvent::Announced(durable.as_mut().await),
        Some(Flushing::Publishing { .. } | Flushing::AwaitingReadback(_)) | None => futures::future::pending().await,
    }
}

impl LeaderState {
    pub(super) fn enqueue_kernel(&mut self, body: ChainedBody, completion: Option<tokio::sync::oneshot::Sender<Result<Applied>>>,
        memory: &Arc<rtdb_columnar::MemoryBudget>) -> Result<Arc<PendingWrite>> {
        let write = PendingWrite::new(WriteBody::Kernel(body), completion, memory)?;
        self.appender.enqueue(Arc::clone(&write))?;
        self.pending.push_back(Arc::clone(&write));
        Ok(write)
    }
}

impl ReplicationDriver {
    pub(super) fn flush_due(&self) -> bool {
        let Some(leader) = &self.leader else { return false; };
        if leader.flushing.is_some() || !leader.confirmed { return false; }
        let live = self.partition.value();
        let live = live.live();
        let oldest = live.batch_times().first_key_value()
            .map(|(_, time)| std::time::Duration::from_micros((self.clock)().0.saturating_sub(time.0).max(0) as u64));
        self.flush_policy.due(live.live_batch_bytes(), oldest)
    }

    /// Freezes the live index at its newest applied transaction and writes its files off the event loop.
    pub(super) fn start_flush(&mut self) -> Result<()> {
        let leader = self.leader.as_mut().ok_or_else(term_ended)?;
        if leader.flushing.is_some() { return Ok(()); }
        let Some((through, hi)) = self.fold.head() else { return Ok(()); };
        let cut = FrozenCut::capture(hi, through, self.fold.source_through(hi)?, &self.fold.head.meta)?;
        let frozen = self.partition.freeze()?;
        if frozen.hi() != hi { return Err(invalid("The frozen cut is not the newest read-back transaction")); }
        let catalog = Arc::clone(&self.fold.head.catalog);
        let store = Arc::clone(self.logs.store());
        let memory = Arc::clone(&self.resolve.memory);
        leader.flushing = Some(Flushing::Writing { cut, files: Box::pin(async move {
            flush_cut(&frozen, through, &catalog, &store, &memory).await
        }) });
        Ok(())
    }

    pub(super) async fn flush_finished(&mut self, event: FlushEvent) -> Result<()> {
        let leader = self.leader.as_mut().ok_or_else(term_ended)?;
        match event {
            FlushEvent::Written(result) => {
                let Some(Flushing::Writing { cut, .. }) = leader.flushing.take() else { return Err(invalid("A flush wrote files it did not start")); };
                let publications = result?;
                if publications.is_empty() { return Ok(()); }
                let memory = Arc::clone(&self.resolve.memory);
                let mut pending = Vec::with_capacity(publications.len());
                for publication in publications {
                    pending.push(leader.enqueue_kernel(ChainedBody::Publication(publication), None, &memory)?);
                }
                leader.flushing = Some(Flushing::Publishing { cut, pending });
            }
            FlushEvent::Announced(result) => {
                result?;
                let Some(Flushing::Announcing { expected, .. }) = leader.flushing.take()
                else {
                    return Err(invalid("A flush announced a root it did not write"));
                };
                leader.flushing = Some(Flushing::AwaitingReadback(expected));
            }
        }
        Ok(())
    }

    /// The cut's last publication is read back: the writer records the cut in the fold image, writes the pages named
    /// since the previous root, and announces the new one.
    fn announce_cut(&mut self, cut: FrozenCut) -> Result<()> {
        let hi = cut.hi;
        let keys = self
            .serving
            .as_ref()
            .and_then(|serving| serving.checkpoint_key())
            .into_iter()
            .collect::<Vec<_>>();
        let through = u64::try_from(hi.tx_id.0).map(Pos).map_err(|_| invalid("A flushed transaction precedes the log"))?;
        let intake_hw = u64::try_from(cut.source.0).map_err(|_| invalid("A flushed transaction precedes the source log"))?;
        let catalog = Arc::new(
            self.fold
                .head
                .catalog
                .with_fold(FoldImage {
                    intake_hw,
                    t_through: hi.system_time.0,
                    ..self.fold.head.catalog.fold().clone()
                })
                .with_fold_meta(&cut.meta)?,
        );
        if !catalog.image_complete(through) {
            return Err(invalid("The flush publications do not cover the announced cut"));
        }
        let since = Arc::clone(&self.fold.root);
        self.fold.head.catalog = Arc::clone(&catalog);
        let chain = self.fold.header().prev;
        let store = Arc::clone(self.logs.store());
        let memory = Arc::clone(&self.resolve.memory);
        let leader = self.leader.as_mut().ok_or_else(term_ended)?;
        let appender = leader.appender.clone();
        let reservation = appender.reserve()?;
        let announce = Announce {
            through,
            root: catalog.top_digest(),
            codec: CATALOG_CODEC,
            keys,
            chain,
            fold: catalog.fold_digest(),
            t_through: hi.system_time,
        };
        let expected = PendingAnnouncement {
            at: reservation.pos(),
            body: announce.clone(),
            image: Arc::clone(&catalog),
        };
        let durable = Box::pin(async move {
            let root = write_root(&catalog, &since, through, &store).await?;
            if root.digest != announce.root {
                return Err(invalid("The written catalog root differs from its announcement"));
            }
            let write = PendingWrite::new(WriteBody::Kernel(ChainedBody::Announce(announce)), None, &memory)?;
            appender.append_durable(reservation, write).await.map(|_| ())
        });
        leader.flushing = Some(Flushing::Announcing { expected, durable });
        Ok(())
    }

    /// Every node folds a read-back kernel frame into its catalog; only the writer announces and trims.
    pub(super) async fn apply_kernel(&mut self, record: KernelRecord) -> Result<()> {
        let KernelRecord { metadata, frame, stored, .. } = record;
        let at = kernel_position(metadata.position, &self.logs)?;
        let mut own_root = None;
        if let Some(leader) = self
            .leader
            .as_ref()
            .filter(|leader| leader.term == frame.term)
        {
            let expected = leader.flushing.as_ref().and_then(Flushing::announcement);
            if matches!(&frame.body, ChainedBody::Announce(_))
                || expected.is_some_and(|expected| expected.at == at)
            {
                let expected =
                    expected.ok_or_else(|| invalid("The writer has no queued announcement"))?;
                expected.check(at, &frame.body)?;
                if at <= self.fold.head.catalog.at() {
                    return Err(invalid("The queued announcement precedes the live catalog"));
                }
                own_root = Some(Arc::clone(&expected.image));
            }
        }
        self.fold.link(&frame, at, stored)?;
        let ChainedReplicaFrame { term, sequence, body, .. } = frame;
        let own = self.leader.as_ref().is_some_and(|leader| leader.term == term);
        let outcome = if at <= self.fold.head.catalog.at() {
            Ok(Applied::Control)
        } else {
            match body {
                ChainedBody::FormatFloor { version } => {
                    rtdb_format::require_format(version)?;
                    self.fold.raise_format_floor(version);
                    Ok(Applied::Control)
                }
                ChainedBody::Publication(record) => {
                    let flush_index = if own {
                        self.leader.as_ref()
                            .and_then(|leader| leader.flushing.as_ref())
                            .map(|flushing| flushing.publication_index(sequence, &record))
                            .transpose()?.flatten()
                    } else {
                        None
                    };
                    let decision = self.fold.step(at, &CatalogEvent::Publish(record), &self.partition).await?;
                    if decision == Decision::Applied {
                        self.pressure.observe(&self.fold.head.catalog);
                        self.rebase_serving()?;
                    }
                    if let Some(index) = flush_index {
                        if decision != Decision::Applied {
                            return Err(invalid(format!("The writer's own flush publication was refused: {decision:?}")));
                        }
                        let leader = self.leader.as_mut().ok_or_else(term_ended)?;
                        let Some(Flushing::Publishing { cut, pending }) = &mut leader.flushing else {
                            return Err(invalid("Flush read-back has no pending publication"));
                        };
                        pending.remove(index);
                        if pending.is_empty() {
                            let cut = cut.clone();
                            self.announce_cut(cut)?;
                        }
                    }
                    Ok(Applied::Publication(decision))
                }
                ChainedBody::Removed(Removed { names }) => {
                    let decision = self.fold.step(at, &CatalogEvent::Removed(names), &self.partition).await?;
                    if decision != Decision::Applied {
                        return Err(invalid(format!("The catalog refused an ordered removal: {decision:?}")));
                    }
                    self.rebase_serving()?;
                    Ok(Applied::Control)
                }
                ChainedBody::Announce(announce) => {
                    self.pressure.set_live(self.partition.value().live().live_batch_bytes());
                    let previous = self.fold.announced.replace(Announced { at: metadata.position, term, announce });
                    if let Some(root) = own_root {
                        self.fold.root = root;
                        let leader = self.leader.as_mut().ok_or_else(term_ended)?;
                        leader.flushing = None;
                        let flushed = (self.clock)().0.div_euclid(1_000_000);
                        self.status.send_modify(|status| {
                            status.last_flush_epoch_seconds = flushed;
                            status.flush_cuts = status.flush_cuts.saturating_add(1);
                        });
                        if let Some(previous) = previous { self.logs.trim_replica_through(previous.at).await?; }
                    }
                    Ok(Applied::Control)
                }
                _ => return Err(invalid("The replica log carries an unexpected kernel frame")),
            }
        };
        if own && let Some(leader) = &mut self.leader {
            crate::appender::complete_record(&mut leader.pending, Some(sequence), outcome);
        }
        self.record_applied(metadata.position)?;
        if self.flush_due() { self.start_flush()?; }
        Ok(())
    }

    /// Compaction and the collector reach the log through the writer's term, as `Publish` and `Removed`.
    pub(super) fn enqueue_publication(&mut self, publication: PublishRecord,
        completion: tokio::sync::oneshot::Sender<Result<Applied>>) -> Result<()> {
        let leader = self.leader.as_mut().ok_or_else(term_ended)?;
        leader.enqueue_kernel(ChainedBody::Publication(publication), Some(completion), &self.resolve.memory)?;
        Ok(())
    }

    pub(super) fn enqueue_removed(&mut self, removed: Removed,
        completion: tokio::sync::oneshot::Sender<Result<Applied>>) -> Result<()> {
        let leader = self.leader.as_mut().ok_or_else(term_ended)?;
        leader.enqueue_kernel(ChainedBody::Removed(removed), Some(completion), &self.resolve.memory)?;
        Ok(())
    }

    /// Where the replica record of a transaction this node applied lies, for the flush tail that may end there.
    pub(super) fn observe_transaction(&mut self, replica: ReplicaPosition, key: TransactionKey, source: SourcePosition) -> Result<()> {
        let at = kernel_position(replica, &self.logs)?;
        self.fold.applied_transaction(at, key, source);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_index::catalog::PageCache;
    use rtdb_storage::{MemoryStore, ObjectStore};
    use rtdb_trie::TrieConfig;
    use rtdb_types::{Term, Timestamp, TxId, kernel::Incarnation};

    #[tokio::test]
    async fn recovery_catalog_step_installs_a_head_without_absorbing_rows() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let head = HeadState::empty(
            Incarnation([3; 32]),
            FoldMeta::new([3; 16]),
            &store,
            PageCache::new(1 << 20),
            TrieConfig::default(),
        );
        let partition = PartitionState::empty(TrieConfig::default()).unwrap();
        let before = Arc::clone(partition.value().live());
        let mut fold = CatalogFold {
            root: Arc::clone(&head.catalog),
            head,
            announced: None,
            header: None,
            live: BTreeMap::new(),
        };
        let applied = fold.step(Pos(2), &CatalogEvent::Advance, &partition).await.unwrap();
        assert_eq!(applied, Decision::Applied);
        let value = partition.value();
        assert!(Arc::ptr_eq(value.live(), &before));
        assert!(Arc::ptr_eq(&value.head().unwrap().catalog, fold.catalog()));
        assert_eq!(fold.catalog().at(), Pos(2));
    }

    #[test]
    fn recovery_readback_rejects_a_substituted_replay_pointer() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let head = HeadState::empty(
            Incarnation([3; 32]),
            FoldMeta::new([3; 16]),
            &store,
            PageCache::new(rtdb_types::MemoryBudget::new(1 << 20)),
            TrieConfig::default(),
        );
        let expected = Header {
            prev: [0x22; 32],
            replay_from: Some(Pos(3)),
        };
        let mut fold = CatalogFold {
            root: Arc::clone(&head.catalog),
            head,
            announced: None,
            header: Some(expected),
            live: BTreeMap::new(),
        };
        let mut frame = ChainedReplicaFrame {
            header: Header {
                replay_from: Some(Pos(4)),
                ..expected
            },
            term: Term(2),
            sequence: TermSequence(5),
            body: ChainedBody::Removed(Removed { names: vec![] }),
        };
        let stored = [0x17; 32];
        assert!(fold.link(&frame, Pos(5), stored).is_err());
        assert_eq!(fold.header(), expected);

        frame.header = expected;
        fold.link(&frame, Pos(5), stored).unwrap();
        assert_eq!(
            fold.header(),
            Header {
                prev: rtdb_fold::digest::chain_link(expected.prev, stored),
                replay_from: expected.replay_from,
            },
        );
    }

    #[tokio::test]
    async fn recovery_flush_matches_the_queued_publication_before_advancing() {
        use crate::appender::ReplicaAppender;
        use rtdb_columnar::MemoryBudget;
        use rtdb_storage::{cache::BufferPool, log::MemoryLog};
        use rtdb_types::{StorageEpoch, TableRef, kernel::Publication};
        use std::time::Duration;
        use tokio_util::sync::CancellationToken;

        let memory = MemoryBudget::new(1 << 20);
        let store = Arc::new(MemoryStore::default());
        let cache = Arc::new(BufferPool::new(store.clone(), 1 << 20));
        let logs = crate::PartitionLogs::new(
            Arc::new(MemoryLog::new(1 << 20)),
            Arc::new(MemoryLog::new(1 << 20)),
            StorageEpoch(0),
            StorageEpoch(0),
            rtdb_format::keys::CURRENT_STORAGE_VERSION,
            StorageEpoch(0),
            store,
            cache,
            Arc::clone(&memory),
        )
        .unwrap();
        let cancellation = CancellationToken::new();
        let (handle, appender) = ReplicaAppender::new(
            logs,
            Arc::clone(&memory),
            Term(1),
            Pos(1),
            Duration::from_secs(60),
            cancellation.clone(),
            Arc::new(|| Timestamp(42)),
        );
        let job = tokio::spawn(appender.with_heartbeat(false).run());
        let make = |name| {
            PublishRecord::new(
                &Publication {
                    table: TableRef::new("public", name),
                    base: Pos(1),
                    inputs: vec![],
                    tail: Some((Pos(0), Pos(1))),
                    outputs: vec![],
                    drop_markers_below: None,
                    absorbs_erase: None,
                },
                vec![],
            )
            .unwrap()
        };
        let expected = make("inventory");
        let other = make("accounts");
        let write = PendingWrite::new(
            WriteBody::Kernel(ChainedBody::Publication(expected.clone())),
            None,
            &memory,
        )
        .unwrap();
        handle
            .append_durable(handle.reserve().unwrap(), Arc::clone(&write))
            .await
            .unwrap();
        let sequence = write.sequence().unwrap();
        let hi = TransactionKey {
            tx_id: TxId(1),
            system_time: Timestamp(42),
        };
        let cut =
            FrozenCut::capture(hi, Pos(1), SourcePosition(0), &FoldMeta::new([3; 16])).unwrap();
        let phase = Flushing::Publishing {
            cut,
            pending: vec![write],
        };
        assert_eq!(
            phase.publication_index(sequence, &expected).unwrap(),
            Some(0)
        );
        assert!(phase.publication_index(sequence, &other).is_err());
        assert_eq!(
            phase
                .publication_index(sequence.next().unwrap(), &expected)
                .unwrap(),
            None
        );
        cancellation.cancel();
        job.await.unwrap().unwrap();
    }

    #[test]
    fn recovery_flush_authenticates_the_announcement_in_both_waiting_phases() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let head = HeadState::empty(
            Incarnation([3; 32]),
            FoldMeta::new([3; 16]),
            &store,
            PageCache::new(rtdb_types::MemoryBudget::new(1 << 20)),
            TrieConfig::default(),
        );
        let body = Announce {
            through: Pos(5),
            root: head.catalog.top_digest(),
            codec: CATALOG_CODEC,
            keys: vec![],
            chain: [0x12; 32],
            fold: head.catalog.fold_digest(),
            t_through: Timestamp(42),
        };
        let expected = || PendingAnnouncement {
            at: Pos(7),
            body: body.clone(),
            image: Arc::clone(&head.catalog),
        };
        let frame = ChainedBody::Announce(body.clone());
        let substituted = ChainedBody::Announce(Announce {
            root: [0x17; 32],
            ..body.clone()
        });
        for phase in [
            Flushing::Announcing {
                expected: expected(),
                durable: Box::pin(async { Ok(()) }),
            },
            Flushing::AwaitingReadback(expected()),
        ] {
            let pending = phase.announcement().unwrap();
            assert!(pending.check(Pos(7), &frame).is_ok());
            assert!(Arc::ptr_eq(&pending.image, &head.catalog));
            assert!(pending.check(Pos(8), &frame).is_err());
            assert!(pending.check(Pos(7), &substituted).is_err());
            assert!(pending.check(Pos(7), &ChainedBody::Claim([0; 16])).is_err());
        }
    }

    #[test]
    fn recovery_flush_keeps_the_fold_metadata_of_the_frozen_cut() {
        let incarnation = [3; 16];
        let head = FoldMeta::new(incarnation);
        let hi = TransactionKey {
            tx_id: TxId(3),
            system_time: Timestamp(42),
        };
        let frozen = FrozenCut::capture(hi, Pos(3), SourcePosition(3), &head).unwrap();
        let next = TransactionKey {
            tx_id: TxId(4),
            system_time: Timestamp(43),
        };
        let later = FrozenCut::capture(next, Pos(4), SourcePosition(4), &frozen.meta).unwrap();
        assert_eq!(frozen.meta.head().basis, Basis::new(incarnation, 3));
        assert_eq!(frozen.meta.head().system_time, hi.system_time);
        assert!(FrozenCut::capture(hi, Pos(3), SourcePosition(3), &later.meta).is_err());
    }
}
