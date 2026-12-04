use std::collections::BTreeMap;
use std::sync::Arc;

use futures::future::BoxFuture;
use rtdb_format::{PublishRecord, envelope::chained::{ChainedBody, ChainedReplicaFrame, DropTableBatch}, log::proto::resolved_tx::DbOp};
use rtdb_index::{
    Cut, LineageErasures, PartitionState, Snapshot, TableCatalog,
    catalog::{BoundedCatalog, CatalogEvent, Decision, FoldImage},
    fold_meta::FoldMeta,
    head::{CatalogApplyOutcome, HeadState},
};
use rtdb_types::{
    ReplicaPosition, Result, SourcePosition, TableRef, TermSequence, Timestamp, TransactionKey,
    kernel::{RootPublish, Digest, Header, ObjectRef, Pos, Removed},
    rtdb_v1::Basis,
};

use super::{LeaderState, ReplicationDriver, invalid, term_ended};
use crate::appender::{Applied, PendingWrite, WriteBody};
use crate::flush::{flush_cut, write_root};
use crate::logs::KernelRecord;
use crate::open::{RootPublished, CATALOG_CODEC, RecoveredPartition, kernel_position, link_header, link_stored_frame, require_catalog_codec};

/// What every node folds from the kernel frames it reads back: the catalog and its file view, the newest published
/// root, the kernel chain, and the live transactions a flush tail can end at.
/// Only the writer moves `root`, the image its next delta is written against.
///
/// `head`'s live index is the one at open and is never read: the partition owns the live rows, and each catalog step
/// is taken over them, so a publication that completes a flush tail absorbs its rows as it lands.
pub(super) struct CatalogFold {
    head: HeadState,
    root_published: Option<RootPublished>,
    root: Arc<BoundedCatalog>,
    /// The next kernel header at the read frontier, including prepared records.
    header: Option<Header>,
    live: BTreeMap<Pos, LiveTransaction>,
}

/// A transaction the live index holds, with the source-log position its batch consumed through.
#[derive(Clone, Copy)]
struct LiveTransaction { key: TransactionKey, source: SourcePosition, chain: Digest }

impl CatalogFold {
    pub(super) fn open(recovered: &RecoveredPartition) -> Result<Self> {
        Ok(Self {
            head: recovered.partition.value().head()?,
            root_published: recovered.root_published.clone(),
            root: Arc::clone(&recovered.catalog),
            header: recovered.replica_header(),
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
    pub(super) fn root_published(&self) -> Option<&RootPublished> { self.root_published.as_ref() }

    pub(super) fn header(&self) -> Header {
        self.header.unwrap_or_else(|| Header {
            prev: rtdb_fold::digest::chain_seed(self.head.catalog.database_id()),
            replay_from: None,
        })
    }

    /// Records where a transaction that the live index now holds was read back.
    pub(super) fn applied_transaction(&mut self, at: Pos, key: TransactionKey, source: SourcePosition, chain: Digest) {
        self.live.insert(at, LiveTransaction { key, source, chain });
    }

    /// The newest live transaction and its log position: the cut a flush freezes at.
    fn head(&self) -> Option<(Pos, LiveTransaction)> { self.live.last_key_value().map(|(at, tx)| (*at, *tx)) }

    pub(super) fn check_kernel_link(&self, frame: &ChainedReplicaFrame, at: Pos, stored: Digest) -> Result<Header> {
        link_header(self.header, frame, at, stored)
    }

    pub(super) fn check_ordinary_link(&self, header: Header, stored: Digest) -> Result<Header> {
        link_stored_frame(self.header, header, None, stored)
    }

    pub(super) fn advance_header(&mut self, header: Header) {
        self.header = Some(header);
    }

    /// Steps the catalog and its file view over the partition's live rows, loading the leaf pages the event decides
    /// against first. A step that absorbs a flush tail drops the tail's rows from the partition in the same turn.
    async fn step(&mut self, at: Pos, event: &CatalogEvent, partition: &PartitionState) -> Result<Decision> {
        let value = partition.value();
        let live = Arc::clone(value.live());
        let schema = Arc::clone(value.table_catalog());
        let catalog = Arc::new(self.head.catalog.with_table_catalog(Arc::clone(&schema)));
        let current = HeadState {
            snapshot: Snapshot::new(
                Arc::clone(self.head.snapshot.trie_catalog_ref()),
                schema,
                Arc::clone(&live),
                self.head.snapshot.lineage_keys().clone(),
            ),
            catalog, meta: Arc::clone(&self.head.meta),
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
}

/// The transaction and Fold metadata captured before the cut starts writing files.
#[derive(Clone)]
pub(super) struct FrozenCut {
    hi: TransactionKey,
    meta: Arc<FoldMeta>,
    schema: Arc<TableCatalog>,
    /// Captured with the cut, since the step that absorbs the tail drops `hi` from the fold's live transactions.
    source: SourcePosition,
    chain: Digest,
}

impl FrozenCut {
    #[cfg(test)]
    pub(super) fn meta(&self) -> &Arc<FoldMeta> { &self.meta }

    fn capture(hi: TransactionKey, through: Pos, source: SourcePosition, chain: Digest, metadata: &FoldMeta, schema: Arc<TableCatalog>) -> Result<Self> {
        if u64::try_from(hi.tx_id.0) != Ok(through.0) {
            return Err(invalid("The frozen transaction is at a different log position"));
        }
        let head = metadata.head();
        let basis = Basis::new(head.basis.database_id(), through.0);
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
            schema,
            source,
            chain,
        })
    }
}

/// A leader's flush cut, from writing its files to reading back its `RootPublish`.
/// Admission keeps running throughout: rows above the cut stay in the live index.
pub(super) enum Flushing {
    Writing { cut: FrozenCut, files: BoxFuture<'static, Result<Vec<PublishRecord>>> },
    /// The cut's publications are appended; its root is written once the last of them is read back.
    Publishing { cut: FrozenCut, pending: Vec<Arc<PendingWrite>> },
    /// The head holds a sketch page this writer cannot read, so no root can be written over it: a `SketchesDropped`
    /// for those tables is appended, and the cut is published once it is read back.
    Dropping { cut: FrozenCut, pending: Arc<PendingWrite> },
    /// The root's pages are being written, its sketch pages first: the root's digest commits to each sketch page by the
    /// digest storing it gives, so the `RootPublish` is built only once they are stored.
    Rooting {
        root_publish: UnrootedPublish,
        written: BoxFuture<'static, Result<(ObjectRef, BoundedCatalog)>>,
    },
    RootPublishing {
        expected: PendingPublication,
        durable: BoxFuture<'static, Result<()>>,
    },
    AwaitingReadback(PendingPublication),
}

/// What a cut's `RootPublish` names besides its root, and the log position held for it while the root is written.
pub(super) struct UnrootedPublish {
    through: Pos,
    chain: Digest,
    t_through: Timestamp,
    reservation: crate::sequencer::Reservation,
}

pub(super) struct PendingPublication {
    at: Pos,
    body: RootPublish,
    image: Arc<BoundedCatalog>,
}

impl PendingPublication {
    fn check(&self, at: Pos, body: &ChainedBody) -> Result<()> {
        if self.at != at
            || !matches!(body, ChainedBody::RootPublish(root_publish) if root_publish == &self.body)
        {
            return Err(invalid(
                "Flush read-back differs from the queued publication",
            ));
        }
        Ok(())
    }
}

impl Flushing {
    fn root_publication(&self) -> Option<&PendingPublication> {
        match self {
            Self::RootPublishing { expected, .. } | Self::AwaitingReadback(expected) => Some(expected),
            Self::Writing { .. } | Self::Publishing { .. } | Self::Dropping { .. } | Self::Rooting { .. } => None,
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
    Rooted(Result<(ObjectRef, BoundedCatalog)>),
    RootPublished(Result<()>),
}

pub(super) async fn pending_flush(flushing: &mut Option<Flushing>) -> FlushEvent {
    match flushing {
        Some(Flushing::Writing { files, .. }) => FlushEvent::Written(files.as_mut().await),
        Some(Flushing::Rooting { written, .. }) => FlushEvent::Rooted(written.as_mut().await),
        Some(Flushing::RootPublishing { durable, .. }) => FlushEvent::RootPublished(durable.as_mut().await),
        Some(Flushing::Publishing { .. } | Flushing::Dropping { .. } | Flushing::AwaitingReadback(_)) | None => futures::future::pending().await,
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
        let Some((through, transaction)) = self.fold.head() else { return Ok(()); };
        let hi = transaction.key;
        let schema = Arc::clone(self.partition.value().table_catalog());
        let cut = FrozenCut::capture(hi, through, transaction.source, transaction.chain, &self.fold.head.meta, schema)?;
        let frozen = self.partition.freeze()?;
        if frozen.hi() != hi { return Err(invalid("The frozen cut is not the newest read-back transaction")); }
        let frozen = frozen.masking_own_erases(&self.resolve.memory)?;
        let catalog = Arc::new(self.fold.head.catalog.with_allocations_of(&cut.schema)?);
        let store = Arc::clone(self.logs.store());
        let memory = Arc::clone(&self.resolve.memory);
        let seed = self.fold.head.snapshot.stats_seed();
        leader.flushing = Some(Flushing::Writing { cut, files: Box::pin(async move {
            let stores = |_: &TableRef| Arc::clone(&store);
            flush_cut(&frozen, through, &catalog, &stores, &memory, seed).await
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
            FlushEvent::Rooted(result) => {
                let Some(Flushing::Rooting { root_publish, .. }) = leader.flushing.take() else {
                    return Err(invalid("A flush wrote a root it did not start"));
                };
                let (root, image) = result?;
                self.publish_root(root_publish, root, image)?;
            }
            FlushEvent::RootPublished(result) => {
                result?;
                let Some(Flushing::RootPublishing { expected, .. }) = leader.flushing.take()
                else {
                    return Err(invalid("A flush published a root it did not write"));
                };
                leader.flushing = Some(Flushing::AwaitingReadback(expected));
            }
        }
        Ok(())
    }

    /// The cut's last publication is read back: the writer records the cut in the fold image, holds the log position
    /// its `RootPublish` goes at, and starts writing the pages named since the previous root.
    ///
    /// Where the head holds a sketch page an erase punctured, the writer first drops those tables' sketches through a
    /// `SketchesDropped` every replica folds at the same position, as the database writer does, and comes back here
    /// once it is read back. This writer reads no other database's erase ledger, so it drops only what it cannot read.
    fn publish_cut(&mut self, cut: FrozenCut) -> Result<()> {
        let drops = self.fold.head.catalog.sketch_drops(&LineageErasures::default());
        if !drops.is_empty() {
            let memory = Arc::clone(&self.resolve.memory);
            let leader = self.leader.as_mut().ok_or_else(term_ended)?;
            let pending = leader.enqueue_kernel(ChainedBody::SketchesDropped(drops), None, &memory)?;
            leader.flushing = Some(Flushing::Dropping { cut, pending });
            return Ok(());
        }
        let hi = cut.hi;
        let through = Pos(cut.meta.head().basis.position());
        let intake_hw = u64::try_from(cut.source.0).map_err(|_| invalid("A flushed transaction precedes the source log"))?;
        let catalog = Arc::new(
            self.fold
                .head
                .catalog
                .with_table_catalog(Arc::new(cut.schema.with_statistics_of(self.fold.head.catalog.table_catalog())))
                .with_fold(FoldImage {
                    intake_hw,
                    t_through: hi.system_time.0,
                    ..self.fold.head.catalog.fold().clone()
                })
                .with_fold_meta(&cut.meta)?,
        );
        if !catalog.image_complete(through) {
            return Err(invalid("The flush publications do not cover the published cut"));
        }
        let since = Arc::clone(&self.fold.root);
        let live_schema = Arc::clone(self.partition.value().table_catalog());
        self.fold.head.catalog = Arc::new(catalog.with_table_catalog(live_schema));
        let store = Arc::clone(self.logs.store());
        let leader = self.leader.as_mut().ok_or_else(term_ended)?;
        let reservation = leader.appender.reserve()?;
        let root_publish = UnrootedPublish { through, chain: cut.chain, t_through: hi.system_time, reservation };
        let written = Box::pin(async move { write_root(&catalog, &since, through, &store).await });
        leader.flushing = Some(Flushing::Rooting { root_publish, written });
        Ok(())
    }

    /// The cut's root is written: the head takes the sketch pages it stored, and the writer appends the `RootPublish` that
    /// names the root at the position it held for it.
    fn publish_root(&mut self, root_publish: UnrootedPublish, root: ObjectRef, image: BoundedCatalog) -> Result<()> {
        let UnrootedPublish { through, chain, t_through, reservation } = root_publish;
        let body = RootPublish { through, root: image.top_digest()?, codec: CATALOG_CODEC, chain, fold: image.fold_digest()?, t_through };
        if root.digest != body.root {
            return Err(invalid("The written catalog root differs from its publication"));
        }
        self.fold.head.catalog = Arc::new(self.fold.head.catalog.with_sealed_sketches_of(&image));
        let memory = Arc::clone(&self.resolve.memory);
        let leader = self.leader.as_mut().ok_or_else(term_ended)?;
        let appender = leader.appender.clone();
        let expected = PendingPublication { at: reservation.pos(), body: body.clone(), image: Arc::new(image) };
        let durable = Box::pin(async move {
            let write = PendingWrite::new(WriteBody::Kernel(ChainedBody::RootPublish(body)), None, &memory)?;
            appender.append_durable(reservation, write).await.map(|_| ())
        });
        leader.flushing = Some(Flushing::RootPublishing { expected, durable });
        Ok(())
    }

    /// Every node folds a read-back kernel frame into its catalog; only the writer publishes and trims.
    pub(super) async fn apply_kernel(&mut self, record: KernelRecord) -> Result<()> {
        let KernelRecord { metadata, frame, .. } = record;
        match &frame.body {
            ChainedBody::Claim(_) => {}
            ChainedBody::FormatFloor { version } => rtdb_format::require_format(*version)?,
            _ => rtdb_format::require_format(self.fold.meta().format_floor())?,
        }
        let at = kernel_position(metadata.position, &self.logs)?;
        let mut own_root = None;
        if let Some(leader) = self
            .leader
            .as_ref()
            .filter(|leader| leader.term == frame.term)
        {
            if let Some(pending) = leader.pending_at(frame.sequence) {
                if !matches!(&pending.body, WriteBody::Kernel(expected) if expected == &frame.body) {
                    return Err(invalid("Read-back changed the writer's kernel record"));
                }
                if pending.append_stamp().is_none_or(|stamp| stamp.position != at) {
                    return Err(invalid("Read-back changed the writer's reserved position"));
                }
            }
            let observed_retirement = match &frame.body {
                ChainedBody::DropTables(batch) => Some(batch),
                _ => None,
            };
            if leader.pending_retirement_at(frame.sequence) != observed_retirement {
                return Err(invalid("Read-back changed the writer's table retirement"));
            }
            let expected = leader.flushing.as_ref().and_then(Flushing::root_publication);
            if matches!(&frame.body, ChainedBody::RootPublish(_))
                || expected.is_some_and(|expected| expected.at == at)
            {
                let expected =
                    expected.ok_or_else(|| invalid("The writer has no queued publication"))?;
                expected.check(at, &frame.body)?;
                if at <= self.fold.head.catalog.at() {
                    return Err(invalid("The queued publication precedes the live catalog"));
                }
                own_root = Some(Arc::clone(&expected.image));
            }
        }
        let ChainedReplicaFrame { term, sequence, body, .. } = frame;
        let own = self.leader.as_ref().is_some_and(|leader| leader.term == term);
        let retired = matches!(&body, ChainedBody::DropTables(_));
        let outcome = if at <= self.fold.head.catalog.at() {
            Ok(Applied::Control)
        } else {
            match body {
                ChainedBody::Claim(_) => Ok(Applied::Control),
                ChainedBody::FormatFloor { version } => {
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
                            self.publish_cut(cut)?;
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
                ChainedBody::DropTables(batch) => {
                    self.apply_table_retirements(at, batch).await?;
                    Ok(Applied::Control)
                }
                ChainedBody::SketchesDropped(tables) => {
                    let decision = self.fold.step(at, &CatalogEvent::DropSketches(tables), &self.partition).await?;
                    if decision != Decision::Applied {
                        return Err(invalid(format!("The catalog refused an ordered sketch drop: {decision:?}")));
                    }
                    self.rebase_serving()?;
                    let leader = self.leader.as_mut().filter(|_| own);
                    if let Some(leader) = leader
                        && matches!(&leader.flushing, Some(Flushing::Dropping { pending, .. }) if pending.sequence() == Some(sequence))
                    {
                        let Some(Flushing::Dropping { cut, .. }) = leader.flushing.take() else {
                            return Err(invalid("Flush read-back has no pending sketch drop"));
                        };
                        if !self.fold.head.catalog.sketch_drops(&LineageErasures::default()).is_empty() {
                            return Err(invalid("A sketch drop left a sketch page the writer cannot read"));
                        }
                        self.publish_cut(cut)?;
                    }
                    Ok(Applied::Control)
                }
                ChainedBody::RootPublish(_) if self.fold.root_published().is_some_and(|root| root.at > metadata.position) => {
                    Ok(Applied::Control)
                }
                ChainedBody::RootPublish(root_publish) => {
                    require_catalog_codec(root_publish.codec)?;
                    self.pressure.set_live(self.partition.value().live().live_batch_bytes());
                    self.fold.root_published = Some(RootPublished { at: metadata.position, term, root_publish });
                    if let Some(root) = own_root {
                        self.fold.root = root;
                        let leader = self.leader.as_mut().ok_or_else(term_ended)?;
                        leader.flushing = None;
                        let flushed = (self.clock)().0.div_euclid(1_000_000);
                        self.status.send_modify(|status| {
                            status.last_flush_epoch_seconds = flushed;
                            status.flush_cuts = status.flush_cuts.saturating_add(1);
                        });
                    }
                    Ok(Applied::Control)
                }
                _ => return Err(invalid("The replica log carries an unexpected kernel frame")),
            }
        };
        if own && let Some(leader) = &mut self.leader {
            if retired { leader.retirement = None; }
            crate::appender::complete_record(&mut leader.pending, Some(sequence), outcome);
        }
        if self.flush_due() { self.start_flush()?; }
        Ok(())
    }

    pub(super) async fn apply_table_retirements(&mut self, at: Pos, batch: DropTableBatch) -> Result<()> {
        if self.fold.step(at, &CatalogEvent::RetireTables(batch), &self.partition).await? != Decision::Applied {
            return Err(invalid("The catalog refused an ordered table retirement"));
        }
        self.pressure.observe(&self.fold.head.catalog);
        self.rebase_serving()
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
    pub(super) fn observe_transaction(&mut self, replica: ReplicaPosition, key: TransactionKey, source: SourcePosition, chain: Digest) -> Result<()> {
        let at = kernel_position(replica, &self.logs)?;
        self.fold.applied_transaction(at, key, source, chain);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_index::catalog::pages::read::PageCache;
    use rtdb_storage::{MemoryStore, ObjectStore};
    use rtdb_trie::TrieConfig;
    use rtdb_types::{Term, TxId, kernel::DatabaseId};

    #[tokio::test]
    async fn recovery_catalog_step_installs_a_head_without_absorbing_rows() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let head = HeadState::empty(
            DatabaseId([3; 32]),
            FoldMeta::new([3; 16]),
            &store,
            PageCache::new(rtdb_types::MemoryBudget::new(1 << 20)),
            TrieConfig::default(),
            rtdb_types::LineageKeys::for_tests(),
        );
        let partition = PartitionState::empty(TrieConfig::default(), rtdb_types::LineageKeys::for_tests()).unwrap();
        let before = Arc::clone(partition.value().live());
        let mut fold = CatalogFold {
            root: Arc::clone(&head.catalog),
            head,
            root_published: None,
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
            DatabaseId([3; 32]),
            FoldMeta::new([3; 16]),
            &store,
            PageCache::new(rtdb_types::MemoryBudget::new(1 << 20)),
            TrieConfig::default(),
            rtdb_types::LineageKeys::for_tests(),
        );
        let expected = Header {
            prev: [0x22; 32],
            replay_from: Some(Pos(3)),
        };
        let mut fold = CatalogFold {
            root: Arc::clone(&head.catalog),
            head,
            root_published: None,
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
        assert!(fold.check_kernel_link(&frame, Pos(5), stored).is_err());
        assert_eq!(fold.header(), expected);

        frame.header = expected;
        let next = fold.check_kernel_link(&frame, Pos(5), stored).unwrap();
        fold.advance_header(next);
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
        use rtdb_types::{StorageEpoch, kernel::Publication};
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
        let make = |table_oid| {
            PublishRecord::new(
                &Publication {
                    table_oid,
                    base: Pos(1),
                    inputs: vec![],
                    tail: Some((Pos(0), Pos(1))),
                    outputs: vec![],
                    drop_markers_below: None,
                    absorbs_erase: None, horizon: None,
                },
                vec![],
            )
            .unwrap()
        };
        let expected = make(7);
        let other = make(8);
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
        let cut = FrozenCut::capture(
            hi, Pos(1), SourcePosition(0), [3; 32], &FoldMeta::new([3; 16]),
            Arc::new(TableCatalog::default()),
        ).unwrap();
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
    fn recovery_flush_authenticates_the_publication_in_both_waiting_phases() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let head = HeadState::empty(
            DatabaseId([3; 32]),
            FoldMeta::new([3; 16]),
            &store,
            PageCache::new(rtdb_types::MemoryBudget::new(1 << 20)),
            TrieConfig::default(),
            rtdb_types::LineageKeys::for_tests(),
        );
        let body = RootPublish {
            through: Pos(5),
            root: head.catalog.top_digest().unwrap(),
            codec: CATALOG_CODEC,
            chain: [0x12; 32],
            fold: head.catalog.fold_digest().unwrap(),
            t_through: Timestamp(42),
        };
        let expected = || PendingPublication {
            at: Pos(7),
            body: body.clone(),
            image: Arc::clone(&head.catalog),
        };
        let frame = ChainedBody::RootPublish(body.clone());
        let substituted = ChainedBody::RootPublish(RootPublish {
            root: [0x17; 32],
            ..body.clone()
        });
        for phase in [
            Flushing::RootPublishing {
                expected: expected(),
                durable: Box::pin(async { Ok(()) }),
            },
            Flushing::AwaitingReadback(expected()),
        ] {
            let pending = phase.root_publication().unwrap();
            assert!(pending.check(Pos(7), &frame).is_ok());
            assert!(Arc::ptr_eq(&pending.image, &head.catalog));
            assert!(pending.check(Pos(8), &frame).is_err());
            assert!(pending.check(Pos(7), &substituted).is_err());
            assert!(pending.check(Pos(7), &ChainedBody::Claim([0; 16])).is_err());
        }
    }

    #[test]
    fn recovery_flush_refuses_to_freeze_a_different_replica_position() {
        let head = FoldMeta::new([3; 16]);
        let schema = Arc::new(TableCatalog::default());
        for tx_id in [TxId(-1), TxId(2), TxId(4)] {
            let key = TransactionKey {
                tx_id,
                system_time: Timestamp(42),
            };
            let refused = FrozenCut::capture(
                key,
                Pos(3),
                SourcePosition(0),
                [3; 32],
                &head,
                Arc::clone(&schema),
            );
            assert_eq!(
                refused.err().unwrap().message.as_deref(),
                Some("The frozen transaction is at a different log position"),
            );
        }
    }

    #[test]
    fn recovery_flush_keeps_the_fold_metadata_of_the_frozen_cut() {
        let database_id = [3; 16];
        let head = FoldMeta::new(database_id);
        let hi = TransactionKey {
            tx_id: TxId(3),
            system_time: Timestamp(42),
        };
        let early_table = rtdb_types::TableRef::new("public", "inventory");
        let late_table = rtdb_types::TableRef::new("public", "orders");
        let schema = Arc::new(TableCatalog::default().with_entries_for([early_table.clone()]).unwrap());
        let frozen = FrozenCut::capture(hi, Pos(3), SourcePosition(3), [3; 32], &head, schema).unwrap();
        let next = TransactionKey {
            tx_id: TxId(4),
            system_time: Timestamp(43),
        };
        let schema = Arc::new(frozen.schema.with_entries_for([late_table.clone()]).unwrap());
        let later = FrozenCut::capture(next, Pos(4), SourcePosition(4), [4; 32], &frozen.meta, schema).unwrap();
        assert_eq!(frozen.meta.head().basis, Basis::new(database_id, 3));
        assert_eq!(frozen.meta.head().system_time, hi.system_time);
        assert_eq!(frozen.chain, [3; 32]);
        assert_eq!(later.chain, [4; 32]);
        assert_eq!(frozen.schema.entry(&early_table), later.schema.entry(&early_table));
        assert!(frozen.schema.entry(&late_table).is_none());
        assert!(later.schema.entry(&late_table).is_some());
        assert!(FrozenCut::capture(
            hi, Pos(3), SourcePosition(3), [3; 32], &later.meta, Arc::clone(&later.schema),
        ).is_err());
    }
}
