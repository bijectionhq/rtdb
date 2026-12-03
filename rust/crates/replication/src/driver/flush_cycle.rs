use std::collections::BTreeMap;
use std::sync::Arc;

use futures::future::BoxFuture;
use rtdb_format::{envelope::chained::{ChainedBody, ChainedReplicaFrame}, log::proto};
use rtdb_index::{
    PartitionState, TrieCatalog,
    catalog::{BoundedCatalog, CatalogEvent, Decision, FoldImage},
    fold_meta::FoldMeta,
};
use rtdb_storage::reclaim::names::legacy_incarnation;
use rtdb_types::{
    Anomaly, ReplicaPosition, Result, TransactionKey,
    kernel::{Announce, Digest, KeyName, Pos, Publication, Removed},
};

use super::{LeaderState, ReplicationDriver, invalid, term_ended};
use crate::appender::{Applied, PendingWrite, WriteBody};
use crate::flush::{file_meta, flush_cut, write_root};
use crate::logs::KernelRecord;
use crate::open::{Announced, RecoveredPartition, kernel_position};

/// The codec an `Announce` names for the catalog's paged image.
const CATALOG_CODEC: u64 = 1;

/// What every node folds from the kernel frames it reads back: the catalog, the newest announced root, the kernel
/// chain, and the log positions of the live transactions a flush tail can end at.
/// Only the writer moves `root`, the image its next delta is written against.
pub(super) struct CatalogFold {
    catalog: Arc<BoundedCatalog>,
    announced: Option<Announced>,
    root: Arc<BoundedCatalog>,
    /// Unknown after an open until the first kernel frame is read back, whose `prev` it adopts.
    chain: Option<Digest>,
    live: BTreeMap<Pos, TransactionKey>,
    /// The cut of flush publications applied but not yet announced, absorbed when their `Announce` is read back.
    cut: Option<TransactionKey>,
}

impl CatalogFold {
    pub(super) fn open(recovered: &RecoveredPartition) -> Self {
        Self { catalog: Arc::clone(&recovered.catalog), announced: recovered.announced.clone(), root: Arc::clone(&recovered.catalog),
            chain: None, live: BTreeMap::new(), cut: None }
    }

    pub(super) fn catalog(&self) -> &Arc<BoundedCatalog> { &self.catalog }
    pub(super) fn announced(&self) -> Option<&Announced> { self.announced.as_ref() }

    /// The chain a new term's first kernel frame names as its `prev`.
    pub(super) fn chain(&self) -> Digest {
        self.chain.unwrap_or_else(|| rtdb_fold::digest::chain_seed(self.catalog.incarnation()))
    }

    /// Records where a transaction that the live index now holds was read back.
    pub(super) fn applied_transaction(&mut self, at: Pos, key: TransactionKey) { self.live.insert(at, key); }

    /// The newest live transaction and its log position: the cut a flush freezes at.
    fn head(&self) -> Option<(Pos, TransactionKey)> { self.live.last_key_value().map(|(at, key)| (*at, *key)) }

    fn link(&mut self, frame: &ChainedReplicaFrame, stored: Digest) -> Result<()> {
        if self.chain.is_some_and(|chain| chain != frame.header.prev) {
            return Err(invalid("A kernel frame does not chain from the previous one"));
        }
        self.chain = Some(rtdb_fold::digest::chain_link(frame.header.prev, stored));
        Ok(())
    }

    /// Steps the catalog, loading the leaf pages it decides against first.
    async fn step(&mut self, at: Pos, event: &CatalogEvent) -> Result<()> {
        match event {
            CatalogEvent::Publish(publication, _) => { self.catalog.tries(&publication.table).await?; }
            CatalogEvent::Removed(_) => {
                for table in self.catalog.tables().cloned().collect::<Vec<_>>() { self.catalog.tries(&table).await?; }
            }
            _ => {}
        }
        self.catalog = Arc::new(self.catalog.step(at, event)
            .map_err(|refusal| Anomaly::fault("rtdb.replication/catalog-refused", format!("A decided kernel frame was refused: {refusal:?}")))?);
        Ok(())
    }

    fn publish_cut(&mut self, tail: (Pos, Pos)) -> Result<()> {
        let hi = *self.live.get(&tail.1).ok_or_else(|| invalid("A flush tail ends at no live transaction"))?;
        self.cut = Some(self.cut.map_or(hi, |cut| cut.max(hi)));
        Ok(())
    }

    /// Absorbs the announced cut: the live rows at or below it are now read from its files.
    fn absorb(&mut self, partition: &PartitionState) -> Result<()> {
        let Some(hi) = self.cut.take() else { return Ok(()); };
        let value = partition.value();
        let meta = match value.head() {
            Ok(head) => head.meta,
            Err(_) => Arc::new(FoldMeta::new(database_incarnation(&self.catalog))),
        };
        partition.install_head(Arc::clone(&self.catalog), meta, Arc::new(TrieCatalog::default()));
        partition.absorb(hi)?;
        self.live.retain(|_, key| key.tx_id > hi.tx_id);
        Ok(())
    }
}

fn database_incarnation(catalog: &BoundedCatalog) -> [u8; 16] {
    catalog.incarnation().0[16..].try_into().expect("a 32-byte incarnation")
}

/// A leader's flush cut, from writing its files to reading back its `Announce`.
/// Admission keeps running throughout: rows above the cut stay in the live index.
pub(super) enum Flushing {
    Writing { hi: TransactionKey, files: BoxFuture<'static, Result<Vec<proto::Publication>>> },
    /// The cut's publications are appended; its root is written once the last of them is read back.
    Publishing { hi: TransactionKey, remaining: usize },
    Announcing(BoxFuture<'static, Result<()>>),
    AwaitingReadback,
}

pub(super) enum FlushEvent {
    Written(Result<Vec<proto::Publication>>),
    Announced(Result<()>),
}

pub(super) async fn pending_flush(flushing: &mut Option<Flushing>) -> FlushEvent {
    match flushing {
        Some(Flushing::Writing { files, .. }) => FlushEvent::Written(files.as_mut().await),
        Some(Flushing::Announcing(future)) => FlushEvent::Announced(future.as_mut().await),
        Some(Flushing::Publishing { .. } | Flushing::AwaitingReadback) | None => futures::future::pending().await,
    }
}

impl LeaderState {
    pub(super) fn enqueue_kernel(&mut self, body: ChainedBody, completion: Option<tokio::sync::oneshot::Sender<Result<Applied>>>,
        memory: &Arc<rtdb_columnar::MemoryBudget>) -> Result<Arc<PendingWrite>> {
        let write = PendingWrite::new(WriteBody::Kernel(body), NO_BLOCK, completion, memory)?;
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
        let frozen = self.partition.freeze()?;
        if frozen.hi() != hi { return Err(invalid("The frozen cut is not the newest read-back transaction")); }
        let catalog = Arc::clone(&self.fold.catalog);
        let store = Arc::clone(self.logs.store());
        let memory = Arc::clone(&self.resolve.memory);
        leader.flushing = Some(Flushing::Writing { hi, files: Box::pin(async move {
            flush_cut(&frozen, through, &catalog, &store, &memory).await
        }) });
        Ok(())
    }

    pub(super) async fn flush_finished(&mut self, event: FlushEvent) -> Result<()> {
        let leader = self.leader.as_mut().ok_or_else(term_ended)?;
        match event {
            FlushEvent::Written(result) => {
                let Some(Flushing::Writing { hi, .. }) = leader.flushing.take() else { return Err(invalid("A flush wrote files it did not start")); };
                let publications = result?;
                if publications.is_empty() { return Ok(()); }
                let memory = Arc::clone(&self.resolve.memory);
                leader.flushing = Some(Flushing::Publishing { hi, remaining: publications.len() });
                for publication in publications {
                    leader.enqueue_kernel(ChainedBody::Publication(publication), None, &memory)?;
                }
            }
            FlushEvent::Announced(result) => {
                result?;
                leader.flushing = Some(Flushing::AwaitingReadback);
                let flushed = (self.clock)().0.div_euclid(1_000_000);
                self.status.send_modify(|status| {
                    status.last_flush_epoch_seconds = flushed;
                    status.flush_cuts = status.flush_cuts.saturating_add(1);
                });
            }
        }
        Ok(())
    }

    /// The cut's last publication is read back: the writer records the cut in the fold image, writes the pages named
    /// since the previous root, and announces the new one.
    fn announce_cut(&mut self, hi: TransactionKey) -> Result<()> {
        let keys = self.serving.as_ref().and_then(|serving| serving.key_generation())
            .map(|generation| KeyName { domain: legacy_incarnation(uuid::Uuid::from_bytes(database_incarnation(&self.fold.catalog))), generation })
            .into_iter().collect::<Vec<_>>();
        let intake_hw = u64::try_from(hi.tx_id.0).map_err(|_| invalid("A flushed transaction precedes the log"))?;
        let catalog = Arc::new(self.fold.catalog.with_fold(FoldImage { intake_hw, t_through: hi.system_time, ..self.fold.catalog.fold().clone() }));
        let since = std::mem::replace(&mut self.fold.root, Arc::clone(&catalog));
        self.fold.catalog = Arc::clone(&catalog);
        let chain = self.fold.chain();
        let store = Arc::clone(self.logs.store());
        let memory = Arc::clone(&self.resolve.memory);
        let leader = self.leader.as_mut().ok_or_else(term_ended)?;
        let appender = leader.appender.clone();
        leader.flushing = Some(Flushing::Announcing(Box::pin(async move {
            let root = write_root(&catalog, &since, &store).await?;
            let announce = Announce { through: catalog.at(), root: root.digest, codec: CATALOG_CODEC, keys, chain, fold: root.digest,
                t_through: hi.system_time };
            let write = PendingWrite::new(WriteBody::Kernel(ChainedBody::Announce(announce)), NO_BLOCK, None, &memory)?;
            appender.append_durable(write).await.map(|_| ())
        })));
        Ok(())
    }

    /// Every node folds a read-back kernel frame into its catalog; only the writer announces and trims.
    pub(super) async fn apply_kernel(&mut self, record: KernelRecord) -> Result<()> {
        let KernelRecord { metadata, frame, stored, .. } = record;
        self.fold.link(&frame, stored)?;
        let at = kernel_position(metadata.position, &self.logs)?;
        let ChainedReplicaFrame { term, sequence, body, .. } = frame;
        let own = self.leader.as_ref().is_some_and(|leader| leader.term == term);
        let outcome = if at <= self.fold.catalog.at() {
            Ok(Applied::Control)
        } else {
            match body {
                ChainedBody::Publication(wire) => {
                    let files = wire.outputs.iter().map(file_meta).collect::<Result<Vec<_>>>()?;
                    let publication = Publication::try_from(wire)?;
                    self.fold.catalog.tries(&publication.table).await?;
                    let decision = self.fold.catalog.decide(at, &publication);
                    let tail = publication.tail;
                    if decision == Decision::Applied {
                        self.fold.step(at, &CatalogEvent::Publish(publication, files)).await?;
                        if let Some(tail) = tail { self.fold.publish_cut(tail)?; }
                        self.pressure.observe(&self.fold.catalog);
                    }
                    if own && tail.is_some() {
                        if decision != Decision::Applied {
                            return Err(invalid(format!("The writer's own flush publication was refused: {decision:?}")));
                        }
                        let leader = self.leader.as_mut().ok_or_else(term_ended)?;
                        if let Some(Flushing::Publishing { hi, remaining }) = &mut leader.flushing {
                            *remaining -= 1;
                            if *remaining == 0 { let hi = *hi; self.announce_cut(hi)?; }
                        }
                    }
                    Ok(Applied::Publication(decision))
                }
                ChainedBody::Removed(Removed { names }) => {
                    self.fold.step(at, &CatalogEvent::Removed(names)).await?;
                    Ok(Applied::Control)
                }
                ChainedBody::Announce(announce) => {
                    self.fold.absorb(&self.partition)?;
                    self.pressure.set_live(self.partition.value().live().live_batch_bytes());
                    let previous = self.fold.announced.replace(Announced { at: metadata.position, term, announce });
                    if own {
                        let leader = self.leader.as_mut().ok_or_else(term_ended)?;
                        leader.flushing = None;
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
    pub(super) fn enqueue_publication(&mut self, publication: proto::Publication,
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
    pub(super) fn observe_transaction(&mut self, replica: ReplicaPosition, key: TransactionKey) -> Result<()> {
        let at = kernel_position(replica, &self.logs)?;
        self.fold.applied_transaction(at, key);
        Ok(())
    }
}

/// Kernel frames are never offloaded, so the block that names an offloaded body does not apply to them.
const NO_BLOCK: rtdb_types::BlockIndex = rtdb_types::BlockIndex(-1);
