use std::collections::BTreeMap;
use std::sync::Arc;

use futures::future::BoxFuture;
use rtdb_format::{PublishRecord, envelope::chained::{ChainedBody, ChainedReplicaFrame}};
use rtdb_index::{
    Cut, PartitionState,
    catalog::{BoundedCatalog, CatalogEvent, Decision, FoldImage},
    fold_meta::FoldMeta,
    head::HeadState,
};
use rtdb_storage::reclaim::names::legacy_incarnation;
use rtdb_types::{
    Anomaly, ReplicaPosition, Result, TransactionKey,
    kernel::{Announce, Digest, Header, KeyName, Pos, Removed},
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
/// root, the kernel chain, and the log positions of the live transactions a flush tail can end at.
/// Only the writer moves `root`, the image its next delta is written against.
///
/// `head`'s live index is the one at open and is never read: the partition owns the live rows, and takes `head`'s
/// catalog and file view only when an `Announce` absorbs the cut, so no row is read both from a file and the live index.
pub(super) struct CatalogFold {
    head: HeadState,
    announced: Option<Announced>,
    root: Arc<BoundedCatalog>,
    /// The next kernel header, seeded from read-back when reopening a retained prefix.
    header: Option<Header>,
    live: BTreeMap<Pos, TransactionKey>,
    /// The cut of flush publications applied but not yet announced, absorbed when their `Announce` is read back.
    cut: Option<TransactionKey>,
}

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
            cut: None,
        })
    }

    pub(super) fn catalog(&self) -> &Arc<BoundedCatalog> { &self.head.catalog }
    pub(super) fn announced(&self) -> Option<&Announced> { self.announced.as_ref() }

    pub(super) fn header(&self) -> Header {
        self.header.unwrap_or_else(|| Header {
            prev: rtdb_fold::digest::chain_seed(self.head.catalog.incarnation()),
            replay_from: None,
        })
    }

    /// Records where a transaction that the live index now holds was read back.
    pub(super) fn applied_transaction(&mut self, at: Pos, key: TransactionKey) { self.live.insert(at, key); }

    /// The newest live transaction and its log position: the cut a flush freezes at.
    fn head(&self) -> Option<(Pos, TransactionKey)> { self.live.last_key_value().map(|(at, key)| (*at, *key)) }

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

    /// Steps the catalog and its file view, loading the leaf pages the event decides against first.
    async fn step(&mut self, at: Pos, event: &CatalogEvent) -> Result<()> {
        let tables = self.head.touched_tables(event);
        self.head = self.head.make_resident(&tables).await?.step(at, event)?;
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
        partition.install_head(Arc::clone(&self.head.catalog), Arc::clone(&self.head.meta),
            Arc::clone(self.head.snapshot.trie_catalog_ref()));
        partition.absorb(hi)?;
        self.live.retain(|_, key| key.tx_id > hi.tx_id);
        Ok(())
    }
}

fn database_incarnation(catalog: &BoundedCatalog) -> [u8; 16] {
    catalog.incarnation().0[16..].try_into().expect("a 32-byte incarnation")
}

/// The transaction and Fold metadata captured before the cut starts writing files.
#[derive(Clone)]
pub(super) struct FrozenCut {
    hi: TransactionKey,
    meta: Arc<FoldMeta>,
}

impl FrozenCut {
    fn capture(hi: TransactionKey, through: Pos, metadata: &FoldMeta) -> Result<Self> {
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
        })
    }
}

/// A leader's flush cut, from writing its files to reading back its `Announce`.
/// Admission keeps running throughout: rows above the cut stay in the live index.
pub(super) enum Flushing {
    Writing { cut: FrozenCut, files: BoxFuture<'static, Result<Vec<PublishRecord>>> },
    /// The cut's publications are appended; its root is written once the last of them is read back.
    Publishing { cut: FrozenCut, remaining: usize },
    Announcing(BoxFuture<'static, Result<()>>),
    AwaitingReadback,
}

pub(super) enum FlushEvent {
    Written(Result<Vec<PublishRecord>>),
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
        let metadata = self
            .serving
            .as_ref()
            .map(|serving| serving.classic_write_authority())
            .unwrap_or(self.fold.head.meta.as_ref());
        let cut = FrozenCut::capture(hi, through, metadata)?;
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
                leader.flushing = Some(Flushing::Publishing { cut, remaining: publications.len() });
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
    fn announce_cut(&mut self, cut: FrozenCut) -> Result<()> {
        let hi = cut.hi;
        let keys = self.serving.as_ref().and_then(|serving| serving.key_generation())
            .map(|generation| KeyName { domain: legacy_incarnation(uuid::Uuid::from_bytes(database_incarnation(&self.fold.head.catalog))), generation })
            .into_iter().collect::<Vec<_>>();
        let intake_hw = u64::try_from(hi.tx_id.0).map_err(|_| invalid("A flushed transaction precedes the log"))?;
        let through = Pos(intake_hw);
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
        let since = std::mem::replace(&mut self.fold.root, Arc::clone(&catalog));
        self.fold.head.catalog = Arc::clone(&catalog);
        let chain = self.fold.header().prev;
        let store = Arc::clone(self.logs.store());
        let memory = Arc::clone(&self.resolve.memory);
        let leader = self.leader.as_mut().ok_or_else(term_ended)?;
        let appender = leader.appender.clone();
        leader.flushing = Some(Flushing::Announcing(Box::pin(async move {
            let root = write_root(&catalog, &since, through, &store).await?;
            let announce = Announce {
                through,
                root: root.digest,
                codec: CATALOG_CODEC,
                keys,
                chain,
                fold: catalog.fold_digest(),
                t_through: hi.system_time,
            };
            let write = PendingWrite::new(WriteBody::Kernel(ChainedBody::Announce(announce)), None, &memory)?;
            appender.append_durable(appender.reserve()?, write).await.map(|_| ())
        })));
        Ok(())
    }

    /// Every node folds a read-back kernel frame into its catalog; only the writer announces and trims.
    pub(super) async fn apply_kernel(&mut self, record: KernelRecord) -> Result<()> {
        let KernelRecord { metadata, frame, stored, .. } = record;
        let at = kernel_position(metadata.position, &self.logs)?;
        self.fold.link(&frame, at, stored)?;
        let ChainedReplicaFrame { term, sequence, body, .. } = frame;
        let own = self.leader.as_ref().is_some_and(|leader| leader.term == term);
        let outcome = if at <= self.fold.head.catalog.at() {
            Ok(Applied::Control)
        } else {
            match body {
                ChainedBody::Publication(record) => {
                    self.fold.head.catalog.tries(&record.publication().table).await?;
                    let decision = self.fold.head.catalog.decide(at, record.publication());
                    let tail = record.publication().tail;
                    if decision == Decision::Applied {
                        self.fold.step(at, &CatalogEvent::Publish(record)).await?;
                        if let Some(tail) = tail { self.fold.publish_cut(tail)?; }
                        self.pressure.observe(&self.fold.head.catalog);
                    }
                    if own && tail.is_some() {
                        if decision != Decision::Applied {
                            return Err(invalid(format!("The writer's own flush publication was refused: {decision:?}")));
                        }
                        let leader = self.leader.as_mut().ok_or_else(term_ended)?;
                        if let Some(Flushing::Publishing { cut, remaining }) = &mut leader.flushing {
                            *remaining = remaining.checked_sub(1)
                                .ok_or_else(|| invalid("A flush publication applied more than once"))?;
                            if *remaining == 0 {
                                let cut = cut.clone();
                                self.announce_cut(cut)?;
                            }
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
    pub(super) fn observe_transaction(&mut self, replica: ReplicaPosition, key: TransactionKey) -> Result<()> {
        let at = kernel_position(replica, &self.logs)?;
        self.fold.applied_transaction(at, key);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_index::catalog::PageCache;
    use rtdb_storage::{MemoryStore, ObjectStore};
    use rtdb_trie::TrieConfig;
    use rtdb_types::{Term, TermSequence, Timestamp, TxId, kernel::Incarnation};

    #[test]
    fn recovery_readback_rejects_a_substituted_replay_pointer() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let head = HeadState::empty(
            Incarnation([3; 32]),
            FoldMeta::new([3; 16]),
            &store,
            PageCache::new(1 << 20),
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
            cut: None,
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

    #[test]
    fn recovery_flush_keeps_the_fold_metadata_of_the_frozen_cut() {
        let incarnation = [3; 16];
        let head = FoldMeta::new(incarnation);
        let hi = TransactionKey {
            tx_id: TxId(3),
            system_time: Timestamp(42),
        };
        let frozen = FrozenCut::capture(hi, Pos(3), &head).unwrap();
        let next = TransactionKey {
            tx_id: TxId(4),
            system_time: Timestamp(43),
        };
        let later = FrozenCut::capture(next, Pos(4), &frozen.meta).unwrap();
        assert_eq!(frozen.meta.head().basis, Basis::new(incarnation, 3));
        assert_eq!(frozen.meta.head().system_time, hi.system_time);
        assert!(FrozenCut::capture(hi, Pos(3), &later.meta).is_err());
    }
}
