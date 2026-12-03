use std::sync::Arc;

use futures::future::BoxFuture;
use rtdb_format::envelope::chained::{ChainedBody, ChainedReplicaFrame};
use rtdb_index::catalog::{CatalogEvent, Decision};
use rtdb_types::{
    Anomaly, Result,
    kernel::{Publication, Removed},
};

use super::{LeaderState, ReplicationDriver, invalid, term_ended};
use crate::appender::{Applied, PendingWrite, WriteBody};
use crate::flush::{FlushOutputs, flush_cut};
use crate::logs::KernelRecord;
use crate::open::{Announced, kernel_position};

/// A leader's flush cut, from writing its files to reading back its `Announce`.
/// Admission keeps running throughout: rows above `hi` stay in the live index.
pub(super) enum Flushing {
    Writing(BoxFuture<'static, Result<FlushOutputs>>),
    Appending(BoxFuture<'static, Result<()>>),
    AwaitingReadback,
}

pub(super) enum FlushEvent {
    Written(Result<FlushOutputs>),
    Appended(Result<()>),
}

pub(super) async fn pending_flush(flushing: &mut Option<Flushing>) -> FlushEvent {
    match flushing {
        Some(Flushing::Writing(future)) => FlushEvent::Written(future.as_mut().await),
        Some(Flushing::Appending(future)) => FlushEvent::Appended(future.as_mut().await),
        Some(Flushing::AwaitingReadback) | None => futures::future::pending().await,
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

    /// Freezes the live index at its newest applied batch and writes its files off the event loop.
    pub(super) fn start_flush(&mut self) -> Result<()> {
        let leader = self.leader.as_mut().ok_or_else(term_ended)?;
        if leader.flushing.is_some() { return Ok(()); }
        let value = self.partition.value();
        let Some(hi) = value.live().latest_completed_tx() else { return Ok(()); };
        let frozen = value.live().freeze(hi)?;
        let catalog = Arc::clone(&self.catalog);
        let store = Arc::clone(self.logs.store());
        let memory = Arc::clone(&self.resolve.memory);
        leader.flushing = Some(Flushing::Writing(Box::pin(async move {
            flush_cut(&frozen, &catalog, &store, &memory).await
        })));
        Ok(())
    }

    pub(super) async fn flush_finished(&mut self, event: FlushEvent) -> Result<()> {
        let leader = self.leader.as_mut().ok_or_else(term_ended)?;
        match event {
            FlushEvent::Written(result) => {
                let outputs = match result {
                    Ok(outputs) => outputs,
                    Err(error) => { leader.flushing = None; return Err(error); }
                };
                let memory = Arc::clone(&self.resolve.memory);
                for publication in outputs.framed {
                    leader.enqueue_kernel(ChainedBody::Publication(publication), None, &memory)?;
                }
                let announce = PendingWrite::new(WriteBody::Kernel(ChainedBody::Announce(outputs.announce)), NO_BLOCK, None, &memory)?;
                leader.pending.push_back(Arc::clone(&announce));
                let appender = leader.appender.clone();
                leader.flushing = Some(Flushing::Appending(Box::pin(async move {
                    appender.append_durable(announce).await.map(|_| ())
                })));
            }
            FlushEvent::Appended(result) => {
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

    /// Every node folds a read-back kernel frame into its catalog; only the writer trims.
    pub(super) async fn apply_kernel(&mut self, record: KernelRecord) -> Result<()> {
        let KernelRecord { metadata, frame, .. } = record;
        let ChainedReplicaFrame { term, sequence, body, .. } = frame;
        let at = kernel_position(metadata.position, &self.logs)?;
        let outcome = match body {
            ChainedBody::Publication(wire) => {
                let publication = Publication::try_from(wire)?;
                let decision = self.catalog.decide(at, &publication);
                if decision == Decision::Applied {
                    self.catalog = Arc::new(self.catalog.step(at, &CatalogEvent::Publish(publication.clone()))
                        .map_err(|refusal| invalid(format!("An applied publication was refused: {refusal:?}")))?);
                    if let Some((_, hi)) = publication.tail {
                        self.partition.absorb(hi)?;
                        self.pressure.set_live(self.partition.value().live().live_batch_bytes());
                    }
                    self.pressure.observe(&self.catalog);
                }
                Ok(Applied::Publication(decision))
            }
            ChainedBody::Removed(Removed { names }) => {
                self.catalog = Arc::new(self.catalog.step(at, &CatalogEvent::Removed(names))
                    .map_err(|refusal| Anomaly::fault("rtdb.replication/removed-live", format!("{refusal:?}")))?);
                Ok(Applied::Control)
            }
            ChainedBody::Announce(announce) => {
                if announce.root != self.catalog.top_digest() {
                    return Err(invalid("The announced root differs from the folded catalog"));
                }
                let previous = self.announced.replace(Announced { at: metadata.position, term, announce });
                if let Some(leader) = &mut self.leader && leader.term == term {
                    leader.flushing = None;
                    if let Some(previous) = previous { self.logs.trim_replica_through(previous.at).await?; }
                }
                Ok(Applied::Control)
            }
            _ => return Err(invalid("The replica log carries an unexpected kernel frame")),
        };
        if let Some(leader) = &mut self.leader && leader.term == term {
            crate::appender::complete_record(&mut leader.pending, Some(sequence), outcome);
        }
        self.record_applied(metadata.position)?;
        if self.flush_due() { self.start_flush()?; }
        Ok(())
    }

    /// Compaction and the collector reach the log through the writer's term, as `Publish` and `Removed`.
    pub(super) fn enqueue_publication(&mut self, publication: rtdb_format::log::proto::Publication,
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
}

/// Kernel frames are never offloaded, so the block that names an offloaded body does not apply to them.
const NO_BLOCK: rtdb_types::BlockIndex = rtdb_types::BlockIndex(-1);
