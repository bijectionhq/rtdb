//! FIFO admission for background turns before they enter the owner and grant queues (R79 S4).

use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use rtdb_format::log_record::shard::ShardId;
use rtdb_tx::transact::SpanGrant;
use rtdb_value::error::{Anomaly, Result};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

const SPAN_XACTS_MAX: usize = 1;
const SPAN_WAIT: Duration = Duration::from_secs(5);

pub(crate) fn busy() -> Anomaly {
    Anomaly::from_code(crate::errors::SPAN_BUSY, "No SPAN turn is available")
}

pub(crate) fn owners(placement: &rtdb_fold_persisted::history::ShardPlacement) -> impl Iterator<Item = ShardId> + '_ {
    std::iter::once(ShardId::HOME).chain(placement.shards()
        .filter(|shard| *shard != ShardId::HOME && !placement.ranges_of(*shard).is_empty()))
}

/// Home's separate wait queue and its one outstanding turn per principal.
#[derive(Debug)]
pub(super) struct SpanQueue {
    slots: Arc<Semaphore>,
    next: AtomicU64,
    turns: Mutex<BTreeMap<[u8; 32], Weak<SpanTurn>>>,
}

impl SpanQueue {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            slots: Arc::new(Semaphore::new(SPAN_XACTS_MAX)),
            next: AtomicU64::new(1),
            turns: Mutex::new(BTreeMap::new()),
        })
    }

    pub(super) async fn admit(self: &Arc<Self>, principal: [u8; 32]) -> Result<Arc<SpanTurn>> {
        let turn = {
            let mut turns = self.turns.lock().unwrap_or_else(|error| error.into_inner());
            if turns.contains_key(&principal) {
                return Err(busy());
            }
            let ticket = self.next.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |ticket| ticket.checked_add(1))
                .map_err(|_| busy())?;
            let turn = Arc::new(SpanTurn { grant: SpanGrant { principal, ticket }, queue: Arc::downgrade(self), permit: Mutex::new(None) });
            turns.insert(principal, Arc::downgrade(&turn));
            turn
        };
        let permit = tokio::time::timeout(SPAN_WAIT, Arc::clone(&self.slots).acquire_owned()).await
            .map_err(|_| busy())?.map_err(|_| busy())?;
        *turn.permit.lock().unwrap_or_else(|error| error.into_inner()) = Some(permit);
        Ok(turn)
    }

    pub(super) fn get(&self, grant: SpanGrant) -> Result<Arc<SpanTurn>> {
        let turn = self.turns.lock().unwrap_or_else(|error| error.into_inner()).get(&grant.principal).and_then(Weak::upgrade)
            .ok_or_else(busy)?;
        if turn.grant != grant || turn.permit.lock().unwrap_or_else(|error| error.into_inner()).is_none() {
            return Err(busy());
        }
        Ok(turn)
    }
}

/// A queued request owns the turn until it leaves the queue. An open Xact also owns it through the decision.
#[derive(Debug)]
pub(crate) struct SpanTurn {
    grant: SpanGrant,
    queue: Weak<SpanQueue>,
    permit: Mutex<Option<OwnedSemaphorePermit>>,
}

impl PartialEq for SpanTurn {
    fn eq(&self, other: &Self) -> bool { std::ptr::eq(self, other) }
}

impl Eq for SpanTurn {}

impl SpanTurn {
    pub(crate) fn grant(&self) -> SpanGrant { self.grant }

    pub(crate) fn release(&self) {
        let permit = self.permit.lock().unwrap_or_else(|error| error.into_inner()).take();
        if let Some(queue) = self.queue.upgrade() {
            let mut turns = queue.turns.lock().unwrap_or_else(|error| error.into_inner());
            if turns.get(&self.grant.principal).is_some_and(|turn| std::ptr::eq(turn.as_ptr(), self)) {
                turns.remove(&self.grant.principal);
            }
        }
        drop(permit);
    }
}

impl Drop for SpanTurn {
    fn drop(&mut self) { self.release(); }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn span_waiters_are_fifo_and_each_principal_has_one_turn() {
        let queue = SpanQueue::new();
        let first = queue.admit([1; 32]).await.unwrap();
        let mut second = std::pin::pin!(queue.admit([2; 32]));
        let mut third = std::pin::pin!(queue.admit([3; 32]));
        assert!(futures::poll!(&mut second).is_pending());
        assert!(futures::poll!(&mut third).is_pending());
        assert_eq!(queue.admit([2; 32]).await.unwrap_err().code, crate::errors::SPAN_BUSY);
        let old = first.grant();
        first.release();
        assert_eq!(queue.get(old).unwrap_err().code, crate::errors::SPAN_BUSY);
        assert!(futures::poll!(&mut third).is_pending());
        let next = second.await.unwrap();
        assert_eq!(next.grant().principal, [2; 32]);
        assert!(futures::poll!(&mut third).is_pending());
        drop(next);
        assert_eq!(third.await.unwrap().grant().principal, [3; 32]);
    }
}
