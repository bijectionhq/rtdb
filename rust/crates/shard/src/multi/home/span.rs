//! Home admission for one outstanding turn per principal (R79 S4, R87 X.13).

use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use rtdb_format::log_record::shard::ShardId;
use rtdb_shard_proof::record::{PlacedRecord as Record, ShardRecord};
use rtdb_tx::transact::SpanGrant;
use rtdb_value::{coord::Version, error::{Anomaly, Result}};

pub(crate) fn busy() -> Anomaly {
    Anomaly::from_code(crate::errors::SPAN_BUSY, "No SPAN turn is available")
}

pub(crate) fn owners(placement: &rtdb_fold_persisted::history::ShardPlacement) -> impl Iterator<Item = ShardId> + '_ {
    std::iter::once(ShardId::HOME).chain(placement.shards()
        .filter(|shard| *shard != ShardId::HOME && !placement.ranges_of(*shard).is_empty()))
}

/// Home's database-wide turn admission.
#[derive(Debug)]
pub(super) struct SpanQueue {
    next: AtomicU64,
    turns: Mutex<BTreeMap<[u8; 32], Weak<SpanTurn>>>,
}

impl SpanQueue {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            next: AtomicU64::new(1),
            turns: Mutex::new(BTreeMap::new()),
        })
    }

    pub(super) fn admit(self: &Arc<Self>, principal: [u8; 32]) -> Result<Arc<SpanTurn>> {
        let mut turns = self.turns.lock().unwrap_or_else(|error| error.into_inner());
        if turns.contains_key(&principal) {
            return Err(busy());
        }
        let ticket = self.next.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |ticket| ticket.checked_add(1))
            .map_err(|_| busy())?;
        let turn = Arc::new(SpanTurn { grant: SpanGrant { principal, ticket }, queue: Arc::downgrade(self), granted: AtomicBool::new(false) });
        turns.insert(principal, Arc::downgrade(&turn));
        Ok(turn)
    }

    pub(super) fn get(&self, grant: SpanGrant) -> Result<Arc<SpanTurn>> {
        let turn = self.turns.lock().unwrap_or_else(|error| error.into_inner()).get(&grant.principal).and_then(Weak::upgrade)
            .ok_or_else(busy)?;
        if turn.grant != grant || turn.granted.load(Ordering::Relaxed) {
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
    granted: AtomicBool,
}

impl SpanTurn {
    pub(crate) fn grant(&self) -> SpanGrant { self.grant }

    // Called with Home's grant lock, which also serializes the admission lookup.
    pub(super) fn granted(&self) { self.granted.store(true, Ordering::Relaxed); }

    pub(super) fn release(&self) {
        if let Some(queue) = self.queue.upgrade() {
            let mut turns = queue.turns.lock().unwrap_or_else(|error| error.into_inner());
            if turns.get(&self.grant.principal).is_some_and(|turn| std::ptr::eq(turn.as_ptr(), self)) {
                turns.remove(&self.grant.principal);
            }
        }
    }
}

impl Drop for SpanTurn {
    fn drop(&mut self) { self.release(); }
}

impl super::HomeState {
    pub(super) fn land_xact(&mut self, shard: ShardId, record: &Record) {
        self.xacts.landed(shard, record);
        if let Record::Shard(ShardRecord::Xact { v, .. }) = record {
            let v = Version(*v);
            if self.xacts.end(v).is_some() {
                self.release_span(v);
            }
        }
    }

    pub(super) fn void_xact(&mut self, v: Version) {
        self.xacts.void(v);
        self.release_span(v);
    }

    pub(super) fn release_span(&mut self, v: Version) {
        if let Some(turn) = self.span_decisions.remove(&v) {
            turn.release();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn span_admits_distinct_principals_and_a_turn_grants_only_once() {
        let queue = SpanQueue::new();
        let first = queue.admit([1; 32]).unwrap();
        let second = queue.admit([2; 32]).unwrap();
        assert_ne!(first.grant().ticket, second.grant().ticket);
        assert_eq!(queue.admit([1; 32]).unwrap_err().code, crate::errors::SPAN_BUSY);
        let old = first.grant();
        queue.get(old).unwrap().granted();
        assert_eq!(queue.get(old).unwrap_err().code, crate::errors::SPAN_BUSY);
        first.release();
        let replacement = queue.admit([1; 32]).unwrap();
        drop(first);
        assert_eq!(queue.get(replacement.grant()).unwrap().grant(), replacement.grant());
    }
}
