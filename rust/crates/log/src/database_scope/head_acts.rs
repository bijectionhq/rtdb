//! What a database's log may do to its head register, and the one call that replaces a head.

use std::sync::Arc;

use logkeeper_contract::{
    BatchSeal, Birth, DbRef, Head, HeadVersion, Heads, Next, ParkCheckpoint, Refusal, RetireUnborn, RetireUnbornOutcome, SealEnvelope, Sealed,
    SegmentId, Versioned, WriteResult,
};

use crate::scoped_head::{ScopedHeadRegisters, ScopedHeads};
use super::end_step::{self, After, Delivery, dispatch};

pub(super) type Route = end_step::Route<BatchSeal, SegmentId, Box<ParkCheckpoint>>;

pub(super) fn after(next: &Next) -> After {
    match next {
        Next::Hot { .. } => After::Hot,
        Next::Move { .. } => After::Moved,
        Next::Park { .. } => After::Parked,
        Next::End(_) => After::Ended,
    }
}

/// The head register as RTDB writes it. Every replacement of a head goes through [`Self::replace`], because nothing else
/// here reaches Logkeeper's seal. The other three writes leave the segment that a head names as it is.
#[derive(Clone)]
pub struct HeadActs(Arc<dyn Heads>);

impl HeadActs {
    pub(super) fn new(heads: Arc<dyn Heads>) -> Self { Self(heads) }

    pub(super) fn scoped(self, registers: Arc<ScopedHeadRegisters>) -> Self {
        Self(Arc::new(ScopedHeads { inner: self.0, registers, register_input: None }))
    }

    /// Replaces the head at the envelope's version through Logkeeper's seal. A route whose transition is not its own is
    /// refused before anything is sent.
    ///
    /// A writer requires the receipt of this call's own CAS. A private park can also settle when another finisher
    /// installed the identical record. Only a settled Cold head comes back from that operation.
    pub(super) async fn replace(&self, route: Route, envelope: SealEnvelope) -> WriteResult<Sealed> {
        let envelope = match dispatch(route, after(envelope.next())) {
            None => return Err(Refusal::InvalidBasis.into()),
            Some(Delivery::Plain) => envelope,
            Some(Delivery::Recover(held)) => envelope.recovering(held),
            Some(Delivery::Roll(from)) => envelope.rolling_from(from),
            Some(Delivery::ParkFromFence(fence)) => return self.0.park_from_fence(envelope, fence).await.map(Sealed::Settled),
        };
        self.0.seal(envelope).await
    }

    /// Creates the head of a new database.
    pub async fn birth(&self, db: &DbRef, birth: Birth) -> WriteResult<Versioned<Head>> { self.0.birth(db, birth).await }

    /// Occupies the key of a head that was never born.
    pub async fn retire_unborn(&self, order: RetireUnborn) -> WriteResult<RetireUnbornOutcome> {
        self.0.retire_unborn(order).await
    }

    /// Replaces the annex of an open head.
    pub(crate) async fn set_annex(&self, db: &DbRef, expected: HeadVersion, annex: bytes::Bytes) -> WriteResult<Versioned<Head>> {
        self.0.set_annex(db, expected, annex).await
    }

    /// Any envelope, for tests that prepare a head by hand.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub async fn seal(&self, envelope: SealEnvelope) -> WriteResult<Sealed> { self.0.seal(envelope).await }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_route_admits_only_its_own_transition() {
        let hot = Next::Hot { checkpoint: None, last_allowed: None };
        let end = crate::terminal::drop_seal(logkeeper_contract::Lsn(3));
        for route in [Route::Decided, Route::HandOff, Route::Roll(SegmentId(1)), Route::Resume] {
            assert!(dispatch(route.clone(), after(&hot)).is_some());
            assert!(dispatch(route, after(&end)).is_none());
        }
        assert!(matches!(dispatch(Route::End, after(&end)), Some(Delivery::Plain)));
        assert!(dispatch(Route::End, after(&hot)).is_none());
        for route in [Route::Move, Route::Park] {
            assert!(dispatch(route.clone(), after(&hot)).is_none());
            assert!(dispatch(route, after(&end)).is_none());
        }
    }

    #[test]
    fn cold_transitions_keep_the_fence_with_the_park_and_exclude_held_batches() {
        type Change = end_step::Route<u32, u16, u8>;
        for next in [After::Parked, After::Moved] {
            assert!(dispatch(Change::Recover(17), next).is_none());
            assert!(dispatch(Change::EndHeld(19), next).is_none());
            assert!(dispatch(Change::Roll(29), next).is_none());
            assert!(matches!(dispatch(Change::Seal, next), Some(Delivery::Plain)));
        }
        assert!(matches!(dispatch(Change::Move, After::Moved), Some(Delivery::Plain)));
        assert!(matches!(dispatch(Change::Park, After::Parked), Some(Delivery::Plain)));
        assert!(matches!(dispatch(Change::ParkFromFence(23), After::Parked), Some(Delivery::ParkFromFence(23))));
        assert!(dispatch(Change::Move, After::Parked).is_none());
        assert!(dispatch(Change::Park, After::Moved).is_none());
        assert!(dispatch(Change::ParkFromFence(23), After::Moved).is_none());
    }

    #[test]
    fn only_a_matching_successor_takes_the_exact_evidence() {
        type Change = end_step::Route<u32, u16, u8>;
        assert!(matches!(dispatch(Change::Recover(17), After::Hot), Some(Delivery::Recover(17))));
        assert!(matches!(dispatch(Change::EndHeld(19), After::Ended), Some(Delivery::Recover(19))));
        assert!(matches!(dispatch(Change::ParkFromFence(23), After::Parked), Some(Delivery::ParkFromFence(23))));
        assert!(matches!(dispatch(Change::Roll(29), After::Hot), Some(Delivery::Roll(29))));
        assert!(dispatch(Change::Recover(17), After::Ended).is_none());
        assert!(dispatch(Change::EndHeld(19), After::Hot).is_none());
        assert!(dispatch(Change::ParkFromFence(23), After::Moved).is_none());
        assert!(dispatch(Change::Roll(29), After::Parked).is_none());
    }
}
