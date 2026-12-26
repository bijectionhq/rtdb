//! What a database's log may do to its head register, and the one call that replaces a head.

use std::sync::Arc;

use logkeeper_contract::{
    BatchSeal, Birth, DbRef, Head, HeadVersion, Heads, Next, ParkCheckpoint, Refusal, RetireUnborn, RetireUnbornOutcome, SealEnvelope, Sealed,
    SegmentId, Versioned, WriteResult,
};

use crate::scoped_head::{ScopedHeadRegisters, ScopedHeads};
use super::end_step::{Act, After, admits};

/// Why RTDB replaces a head. Lean `SuccessorCut.Route` treats both fence sources as Park
/// and includes `Reseal` for the writer's own roll, which Logkeeper's writer seals itself.
#[derive(Clone, Debug)]
pub(super) enum Route {
    /// `DatabaseLog::seal`.
    Seal,
    /// A takeover of the head whose control section the caller read.
    Decided,
    /// The hand-off wake at one Hot revision.
    HandOff,
    /// The successor of a quarantined writer. The seal ends at the batch that a keeper held.
    Recover(BatchSeal),
    /// The writer's change of its own segment.
    Roll(SegmentId),
    /// The wake of a prepared Resume.
    Resume,
    /// The pool move of a parked head.
    Move,
    Park,
    /// The private segment was fenced before the restore receipt became durable.
    ParkFromFence(Box<ParkCheckpoint>),
    End,
    /// The End of a quarantined database. The seal ends at the batch that the incident recorded.
    EndHeld(BatchSeal),
}

impl Route {
    fn admits(&self, next: &Next) -> bool {
        let act = match self {
            Self::Seal => Act::Any,
            Self::Decided | Self::HandOff | Self::Recover(_) | Self::Roll(_) | Self::Resume => Act::Wake,
            Self::Move => Act::Move,
            Self::Park | Self::ParkFromFence(_) => Act::Park,
            Self::End | Self::EndHeld(_) => Act::End,
        };
        admits(act, after(next))
    }
}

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
        if !route.admits(envelope.next()) { return Err(Refusal::InvalidBasis.into()); }
        let envelope = match route {
            Route::Recover(held) | Route::EndHeld(held) => envelope.recovering(held),
            Route::Roll(from) => envelope.rolling_from(from),
            Route::ParkFromFence(fence) => return self.0.park_from_fence(envelope, fence).await.map(Sealed::Settled),
            _ => envelope,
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
            assert!(route.admits(&hot) && !route.admits(&end));
        }
        assert!(Route::End.admits(&end) && !Route::End.admits(&hot));
        for route in [Route::Move, Route::Park] {
            assert!(!route.admits(&hot) && !route.admits(&end));
        }
    }
}
