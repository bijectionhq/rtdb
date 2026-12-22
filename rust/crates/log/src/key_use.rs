//! The longest one call can hold a segment's key.
//!
//! Logkeeper takes a segment key at the start of a page read and at the start of a seal, and holds it until the call
//! ends. Neither has a bound of its own: a read can walk many seal pages, and a seal waits for the head register. Every
//! handle that [`crate::PoolLog`] gives out goes through [`KeyUse`], which drops such a call, and the key with it, after
//! [`KEY_USE_LIMIT`]. [`crate::WitnessedDeadline::after_segment_key`] counts on it.

use std::{future::Future, sync::Arc, time::Duration};

use bytes::Bytes;
use logkeeper_contract::{
    AcceptedPage, BatchSeal, Birth, BoxFuture, D_SEG, DbRef, Feed, Fresh, Head, HeadReads, HeadVersion, Heads, L_KEY, Lsn, Member,
    NamedCheckpoint, PlainBatch, Query, QuorumFenceOutcome, ReadResult, Refusal, RetireUnborn, RetireUnbornOutcome, SealEnvelope,
    Sealed, SegmentId, SegmentReads, SegmentRef, Stamps, UnknownCause, Versioned, WriteError, WriteResult, effects::Monotonic,
};

/// A lifecycle act has the same limit, so no seal that an act still waits for is cut short.
pub(crate) const KEY_USE_LIMIT: Duration = Duration::from_secs(120);

/// How long after a segment key is retired some process can still hold it. The longest holder is a replaced writer that
/// is cut off. Its seal began before the retirement and ran for at most [`KEY_USE_LIMIT`]. From then on it keeps the key
/// for a segment lifetime, at most [`D_SEG`], and reads its clock again within [`L_KEY`]. A cached key lasts `L_KEY`, and
/// a page read that took it from the cache at most [`KEY_USE_LIMIT`] more. Lean `Erase.SegmentKeyCopies.recorded_hold`.
pub(crate) const SEGMENT_KEY_HOLD: Duration = KEY_USE_LIMIT.saturating_add(D_SEG).saturating_add(L_KEY);

/// Log roles whose key-holding calls end within [`KEY_USE_LIMIT`].
pub(crate) struct KeyUse<L> {
    log: Arc<L>,
    monotonic: Arc<dyn Monotonic>,
}

impl<L> KeyUse<L> {
    pub(crate) fn over(log: Arc<L>, monotonic: Arc<dyn Monotonic>) -> Arc<Self> { Arc::new(Self { log, monotonic }) }
}

/// The answer of `call`, or `late` once the limit has passed and `call` is dropped.
async fn within<T>(clock: &dyn Monotonic, call: impl Future<Output = T>, late: impl FnOnce() -> T) -> T {
    tokio::select! {
        biased;
        answer = call => answer,
        () = clock.sleep(KEY_USE_LIMIT) => late(),
    }
}

impl<L: Heads> Heads for KeyUse<L> {
    fn birth<'a>(&'a self, db: &'a DbRef, birth: Birth) -> BoxFuture<'a, WriteResult<Versioned<Head>>> {
        self.log.birth(db, birth)
    }

    fn retire_unborn(&self, order: RetireUnborn) -> BoxFuture<'_, WriteResult<RetireUnbornOutcome>> {
        self.log.retire_unborn(order)
    }

    /// The head may have moved when the limit passes, so the outcome is unknown.
    fn seal(&self, envelope: SealEnvelope) -> BoxFuture<'_, WriteResult<Sealed>> {
        Box::pin(within(
            self.monotonic.as_ref(), self.log.seal(envelope), || Err(WriteError::unknown(UnknownCause::Register)),
        ))
    }

    fn set_annex<'a>(
        &'a self, db: &'a DbRef, expected: HeadVersion, annex: Bytes,
    ) -> BoxFuture<'a, WriteResult<Versioned<Head>>> {
        self.log.set_annex(db, expected, annex)
    }
}

impl<L: HeadReads> HeadReads for KeyUse<L> {
    fn head<'a>(&'a self, db: &'a DbRef) -> BoxFuture<'a, ReadResult<Option<Versioned<Head>>>> { self.log.head(db) }

    fn public_head<'a>(&'a self, db: &'a DbRef) -> BoxFuture<'a, ReadResult<Option<Versioned<Head>>>> {
        self.log.public_head(db)
    }

    fn fresh<'a>(&'a self, db: &'a DbRef) -> BoxFuture<'a, ReadResult<Fresh>> { self.log.fresh(db) }

    fn feed<'a>(&'a self, db: &'a DbRef, from: Lsn, max: usize) -> BoxFuture<'a, ReadResult<Feed>> {
        Box::pin(within(self.monotonic.as_ref(), self.log.feed(db, from, max), || Err(Refusal::Unreachable)))
    }
}

impl<L: SegmentReads> SegmentReads for KeyUse<L> {
    fn query<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, ReadResult<Query>> { self.log.query(segment) }

    fn read<'a>(&'a self, segment: &'a SegmentRef, from: Lsn, max: usize) -> BoxFuture<'a, ReadResult<AcceptedPage>> {
        Box::pin(within(self.monotonic.as_ref(), self.log.read(segment, from, max), || Err(Refusal::Unreachable)))
    }

    fn read_sealed<'a>(
        &'a self, segment: &'a SegmentRef, sealed: &'a NamedCheckpoint, from: Lsn, max: usize,
    ) -> BoxFuture<'a, ReadResult<AcceptedPage>> {
        Box::pin(within(
            self.monotonic.as_ref(), self.log.read_sealed(segment, sealed, from, max), || Err(Refusal::Unreachable),
        ))
    }

    fn predecessor<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, ReadResult<Option<SegmentRef>>> {
        self.log.predecessor(segment)
    }

    fn genesis<'a>(
        &'a self, db: &'a DbRef, segment: SegmentId, members: &'a [Member],
    ) -> BoxFuture<'a, ReadResult<SegmentRef>> {
        self.log.genesis(db, segment, members)
    }

    fn latest_seal<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, ReadResult<Option<BatchSeal>>> {
        self.log.latest_seal(segment)
    }

    fn seals_after<'a>(
        &'a self, segment: &'a SegmentRef, after: Lsn, max: usize,
    ) -> BoxFuture<'a, ReadResult<Vec<BatchSeal>>> {
        self.log.seals_after(segment, after, max)
    }

    fn seal_holding<'a>(&'a self, segment: &'a SegmentRef, at: Lsn) -> BoxFuture<'a, ReadResult<BatchSeal>> {
        self.log.seal_holding(segment, at)
    }

    fn plain_batch<'a>(&'a self, segment: &'a SegmentRef, at: Lsn) -> BoxFuture<'a, ReadResult<PlainBatch>> {
        self.log.plain_batch(segment, at)
    }

    fn plain_batch_sealed<'a>(
        &'a self, segment: &'a SegmentRef, sealed: &'a NamedCheckpoint, at: Lsn,
    ) -> BoxFuture<'a, ReadResult<PlainBatch>> {
        self.log.plain_batch_sealed(segment, sealed, at)
    }

    fn recovery_bound<'a>(&'a self, segment: &'a SegmentRef, held: &'a BatchSeal) -> BoxFuture<'a, ReadResult<BatchSeal>> {
        self.log.recovery_bound(segment, held)
    }

    fn stamp<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, ReadResult<Stamps>> { self.log.stamp(segment) }

    fn quorum_fence<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, ReadResult<QuorumFenceOutcome>> {
        self.log.quorum_fence(segment)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_call_that_never_answers_gives_its_key_up_at_the_limit() {
        struct Key(Arc<std::sync::atomic::AtomicBool>);
        impl Drop for Key {
            fn drop(&mut self) { self.0.store(true, std::sync::atomic::Ordering::SeqCst); }
        }

        let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let key = Key(Arc::clone(&dropped));
        let call = async move {
            let _held = key;
            std::future::pending::<ReadResult<()>>().await
        };
        let clock = rtdb_effects::system::monotonic();
        assert_eq!(within(clock.as_ref(), call, || Err(Refusal::Unreachable)).await, Err(Refusal::Unreachable));
        assert!(dropped.load(std::sync::atomic::Ordering::SeqCst));
    }
}
