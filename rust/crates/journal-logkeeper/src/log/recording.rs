//! The history of a test's log calls, checked by Logkeeper's r4 history checker (`conformance::log_history`): one
//! winner per head version, no acknowledged append lost by a seal or shared by two segments, and fresh reads that see
//! every append acknowledged before they began and never go backwards.
//!
//! Every [`RecordingLog`] of one test records into one [`History`], on one logical clock.
//! A call's invocation is ticked before the inner log is called, since a memory handle does its work there.

use std::sync::Arc;

use bytes::Bytes;
use journal_contract::{
    conformance::log_history::{self, Call, Op, Outcome, Recorder},
    next::log as contract,
};

use super::{
    Appended, BoxFuture, CellId, DbId, Digest32, Feed, FenceCertificate, Fresh, Head, HeadVersion, IdentityVerifier, Log,
    LogError, LogLimits, LogResult, Lsn, Member, Next, Page, PoolId, Query, Record, RootBasis, SegmentId, SegmentRef,
    Versioned,
};

/// One test's history of head writes, appends and fresh reads, for the databases of one `{cell, pool}`.
pub struct History {
    recorder: Recorder,
    cell: CellId,
    pool: PoolId,
}

impl History {
    pub fn new(cell: CellId, pool: PoolId) -> Arc<Self> {
        Arc::new(Self { recorder: Recorder::new(), cell, pool })
    }

    /// The calls so far, as Logkeeper's `contract/replay` reads them one per line.
    pub fn calls(&self) -> Vec<Call> {
        self.recorder.calls()
    }

    /// Panics with every violation the checker finds.
    pub fn assert_checks(&self) {
        if let Err(violations) = log_history::check(&self.calls()) {
            panic!("the log history breaks the r4 contract:\n{}", violations.join("\n"));
        }
    }

    fn db(&self, db: DbId) -> contract::DbRef {
        contract::DbRef { cell: self.cell.clone(), pool: self.pool.clone(), db: db_id(db) }
    }

    fn head_write<'a>(
        &'a self,
        db: DbId,
        op: Op,
        call: impl FnOnce() -> BoxFuture<'a, LogResult<Versioned>>,
    ) -> BoxFuture<'a, LogResult<Versioned>> {
        let invoked = self.recorder.tick();
        let pending = call();
        Box::pin(async move {
            let result = pending.await;
            let outcome = match &result {
                Ok(written) => Outcome::Head(versioned(written)),
                Err(refused) => Outcome::Failed(error(refused)),
            };
            self.recorder.record(invoked, &self.db(db), op, outcome);
            result
        })
    }
}

/// A [`Log`] that records each call the checker reads into a shared [`History`] and passes every call through.
pub struct RecordingLog {
    inner: Arc<dyn Log>,
    history: Arc<History>,
}

impl RecordingLog {
    pub fn new(inner: Arc<dyn Log>, history: Arc<History>) -> Self {
        Self { inner, history }
    }
}

impl Log for RecordingLog {
    fn limits(&self) -> Option<LogLimits> {
        self.inner.limits()
    }

    fn head(&self, db: DbId) -> BoxFuture<'_, LogResult<Versioned>> {
        self.inner.head(db)
    }

    fn create(&self, db: DbId, root: Bytes) -> BoxFuture<'_, LogResult<Versioned>> {
        self.history.head_write(db, Op::Create, || self.inner.create(db, root))
    }

    fn adopt(&self, db: DbId, root: Bytes, through: Lsn, chain: Digest32, basis: RootBasis, last_masking: Lsn, after: HeadVersion)
        -> BoxFuture<'_, LogResult<Versioned>>
    {
        self.history.head_write(db, Op::Adopt { through }, || self.inner.adopt(db, root, through, chain, basis, last_masking, after))
    }

    fn verifier(&self) -> &dyn IdentityVerifier {
        self.inner.verifier()
    }

    fn seal(&self, db: DbId, expected: HeadVersion, next: Next) -> BoxFuture<'_, LogResult<Versioned>> {
        let kind = match next {
            Next::Hot { .. } => "hot",
            Next::Cold { .. } => "cold",
            Next::End { .. } => "end",
        };
        let op = Op::Seal { expected: contract::HeadVersion(expected.0), kind: kind.to_owned() };
        self.history.head_write(db, op, || self.inner.seal(db, expected, next))
    }

    fn reseal(&self, db: DbId) -> BoxFuture<'_, LogResult<Versioned>> {
        let invoked = self.history.recorder.tick();
        let pending = self.inner.reseal(db);
        Box::pin(async move {
            let result = pending.await;
            if let Ok(written) = &result {
                // A successful reseal advances the head version once.
                let expected = written.version.0.checked_sub(1).expect("a reseal advances the head version");
                let op = Op::Seal { expected: contract::HeadVersion(expected), kind: "hot".to_owned() };
                self.history.recorder.record(invoked, &self.history.db(db), op, Outcome::Head(versioned(written)));
            }
            result
        })
    }

    fn needs_reseal(&self, segment: SegmentId) -> bool {
        self.inner.needs_reseal(segment)
    }

    fn oldest_epoch_held(&self, segment: SegmentId) -> Option<u32> {
        self.inner.oldest_epoch_held(segment)
    }

    fn append<'a>(&'a self, segment: &'a SegmentRef, at: Lsn, records: Vec<Record>) -> BoxFuture<'a, LogResult<Appended>> {
        let op = Op::Append { segment: segment.id, at, count: records.len() as u64 };
        let invoked = self.history.recorder.tick();
        let pending = self.inner.append(segment, at, records);
        Box::pin(async move {
            let result = pending.await;
            let outcome = match &result {
                Ok(appended) => Outcome::Appended(appended.end),
                Err(refused) => Outcome::Failed(error(refused)),
            };
            let db = DbId(uuid::Uuid::from_u128(segment.db().db.0));
            self.history.recorder.record(invoked, &self.history.db(db), op, outcome);
            result
        })
    }

    fn query<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<Query>> {
        self.inner.query(segment)
    }

    fn fresh(&self, db: DbId) -> BoxFuture<'_, LogResult<Fresh>> {
        let invoked = self.history.recorder.tick();
        let pending = self.inner.fresh(db);
        Box::pin(async move {
            let result = pending.await;
            let outcome = match &result {
                Ok(Fresh::Hot { query, .. }) => Outcome::Cut(query.target),
                Ok(Fresh::Settled(settled)) => Outcome::Cut(settled.head.recorded()),
                Err(refused) => Outcome::Failed(error(refused)),
            };
            self.history.recorder.record(invoked, &self.history.db(db), Op::Fresh, outcome);
            result
        })
    }

    fn genesis<'a>(&'a self, segment: SegmentId, members: &'a [Member]) -> BoxFuture<'a, LogResult<SegmentRef>> {
        self.inner.genesis(segment, members)
    }

    fn predecessor<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<Option<SegmentRef>>> {
        self.inner.predecessor(segment)
    }

    fn read<'a>(&'a self, segment: &'a SegmentRef, from: Lsn, max: usize) -> BoxFuture<'a, LogResult<Page>> {
        self.inner.read(segment, from, max)
    }

    fn feed(&self, db: DbId, from: Lsn, max: usize) -> BoxFuture<'_, LogResult<Feed>> {
        self.inner.feed(db, from, max)
    }

    fn fence<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<FenceCertificate>> {
        self.inner.fence(segment)
    }

    fn trim<'a>(&'a self, segment: &'a SegmentRef, through: Lsn) -> BoxFuture<'a, LogResult<()>> {
        self.inner.trim(segment, through)
    }

    fn drop_segment<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<()>> {
        self.inner.drop_segment(segment)
    }

    fn seal_floor(&self, db: DbId) -> BoxFuture<'_, LogResult<()>> {
        self.inner.seal_floor(db)
    }
}

fn db_id(db: DbId) -> contract::DbId {
    contract::DbId(db.0.as_u128())
}

fn head(head: &Head) -> contract::Head {
    match head.clone() {
        Head::Hot { segment, writer, genesis } => contract::Head::Hot { segment, writer: writer.0, genesis },
        Head::Cold { root, through, chain, basis, last_masking } => {
            contract::Head::Cold { root, through, chain, basis, last_masking }
        }
        Head::End { end, root, chain, basis, successor, lost, last_masking } => contract::Head::End {
            end, root, chain, basis, successor: successor.map(|(pool, db)| (pool, db_id(db))), lost, last_masking,
        },
    }
}

fn versioned(value: &Versioned) -> contract::Versioned<contract::Head> {
    contract::Versioned { value: head(&value.head), version: contract::HeadVersion(value.version.0) }
}

fn error(error: &LogError) -> contract::LogError {
    use contract::LogError as E;
    match error {
        LogError::Fenced => E::Fenced,
        LogError::NotWriter => E::NotWriter,
        LogError::NotSilent { remaining_ms } => E::NotSilent { remaining_ms: *remaining_ms },
        LogError::NotInScope => E::NotInScope,
        LogError::Gap { accepted } => E::Gap { accepted: *accepted },
        LogError::Full => E::Full,
        LogError::NotFound => E::NotFound,
        LogError::Exists => E::Exists,
        LogError::FormatUnsupported => E::FormatUnsupported,
        LogError::Moved { current } => E::Moved { current: Box::new(versioned(current)) },
        LogError::Ended => E::Ended,
        LogError::TailBeyondRoot { end } => E::TailBeyondRoot { end: *end },
        LogError::RootBeyondTail { end } => E::RootBeyondTail { end: *end },
        LogError::UnprovenLoss => E::UnprovenLoss,
        LogError::NotLost => E::NotLost,
        LogError::StaleRoot { through } => E::StaleRoot { through: *through },
        LogError::Trimmed { floor } => E::Trimmed { floor: Lsn(floor.0.saturating_sub(1)) },
        LogError::NotFenced => E::NotFenced,
        LogError::Needed { through } => E::Needed { through: *through },
        LogError::Expired => E::Expired,
        LogError::TooLarge { max } => E::TooLarge { max: *max },
        LogError::ChainMismatch { chain } => E::ChainMismatch { chain: *chain },
        LogError::InvalidFence => E::InvalidFence,
        LogError::InvalidBasis => E::InvalidBasis,
        LogError::ForkParent => E::ForkParent,
        LogError::RootUnavailable => E::RootUnavailable,
        LogError::ChainTooLong { links, max } => E::ChainTooLong { links: *links, max: *max },
        LogError::Punctured => E::Punctured,
        LogError::Busy => E::Busy,
        LogError::Unavailable => E::Unavailable,
        LogError::Corrupted => E::Corrupted,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log::{
        WriterKey,
        memory::{FaultLog, LogCall, MemoryLog},
    };

    #[test]
    fn the_recorder_preserves_root_basis_and_loss_refusals() {
        assert_eq!(error(&LogError::InvalidBasis), contract::LogError::InvalidBasis);
        assert_eq!(error(&LogError::NotLost), contract::LogError::NotLost);
    }

    #[test]
    fn the_adapter_and_recorder_preserve_fork_refusals() {
        use contract::LogError as E;

        for refusal in [E::ForkParent, E::RootUnavailable, E::ChainTooLong { links: 17, max: 16 }] {
            assert_eq!(error(&super::super::logkeeper::error(refusal.clone())), refusal);
        }
    }

    #[tokio::test]
    async fn a_reseal_is_recorded_as_a_seal_from_the_head_it_replaced() {
        let log = MemoryLog::default();
        let history = History::new(CellId::new("cell").unwrap(), PoolId::new("pool").unwrap());
        let faults = Arc::new(FaultLog::new(Arc::new(log.as_writer(WriterKey([1; 32])))));
        let writer = RecordingLog::new(faults.clone(), history.clone());
        let db = DbId(uuid::Uuid::from_u128(1));
        let born = writer.create(db, Bytes::from_static(b"empty")).await.unwrap();
        let woken = writer.seal(db, born.version, Next::Hot { writer: WriterKey([1; 32]) }).await.unwrap();
        let segment = woken.head.segment().unwrap();
        writer.append(&segment, Lsn(1), vec![Record::plain(Bytes::from_static(b"a"))]).await.unwrap();
        log.lose_member(segment.id);
        faults.inject(LogCall::Head, LogError::Unavailable);
        let resealed = writer.reseal(db).await.unwrap();
        assert_eq!(writer.head(db).await, Err(LogError::Unavailable));
        writer.fresh(db).await.unwrap();

        let calls = history.calls();
        let ops: Vec<&Op> = calls.iter().map(|call| &call.op).collect();
        assert_eq!(ops, [
            &Op::Create,
            &Op::Seal { expected: contract::HeadVersion(born.version.0), kind: "hot".to_owned() },
            &Op::Append { segment: segment.id, at: Lsn(1), count: 1 },
            &Op::Seal { expected: contract::HeadVersion(woken.version.0), kind: "hot".to_owned() },
            &Op::Fresh,
        ]);
        assert_eq!(calls[2].outcome, Outcome::Appended(Lsn(1)));
        assert_eq!(calls[3].outcome, Outcome::Head(versioned(&resealed)));
        assert!(matches!(calls[4].outcome, Outcome::Cut(cut) if cut >= Lsn(1)), "{:?}", calls[4].outcome);
        assert!(calls.iter().all(|call| call.db == history.db(db)), "appends are keyed as the head writes are");
        history.assert_checks();
    }
}
