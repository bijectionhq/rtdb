//! Fresh reads on the head register (IDEAL §0.3, §2.3, SPEC r4 §4.1).
//!
//! **One reader rule.** A fresh read answers only from a [`Log::fresh`] round sent after the read was invoked, from a
//! quorum that is all unfenced and shows `commit ≥ target`. Writer and reader alike answer by it; a writer's self-seal
//! is hygiene, never a second rule.
//!
//! Concurrent reads of one database share rounds ([`FreshProbe`]). A read joins the round not yet sent, or sends one
//! when none is in flight; a round already in flight was sent before the read was invoked, so the read waits for the
//! next one rather than joining it.
//!
//! A fenced segment sends the round back to the head, never to a cached `Cold` one: nothing tells a reader holding a
//! cached `Cold` head that the database woke.

use std::sync::{Arc, Mutex};

use futures::future::{BoxFuture, FutureExt, Shared};
use rtdb_logkeeper::{
    Lsn,
    log::{DbId, Fresh, Head, Log, LogError, SegmentId},
};
use rtdb_types::{Anomaly, AnomalyCategory, Result};

use super::{MultiDatabase, QuorumHead, seat::{checked_head, log_anomaly}};

/// Where a fresh read answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FreshCut {
    /// The database is awake on `segment`: answer at `target`, applying only records at or below it.
    Hot { segment: SegmentId, target: Lsn, last_masking: Lsn },
    /// The database is parked: its root at `through` is its state.
    Cold { through: Lsn, last_masking: Lsn },
}

impl FreshCut {
    pub fn position(self) -> Lsn {
        match self {
            Self::Hot { target, .. } => target,
            Self::Cold { through, .. } => through,
        }
    }
}

type Round = Shared<BoxFuture<'static, std::result::Result<Fresh, LogError>>>;

/// One round and its identity: a round that finishes clears `sent` only while `sent` is still itself.
#[derive(Clone)]
struct Sent {
    id: Arc<()>,
    round: Round,
}

/// The rounds of one database. `sent` is in flight and closed to joiners; `next` is open to joiners and is sent once
/// `sent` finishes.
#[derive(Default)]
struct Rounds {
    sent: Option<Sent>,
    next: Option<Sent>,
}

struct Inner {
    log: Arc<dyn Log>,
    db: DbId,
    rounds: Mutex<Rounds>,
}

impl Inner {
    fn rounds(&self) -> std::sync::MutexGuard<'_, Rounds> {
        self.rounds.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The round a read invoked now answers from: the one open to joiners, or a new one.
    fn join(self: &Arc<Self>) -> Round {
        let mut rounds = self.rounds();
        if let Some(next) = &rounds.next {
            return next.round.clone();
        }
        let after = rounds.sent.as_ref().map(|sent| sent.round.clone());
        let id = Arc::new(());
        let inner = Arc::clone(self);
        let own = Arc::clone(&id);
        let opened = after.is_some();
        let round = async move {
            if let Some(after) = after {
                let _ = after.await;
                // Closed to joiners from here: a read that arrives now waits for the round after this one.
                let mut rounds = inner.rounds();
                if rounds.next.as_ref().is_some_and(|next| Arc::ptr_eq(&next.id, &own)) {
                    rounds.sent = rounds.next.take();
                }
            }
            let answered = inner.log.fresh(inner.db).await;
            let mut rounds = inner.rounds();
            if rounds.sent.as_ref().is_some_and(|sent| Arc::ptr_eq(&sent.id, &own)) {
                rounds.sent = None;
            }
            answered
        }.boxed().shared();
        let sent = Sent { id, round: round.clone() };
        if opened { rounds.next = Some(sent) } else { rounds.sent = Some(sent) }
        round
    }
}

/// Passive, shared by clones: one database's head register, read through [`Log::fresh`] rounds its readers share.
#[derive(Clone)]
pub struct FreshProbe(Arc<Inner>);

impl FreshProbe {
    pub fn new(log: Arc<dyn Log>, db: DbId) -> Self {
        Self(Arc::new(Inner { log, db, rounds: Mutex::default() }))
    }

    pub fn db(&self) -> DbId { self.0.db }

    /// A handle that does not keep the probe's rounds alive, for a node's registry of probes.
    pub fn downgrade(&self) -> WeakFreshProbe { WeakFreshProbe(Arc::downgrade(&self.0)) }

    /// The cut a fresh read invoked now answers at.
    pub async fn cut(&self) -> Result<FreshCut> {
        match self.0.join().await.map_err(log_anomaly)? {
            Fresh::Hot { segment, query, .. } => {
                if !query.committed() {
                    return Err(Anomaly::fault("rtdb/fresh-uncommitted-round", "A fresh round answered an uncommitted or fenced query"));
                }
                Ok(FreshCut::Hot { segment: segment.id, target: query.target, last_masking: query.last_masking })
            }
            Fresh::Settled(head) => {
                checked_head(self.0.log.as_ref(), self.0.db, &head.head)?;
                match head.head {
                    Head::Cold { through, last_masking, .. } => Ok(FreshCut::Cold { through, last_masking }),
                    Head::End { .. } => Err(Anomaly::gone("The database has ended")),
                    Head::Hot { .. } => Err(Anomaly::fault("rtdb/fresh-settled-hot", "A settled fresh read named a Hot head")),
                }
            }
        }
    }

    /// The head an exact-cut mirror is checked against: the cut, with the last masking position at or below it.
    pub async fn quorum_head(&self) -> Result<QuorumHead> {
        Ok(match self.cut().await? {
            FreshCut::Hot { target, last_masking, .. } => QuorumHead { head: target.0, last_masking: last_masking.0 },
            FreshCut::Cold { through, last_masking } => QuorumHead { head: through.0, last_masking: last_masking.0 },
        })
    }
}

/// A [`FreshProbe`] that its writers have not kept alive once [`WeakFreshProbe::upgrade`] answers `None`.
#[derive(Clone)]
pub struct WeakFreshProbe(std::sync::Weak<Inner>);

impl WeakFreshProbe {
    pub fn upgrade(&self) -> Option<FreshProbe> { self.0.upgrade().map(FreshProbe) }
}

impl MultiDatabase {
    /// Has this database's fresh reads, and its exact mirror's probe, share `probe`'s rounds. A writer that opens
    /// without one takes a probe of its own over its won log.
    pub fn read_fresh(&mut self, probe: FreshProbe) {
        self.fresh = Some(probe);
    }

    /// The probe this database's fresh reads go through, once it has one.
    pub fn fresh_probe(&self) -> Option<FreshProbe> { self.fresh.clone() }

    /// Makes this database's state cover every commit up to now, or refuses: what a linearizable read and a lookup
    /// that must see every commit wait on. It never guesses; a database with no probe refuses.
    pub(super) async fn confirm_fresh_read(&mut self) -> Result<Lsn> {
        let Some(probe) = self.fresh.clone() else { return Err(unprobed()) };
        let cut = probe.cut().await?;
        self.confirm_cut(cut).await
    }

    /// Answers a fresh read at `cut`, which a round sent after the read was invoked returned.
    ///
    /// - **A writer** answers only on a cut of its own segment that its applied state covers. Any other cut means the
    ///   head moved past it: it withdraws.
    /// - **A reader** catches up to a `Hot` cut, and answers a `Cold` one only at the root it opened.
    pub(super) async fn confirm_cut(&mut self, cut: FreshCut) -> Result<Lsn> {
        if self.writer.is_some() {
            let own = self.db_log.seat().map(|seat| seat.segment.id);
            match cut {
                FreshCut::Hot { segment, target, .. } if Some(segment) == own => {
                    if self.state().head < target {
                        return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/fresh-uncommitted",
                            "The writer's own segment has not committed what it accepted"));
                    }
                }
                _ => {
                    self.writer_epoch = None;
                    self.withdraw_writer();
                    return Err(super::no_writer());
                }
            }
        } else {
            match cut {
                FreshCut::Hot { target, .. } => self.catch_up(target).await?,
                FreshCut::Cold { through, .. } if self.committed.as_ref().is_some_and(|state| state.head == through) => {}
                FreshCut::Cold { .. } => return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/parked",
                    "The database is parked at a root this database has not opened")),
            }
        }
        self.refresh_ledgers().await?;
        Ok(cut.position())
    }
}

pub(super) fn unprobed() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb/fresh-unprobed", "A database with no fresh probe cannot confirm a fresh read")
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use rtdb_logkeeper::log::{HeadVersion, Next, Record, SegmentRef, WriterKey, memory::MemoryLog};

    use super::*;

    const KEY: WriterKey = WriterKey([1; 32]);

    fn db() -> DbId { DbId(uuid::Uuid::from_u128(9)) }

    async fn awake(log: &MemoryLog) -> (SegmentRef, HeadVersion) {
        let handle = log.as_writer(KEY);
        let born = handle.create(db(), Bytes::from_static(b"empty")).await.unwrap();
        let won = handle.seal(db(), born.version, Next::Hot { writer: KEY, checkpoint: None }).await.unwrap();
        (won.head.segment().expect("a wake installs a Hot head"), won.version)
    }

    #[tokio::test]
    async fn a_fresh_read_answers_at_the_committed_target_with_its_last_masking_position() {
        let log = MemoryLog::default();
        let (segment, _) = awake(&log).await;
        let handle = log.as_writer(KEY);
        handle.append(&segment, Lsn(1), vec![Record::plain(Bytes::from_static(b"a")), Record::masking(Bytes::from_static(b"b"))])
            .await.unwrap();
        let probe = FreshProbe::new(Arc::new(handle), db());
        assert_eq!(probe.cut().await.unwrap(), FreshCut::Hot { segment: segment.id, target: Lsn(2), last_masking: Lsn(2) });
    }

    #[tokio::test]
    async fn a_target_accepted_by_one_keeper_only_is_never_answered() {
        let log = MemoryLog::default();
        let (segment, _) = awake(&log).await;
        log.accept_on_minority(segment.id, Record::plain(Bytes::from_static(b"timed out")));
        let probe = FreshProbe::new(Arc::new(log.as_writer(KEY)), db());
        assert_eq!(probe.cut().await.unwrap_err().code, "rtdb/log-unavailable");
    }

    #[tokio::test]
    async fn a_fenced_segment_sends_the_reader_back_to_the_head() {
        let log = MemoryLog::default();
        let (segment, version) = awake(&log).await;
        let handle = log.as_writer(KEY);
        let probe = FreshProbe::new(Arc::new(handle.clone()), db());
        assert!(matches!(probe.cut().await.unwrap(), FreshCut::Hot { .. }));
        let chain = rtdb_logkeeper::log::chain_base(segment.id);
        handle.seal(db(), version, Next::Cold { root: Bytes::from_static(b"root"), through: Lsn(0), chain, leaves: Vec::new(), last_masking: Lsn(0) })
            .await.unwrap();
        assert_eq!(probe.cut().await.unwrap(), FreshCut::Cold { through: Lsn(0), last_masking: Lsn(0) });
    }

    /// Counts `fresh` rounds, and holds each one until the test releases it.
    struct Gated {
        inner: rtdb_logkeeper::log::memory::MemoryLogHandle,
        rounds: std::sync::atomic::AtomicUsize,
        gate: tokio::sync::Semaphore,
    }

    impl Log for Gated {
        fn fresh(&self, db: DbId) -> rtdb_logkeeper::log::BoxFuture<'_, rtdb_logkeeper::log::LogResult<Fresh>> {
            Box::pin(async move {
                self.rounds.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                self.gate.acquire().await.expect("the gate stays open").forget();
                self.inner.fresh(db).await
            })
        }
        fn head(&self, db: DbId) -> rtdb_logkeeper::log::BoxFuture<'_, rtdb_logkeeper::log::LogResult<rtdb_logkeeper::log::Versioned>> { self.inner.head(db) }
        fn create(&self, db: DbId, root: Bytes) -> rtdb_logkeeper::log::BoxFuture<'_, rtdb_logkeeper::log::LogResult<rtdb_logkeeper::log::Versioned>> { self.inner.create(db, root) }
        #[allow(clippy::too_many_arguments)]
        fn adopt(&self, db: DbId, root: Bytes, through: Lsn, chain: rtdb_logkeeper::log::Digest32, basis: rtdb_logkeeper::log::RootBasis,
            last_masking: Lsn, after: HeadVersion) -> rtdb_logkeeper::log::BoxFuture<'_, rtdb_logkeeper::log::LogResult<rtdb_logkeeper::log::Versioned>>
        {
            self.inner.adopt(db, root, through, chain, basis, last_masking, after)
        }
        fn verifier(&self) -> &dyn rtdb_logkeeper::log::IdentityVerifier { self.inner.verifier() }
        fn db_ref(&self, db: DbId) -> rtdb_logkeeper::log::DbRef { self.inner.db_ref(db) }
        fn set_root_fetch(&self, roots: Arc<dyn rtdb_logkeeper::log::RootFetch>) { self.inner.set_root_fetch(roots) }
        fn witness(&self, nonce: [u8; 32]) -> rtdb_logkeeper::log::BoxFuture<'_, rtdb_logkeeper::log::LogResult<rtdb_logkeeper::log::Witnessed>> {
            self.inner.witness(nonce)
        }
        fn checkpoint(&self, segment: &SegmentRef, through: Lsn, root: rtdb_logkeeper::log::Digest32, last_masking: Lsn)
            -> rtdb_logkeeper::log::LogResult<rtdb_logkeeper::log::Checkpoint>
        {
            self.inner.checkpoint(segment, through, root, last_masking)
        }
        fn committed_seal(&self, segment: &SegmentRef, through: Lsn) -> rtdb_logkeeper::log::LogResult<rtdb_logkeeper::log::BatchSeal> {
            self.inner.committed_seal(segment, through)
        }
        fn seal(&self, db: DbId, expected: HeadVersion, next: Next) -> rtdb_logkeeper::log::BoxFuture<'_, rtdb_logkeeper::log::LogResult<rtdb_logkeeper::log::Versioned>> {
            self.inner.seal(db, expected, next)
        }
        fn reseal(&self, db: DbId, checkpoint: Option<rtdb_logkeeper::log::Checkpoint>) -> rtdb_logkeeper::log::BoxFuture<'_, rtdb_logkeeper::log::LogResult<rtdb_logkeeper::log::Versioned>> {
            self.inner.reseal(db, checkpoint)
        }
        fn limits(&self) -> Option<rtdb_logkeeper::log::LogLimits> { self.inner.limits() }
        fn needs_reseal(&self, segment: SegmentId) -> bool { self.inner.needs_reseal(segment) }
        fn append<'a>(&'a self, segment: &'a SegmentRef, at: Lsn, records: Vec<Record>) -> rtdb_logkeeper::log::BoxFuture<'a, rtdb_logkeeper::log::LogResult<rtdb_logkeeper::log::Appended>> {
            self.inner.append(segment, at, records)
        }
        fn query<'a>(&'a self, segment: &'a SegmentRef) -> rtdb_logkeeper::log::BoxFuture<'a, rtdb_logkeeper::log::LogResult<rtdb_logkeeper::log::Query>> { self.inner.query(segment) }
        fn genesis<'a>(&'a self, segment: SegmentId, members: &'a [rtdb_logkeeper::log::Member]) -> rtdb_logkeeper::log::BoxFuture<'a, rtdb_logkeeper::log::LogResult<SegmentRef>> {
            self.inner.genesis(segment, members)
        }
        fn predecessor<'a>(&'a self, segment: &'a SegmentRef) -> rtdb_logkeeper::log::BoxFuture<'a, rtdb_logkeeper::log::LogResult<Option<SegmentRef>>> {
            self.inner.predecessor(segment)
        }
        fn read<'a>(&'a self, segment: &'a SegmentRef, from: Lsn, max: usize) -> rtdb_logkeeper::log::BoxFuture<'a, rtdb_logkeeper::log::LogResult<rtdb_logkeeper::log::Page>> {
            self.inner.read(segment, from, max)
        }
        fn fence<'a>(&'a self, segment: &'a SegmentRef) -> rtdb_logkeeper::log::BoxFuture<'a, rtdb_logkeeper::log::LogResult<rtdb_logkeeper::log::FenceCertificate>> { self.inner.fence(segment) }
        fn drop_segment<'a>(&'a self, segment: &'a SegmentRef, coverage: &'a rtdb_logkeeper::log::Checkpoint) -> rtdb_logkeeper::log::BoxFuture<'a, rtdb_logkeeper::log::LogResult<()>> {
            self.inner.drop_segment(segment, coverage)
        }
    }

    fn gated(log: &MemoryLog) -> Arc<Gated> {
        Arc::new(Gated { inner: log.as_writer(KEY), rounds: Default::default(), gate: tokio::sync::Semaphore::new(0) })
    }

    async fn settle() {
        for _ in 0..16 { tokio::task::yield_now().await; }
    }

    #[tokio::test]
    async fn concurrent_reads_invoked_while_a_round_is_in_flight_share_the_next_round() {
        let log = MemoryLog::default();
        let (segment, _) = awake(&log).await;
        let gated = gated(&log);
        let probe = FreshProbe::new(Arc::clone(&gated) as Arc<dyn Log>, db());
        let first = tokio::spawn({ let probe = probe.clone(); async move { probe.cut().await } });
        settle().await;
        assert_eq!(gated.rounds.load(std::sync::atomic::Ordering::SeqCst), 1);
        // Invoked after the first round was sent: neither may answer from it.
        log.as_writer(KEY).append(&segment, Lsn(1), vec![Record::plain(Bytes::from_static(b"after"))]).await.unwrap();
        let later: Vec<_> = (0..8).map(|_| tokio::spawn({ let probe = probe.clone(); async move { probe.cut().await } })).collect();
        settle().await;
        assert_eq!(gated.rounds.load(std::sync::atomic::Ordering::SeqCst), 1, "the later reads wait for the round in flight to finish");
        gated.gate.add_permits(1);
        first.await.unwrap().unwrap();
        settle().await;
        assert_eq!(gated.rounds.load(std::sync::atomic::Ordering::SeqCst), 2, "the later reads share one round");
        gated.gate.add_permits(1);
        for read in later {
            assert_eq!(read.await.unwrap().unwrap().position(), Lsn(1), "a read answers from a round sent after it was invoked");
        }
        assert_eq!(gated.rounds.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn a_read_after_every_round_finished_sends_a_round_of_its_own() {
        let log = MemoryLog::default();
        awake(&log).await;
        let gated = gated(&log);
        gated.gate.add_permits(2);
        let probe = FreshProbe::new(Arc::clone(&gated) as Arc<dyn Log>, db());
        probe.cut().await.unwrap();
        probe.cut().await.unwrap();
        assert_eq!(gated.rounds.load(std::sync::atomic::Ordering::SeqCst), 2, "a finished round answers no later read");
    }
}
