//! Fresh reads on the head register (IDEAL §0.3, §2.3, SPEC r4 §4.1).
//!
//! **One reader rule.** A fresh read answers only from a `Reads::fresh` round sent after the read was invoked, from a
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
use logkeeper_contract::{Fresh, Head, Lsn, Refusal, SegmentId};
use rtdb_log::DatabaseLog;
use uuid::Uuid;
use rtdb_types::{Anomaly, AnomalyCategory, Result};

use super::{QuorumHead, seat::{SeatLifecycle, SeatStatus, checked_head, log_anomaly}};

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

type Round = Shared<BoxFuture<'static, std::result::Result<Fresh, Refusal>>>;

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
    log: DatabaseLog,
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
            let answered = inner.log.reads.fresh(&inner.log.db).await;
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

/// Passive, shared by clones: one database's head register, read through `Reads::fresh` rounds its readers share.
#[derive(Clone)]
pub struct FreshProbe(Arc<Inner>);

impl FreshProbe {
    pub fn new(log: DatabaseLog) -> Self {
        Self(Arc::new(Inner { log, rounds: Mutex::default() }))
    }

    pub fn db(&self) -> Uuid { self.0.log.database() }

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
                checked_head(&self.0.log, &head.value)?;
                match head.value {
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

impl SeatLifecycle<'_> {
    /// Has this database's fresh reads, and its exact mirror's probe, share `probe`'s rounds. A writer that opens
    /// without one takes a probe of its own over its won log.
    pub fn read_fresh(&mut self, probe: FreshProbe) {
        self.database.seat_state.fresh = Some(probe);
    }

    /// Makes this database's state cover every commit up to now, or refuses: what a linearizable read and a lookup
    /// that must see every commit wait on. It never guesses; a database with no probe refuses.
    pub(super) async fn confirm_fresh_read(&mut self) -> Result<Lsn> {
        let Some(probe) = self.database.seat_state.fresh.clone() else { return Err(unprobed()) };
        let cut = probe.cut().await?;
        self.confirm_cut(cut).await
    }

    /// Answers a fresh read at `cut`, which a round sent after the read was invoked returned.
    ///
    /// - **A writer** answers only on a cut of its own segment that its applied state covers. Any other cut means the
    ///   head moved past it: it withdraws.
    /// - **A reader** catches up to a `Hot` cut, and answers a `Cold` one only at the root it opened.
    pub(super) async fn confirm_cut(&mut self, cut: FreshCut) -> Result<Lsn> {
        if self.database.write_state.writer.is_some() {
            // A roll of this seat installs its fresh segment before it publishes it, so a cut of another segment waits for
            // the roll in flight before it reads as the head moving past this writer.
            let own = match (self.database.db_log.seat(), &cut) {
                (Some(seat), FreshCut::Hot { segment, .. }) if *segment != seat.segment().id => Some(seat.writer.settled().await.segment.id),
                (seat, _) => seat.map(|seat| seat.segment().id),
            };
            match cut {
                FreshCut::Hot { segment, target, .. } if Some(segment) == own => {
                    if self.database.state().head < target {
                        return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/fresh-uncommitted",
                            "The writer's own segment has not committed what it accepted"));
                    }
                }
                _ => {
                    self.database.seat_state.epoch = None;
                    self.database.writes().withdraw_writer();
                    return Err(super::no_writer());
                }
            }
        } else {
            match cut {
                FreshCut::Hot { target, .. } => self.database.catch_up(target).await?,
                FreshCut::Cold { through, .. } if self.database.committed.as_ref().is_some_and(|state| state.head == through) => {}
                FreshCut::Cold { .. } => return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/parked",
                    "The database is parked at a root this database has not opened")),
            }
        }
        self.database.erasure_work().refresh_ledgers().await?;
        Ok(cut.position())
    }
}

impl SeatStatus<'_> {
    /// The probe this database's fresh reads go through, once it has one.
    pub fn fresh_probe(&self) -> Option<FreshProbe> { self.database.seat_state.fresh.clone() }
}

pub(super) fn unprobed() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb/fresh-unprobed", "A database with no fresh probe cannot confirm a fresh read")
}

#[cfg(test)]
mod tests {
    use std::{sync::{Arc, Mutex}, time::Duration};

    use bytes::Bytes;
    use logkeeper_contract::{
        BatchSeal, BoxFuture, CellId, DbRef, Feed, Fresh, Head, HeadVersion, Heads, Lsn, Member, Next, NoRoots, NodeId, Page, PoolId, Query,
        ReadResult, Reads, Record, Scope, SegmentId, SegmentRef, Sealed, Versioned, Writer, chain_base,
    };
    use logkeeper_testkit::{MemoryLog, MemoryLogWorld};
    use rtdb_log::DatabaseLog;

    use super::{FreshCut, FreshProbe};

    const KEY: [u8; 32] = [1; 32];

    fn scope() -> Scope {
        Scope { cell: CellId::new("cell").unwrap(), pool: PoolId::new("pool").unwrap() }
    }

    fn world() -> Arc<Mutex<MemoryLogWorld>> { MemoryLog::world(Duration::from_millis(100)) }

    fn handle(world: &Arc<Mutex<MemoryLogWorld>>) -> MemoryLog {
        let scope = scope();
        MemoryLog::handle(world, KEY, NodeId(1), scope.cell, scope.pool, Arc::new(NoRoots))
    }

    /// Database 9's log through `reads`, the handle's own reads or a wrapper of them.
    fn log_of(world: &Arc<Mutex<MemoryLogWorld>>, reads: Option<Arc<dyn Reads>>) -> DatabaseLog {
        let identities = world.lock().unwrap().identities();
        let log = DatabaseLog::open(Arc::new(handle(world)), identities, None, &scope(), uuid::Uuid::from_u128(9));
        match reads {
            Some(reads) => DatabaseLog { reads, ..log },
            None => log,
        }
    }

    async fn awake(log: &DatabaseLog) -> (Box<dyn Writer>, HeadVersion) {
        let born = log.heads.create(&log.db, Bytes::from_static(b"empty")).await.unwrap();
        match log.heads.seal(&log.db, born.version, Next::Hot { checkpoint: None }).await.unwrap() {
            Sealed::Hot { head, writer } => (writer, head.version),
            Sealed::Settled(head) => panic!("a wake installs a Hot head, not {head:?}"),
        }
    }

    #[tokio::test]
    async fn a_fresh_read_answers_at_the_committed_target_with_its_last_masking_position() {
        let world = world();
        let log = log_of(&world, None);
        let (writer, _) = awake(&log).await;
        writer.append(Lsn(1), vec![Record::plain(Bytes::from_static(b"a")), Record::masking(Bytes::from_static(b"b"))])
            .await.unwrap();
        let probe = FreshProbe::new(log);
        assert_eq!(probe.cut().await.unwrap(), FreshCut::Hot { segment: writer.segment().id, target: Lsn(2), last_masking: Lsn(2) });
    }

    #[tokio::test]
    async fn a_target_accepted_by_one_keeper_only_is_never_answered() {
        let world = world();
        let log = log_of(&world, None);
        let (writer, _) = awake(&log).await;
        world.lock().unwrap().accept_on_minority(writer.segment().id, Record::plain(Bytes::from_static(b"timed out")));
        let probe = FreshProbe::new(log);
        assert_eq!(probe.cut().await.unwrap_err().code, "rtdb/log-unavailable");
    }

    #[tokio::test]
    async fn a_fenced_segment_sends_the_reader_back_to_the_head() {
        let world = world();
        let log = log_of(&world, None);
        let (writer, version) = awake(&log).await;
        let probe = FreshProbe::new(log.clone());
        assert!(matches!(probe.cut().await.unwrap(), FreshCut::Hot { .. }));
        let chain = chain_base(writer.segment().id);
        let park = Next::Park { root: Bytes::from_static(b"root"), through: Lsn(0), chain, last_masking: Lsn(0) };
        log.heads.seal(&log.db, version, park).await.unwrap();
        assert_eq!(probe.cut().await.unwrap(), FreshCut::Cold { through: Lsn(0), last_masking: Lsn(0) });
    }

    /// Counts `fresh` rounds, and holds each one until the test releases it.
    struct Gated {
        inner: MemoryLog,
        rounds: std::sync::atomic::AtomicUsize,
        gate: tokio::sync::Semaphore,
    }

    impl Reads for Gated {
        fn fresh<'a>(&'a self, db: &'a DbRef) -> BoxFuture<'a, ReadResult<Fresh>> {
            Box::pin(async move {
                self.rounds.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                self.gate.acquire().await.expect("the gate stays open").forget();
                self.inner.fresh(db).await
            })
        }
        fn head<'a>(&'a self, db: &'a DbRef) -> BoxFuture<'a, ReadResult<Option<Versioned<Head>>>> { self.inner.head(db) }
        fn query<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, ReadResult<Query>> { self.inner.query(segment) }
        fn read<'a>(&'a self, segment: &'a SegmentRef, from: Lsn, max: usize) -> BoxFuture<'a, ReadResult<Page>> {
            self.inner.read(segment, from, max)
        }
        fn predecessor<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, ReadResult<Option<SegmentRef>>> {
            self.inner.predecessor(segment)
        }
        fn genesis<'a>(&'a self, segment: SegmentId, members: &'a [Member]) -> BoxFuture<'a, ReadResult<SegmentRef>> {
            self.inner.genesis(segment, members)
        }
        fn latest_seal<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, ReadResult<Option<BatchSeal>>> {
            self.inner.latest_seal(segment)
        }
        fn seals_after<'a>(&'a self, segment: &'a SegmentRef, after: Lsn, max: usize) -> BoxFuture<'a, ReadResult<Vec<BatchSeal>>> {
            self.inner.seals_after(segment, after, max)
        }
        fn seal_holding<'a>(&'a self, segment: &'a SegmentRef, at: Lsn) -> BoxFuture<'a, ReadResult<BatchSeal>> {
            self.inner.seal_holding(segment, at)
        }
        fn recovery_bound<'a>(&'a self, segment: &'a SegmentRef, held: &'a BatchSeal)
            -> BoxFuture<'a, ReadResult<logkeeper_contract::RecoveryBound>>
        {
            self.inner.recovery_bound(segment, held)
        }
        fn feed<'a>(&'a self, db: &'a DbRef, from: Lsn, max: usize) -> BoxFuture<'a, ReadResult<Feed>> {
            self.inner.feed(db, from, max)
        }
    }

    fn gated(world: &Arc<Mutex<MemoryLogWorld>>) -> Arc<Gated> {
        Arc::new(Gated { inner: handle(world), rounds: Default::default(), gate: tokio::sync::Semaphore::new(0) })
    }

    async fn settle() {
        for _ in 0..16 { tokio::task::yield_now().await; }
    }

    #[tokio::test]
    async fn concurrent_reads_invoked_while_a_round_is_in_flight_share_the_next_round() {
        let world = world();
        let (writer, _) = awake(&log_of(&world, None)).await;
        let gated = gated(&world);
        let probe = FreshProbe::new(log_of(&world, Some(Arc::clone(&gated) as Arc<dyn Reads>)));
        let first = tokio::spawn({ let probe = probe.clone(); async move { probe.cut().await } });
        settle().await;
        assert_eq!(gated.rounds.load(std::sync::atomic::Ordering::SeqCst), 1);
        // Invoked after the first round was sent: neither may answer from it.
        writer.append(Lsn(1), vec![Record::plain(Bytes::from_static(b"after"))]).await.unwrap();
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
        let world = world();
        awake(&log_of(&world, None)).await;
        let gated = gated(&world);
        gated.gate.add_permits(2);
        let probe = FreshProbe::new(log_of(&world, Some(Arc::clone(&gated) as Arc<dyn Reads>)));
        probe.cut().await.unwrap();
        probe.cut().await.unwrap();
        assert_eq!(gated.rounds.load(std::sync::atomic::Ordering::SeqCst), 2, "a finished round answers no later read");
    }
}
