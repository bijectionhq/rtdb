//! Fresh reads on the head register (IDEAL §0.3, §2.3, SPEC r4 §4.1).
//!
//! **One reader rule.** A fresh read answers only from a `HeadReads::fresh` round sent after the read was invoked, from a
//! quorum that is all unfenced and shows `commit ≥ target`. Writer and reader alike answer by it; a writer's self-seal
//! is hygiene, never a second rule.
//!
//! Concurrent reads of one database share rounds ([`FreshProbe`]). A read joins the round not yet sent, or sends one
//! when none is in flight; a round already in flight was sent before the read was invoked, so the read waits for the
//! next one rather than joining it. Only waiting reads keep rounds alive.
//!
//! A fenced segment sends the round back to the head, never to a cached `Cold` one: nothing tells a reader holding a
//! cached `Cold` head that the database woke.

#[path = "fresh_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fresh_step;

use std::sync::{Arc, Mutex, Weak};

use futures::future::{BoxFuture, FutureExt, Shared, WeakShared};
use logkeeper_contract::{Fresh, Head, Lsn, Refusal, SegmentId};
use crate::DatabaseLog;
use uuid::Uuid;
use rtdb_value::error::{Anomaly, Result};

use crate::{QuorumHead, checked_head, log_anomaly};
pub use joining::{Join, join};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod joining;

/// Where a fresh read answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FreshCut {
    /// The database is awake on `segment`: answer at `target`, applying only records at or below it.
    Hot { segment: SegmentId, target: Lsn, last_masking: Lsn },
    /// The database is parked: its root at `through` is its state.
    Cold { through: Lsn, last_masking: Lsn },
}

impl FreshCut {
    fn point(self) -> fresh_step::Point {
        match self {
            Self::Hot { target, last_masking, .. } => fresh_step::hot(target.0, last_masking.0),
            Self::Cold { through, last_masking } => fresh_step::cold(through.0, last_masking.0),
        }
    }

    pub fn position(self) -> Lsn {
        Lsn(fresh_step::position(self.point()))
    }
}

type RoundRead = BoxFuture<'static, std::result::Result<Fresh, Refusal>>;
type Round = Shared<RoundRead>;

struct RegisteredRound {
    id: Arc<()>,
    read: WeakShared<RoundRead>,
}

/// The rounds of one database. `sent` is in flight and closed to joiners; `next` is open to joiners and is sent once
/// `sent` finishes.
#[derive(Default)]
struct Rounds {
    sent: Option<RegisteredRound>,
    next: Option<RegisteredRound>,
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
        let next = rounds.next.as_ref().and_then(|next| next.read.upgrade());
        let after = rounds.sent.as_ref().and_then(|sent| sent.read.upgrade());
        let joined = join(next.is_some(), after.is_some());
        if let (Join::Share, Some(next)) = (joined, next) {
            return next;
        }
        let id = Arc::new(());
        let inner = Arc::clone(self);
        let landing = Landing { inner: Arc::downgrade(self), id: Arc::clone(&id) };
        let round = async move {
            let _landing = landing;
            if let Some(after) = after {
                let _ = after.await;
                // Closed to joiners from here: a read that arrives now waits for the round after this one.
                let mut rounds = inner.rounds();
                rounds.sent = rounds.next.take();
            }
            inner.log.head_reads().fresh(&inner.log.db).await
        }.boxed().shared();
        // A round that is not registered still answers its caller; no other read joins it.
        if let Some(read) = round.downgrade() {
            let registered = RegisteredRound { id, read };
            if joined == Join::Queue { rounds.next = Some(registered) } else { rounds.sent = Some(registered) }
        }
        round
    }
}

/// Removes a round on completion or cancellation, even if it never reached its first poll.
struct Landing {
    inner: Weak<Inner>,
    id: Arc<()>,
}

impl Drop for Landing {
    fn drop(&mut self) {
        let Some(inner) = self.inner.upgrade() else { return };
        let mut rounds = inner.rounds();
        if rounds.sent.as_ref().is_some_and(|sent| Arc::ptr_eq(&sent.id, &self.id)) {
            rounds.sent = None;
        }
        if rounds.next.as_ref().is_some_and(|next| Arc::ptr_eq(&next.id, &self.id)) {
            rounds.next = None;
        }
    }
}

/// One database's head-register round monitor, shared by its readers.
#[derive(Clone)]
pub struct FreshProbe(Arc<Inner>);

impl FreshProbe {
    pub fn new(log: DatabaseLog) -> Self {
        Self(Arc::new(Inner { log, rounds: Mutex::default() }))
    }

    pub fn db(&self) -> Uuid { self.0.log.database() }

    pub fn log(&self) -> &DatabaseLog { &self.0.log }

    /// A handle that does not keep the probe's rounds alive, for a node's registry of probes.
    pub fn downgrade(&self) -> WeakFreshProbe { WeakFreshProbe(Arc::downgrade(&self.0)) }

    /// The cut a fresh read invoked now answers at.
    pub async fn cut(&self) -> Result<FreshCut> {
        match self.0.join().await.map_err(log_anomaly)? {
            Fresh::Hot { segment, query, .. } => {
                let cut = FreshCut::Hot { segment: segment.id, target: query.target, last_masking: query.last_masking };
                fresh_step::committed_cut(query.committed(), cut).ok_or_else(|| Anomaly::from_code(
                    crate::errors::FRESH_UNCOMMITTED_ROUND, "A fresh round answered an uncommitted or fenced query",
                ))
            }
            Fresh::Settled(head) => {
                use fresh_step::{Rejection, Settled};

                checked_head(&self.0.log, &head.value)?;
                let reply = match head.value {
                    Head::Cold(image) => Settled::Image(FreshCut::Cold {
                        through: image.cut.through, last_masking: image.cut.last_masking,
                    }),
                    Head::End { .. } => Settled::End,
                    Head::Hot { .. } => Settled::Hot,
                };
                fresh_step::settled_cut(reply).map_err(|why| match why {
                    Rejection::Ended => Anomaly::gone("The database has ended"),
                    Rejection::StillHot => Anomaly::from_code(crate::errors::FRESH_SETTLED_HOT, "A settled fresh read named a Hot head"),
                })
            }
        }
    }

    /// The head an exact-cut mirror is checked against: the cut, with the last masking position at or below it.
    pub async fn quorum_head(&self) -> Result<QuorumHead> {
        let (head, last_masking) = fresh_step::quorum(self.cut().await?.point());
        Ok(QuorumHead { head: Lsn(head), last_masking: Lsn(last_masking) })
    }
}

/// A [`FreshProbe`] that its writers have not kept alive once [`WeakFreshProbe::upgrade`] answers `None`.
#[derive(Clone)]
pub struct WeakFreshProbe(std::sync::Weak<Inner>);

impl WeakFreshProbe {
    pub fn upgrade(&self) -> Option<FreshProbe> { fresh_step::upgrade_probe(self.0.upgrade(), FreshProbe) }
}

#[cfg(test)]
mod tests {
    const KEEPER_PARTITIONED: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.log/keeper-partitioned", rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable));
    use std::{sync::Arc, time::Duration};

    use bytes::Bytes;
    use logkeeper::{KeeperPort, Log, LogConfig, MemoryRegisters};
    use logkeeper_contract::{
        BoxFuture, CellId, DbRef, Feed, Fresh, Head, HeadVersion, Heads, EvidenceVerifier, Lsn, Next, NoRoots, NodeId,
        ReadResult, HeadReads, Record, Scope, Sealed, Versioned, Writer, chain_base,
    };
    use logkeeper_testkit::MemorySegmentKeys;
    use rtdb_effects::deterministic::{
        CallFault, CallRule, DeterministicEffects, FaultPlan, Occurrence, ProcessIdentity, Seed,
    };
    use rtdb_value::error::Anomaly;
    use crate::{
        DatabaseLog,
        keeper::{LogTier, faulty::{ArcKeeperPort, Faulty}},
        memory::{KeeperSet, in_process_simulated},
    };

    use super::{FreshCut, FreshProbe};

    const KEY: [u8; 32] = [1; 32];
    const QUIET_MS: u64 = 100;
    const NODE: &str = "node-1";

    fn scope() -> Scope {
        Scope { cell: CellId::new("cell").unwrap(), pool: logkeeper_testkit::test_pool("pool") }
    }

    /// Node 1's log client over an in-process set of three keepers in three zones, its keeper calls decorated with the
    /// scheduler's consultation.
    struct Keepers {
        log: Arc<Log>,
        verifier: Arc<dyn EvidenceVerifier>,
        _tier: LogTier,
        _keepers: KeeperSet,
    }

    fn keepers(det: &DeterministicEffects) -> Keepers {
        let scope = scope();
        let (keepers, ports) = in_process_simulated(scope.cell.clone(), 3, 3, QUIET_MS, logkeeper_contract::ClockBounds::DEFAULT, &det.effects()).unwrap();
        let crate::keeper::KeeperBoundary::Standard { port, placement } = ports.boundary(KEY, NodeId(1), scope.pool.clone()) else {
            panic!("expected an in-process keeper port");
        };
        let port: Arc<dyn KeeperPort> =
            Arc::new(Faulty::new(ArcKeeperPort(port), det.consultation(), ProcessIdentity::new(NODE)));
        let tier = LogTier::new(
            crate::keeper::KeeperBoundary::standard(port, placement),
            Arc::new(MemoryRegisters::new()), scope.cell, scope.pool, QUIET_MS,
            LogConfig::new(Duration::from_millis(QUIET_MS)), keepers.verifier(), Arc::new(MemorySegmentKeys::new()),
            Arc::new(NoRoots),
            crate::keeper::node_ports(&det.effects()),
        ).unwrap();
        Keepers { log: tier.log().unwrap(), verifier: keepers.verifier(), _tier: tier, _keepers: keepers }
    }

    /// The keepers other than keeper 1 refuse every append of node 1: an append reaches one keeper of three, fewer than
    /// a quorum, which is what a writer that timed out mid-append leaves behind.
    fn minority_plan() -> FaultPlan {
        ["keeper/2", "keeper/3"].into_iter().fold(FaultPlan::empty(), |plan, keeper| plan.with_call_rule(CallRule {
            process: Some(ProcessIdentity::new(NODE)),
            domain: "keeper".into(),
            operation: Some("append".into()),
            detail: Some(keeper.into()),
            occurrence: Occurrence::Every,
            fault: CallFault::Refuse(Anomaly::from_code(KEEPER_PARTITIONED, "The keeper is out of reach")),
        }))
    }

    fn run<F: std::future::Future>(plan: FaultPlan, test: impl FnOnce(Keepers) -> F) -> F::Output {
        let det = DeterministicEffects::new(Seed(9), plan).unwrap();
        let keepers = det.block_on(async { keepers(&det) });
        det.block_on(test(keepers))
    }

    /// Database 9's log, optionally overriding the head reads.
    fn log_of(keepers: &Keepers, head_reads: Option<Arc<dyn HeadReads>>) -> DatabaseLog {
        let mut log = crate::PoolLog::new(
            Arc::clone(&keepers.log), Arc::clone(&keepers.verifier), crate::CellLimits::TEST_DEFAULT, scope(),
        ).with_scoped_heads(keepers._tier.scoped_heads()).database(uuid::Uuid::from_u128(9));
        if let Some(head_reads) = head_reads {
            log.set_fixture_head_reads(head_reads);
        }
        log
    }

    async fn awake(log: &DatabaseLog) -> (Box<dyn Writer>, HeadVersion) {
        let born = log.heads().birth(&log.db, logkeeper_contract::Birth::empty(log.db.db, Bytes::from_static(b"empty"))).await.unwrap();
        match log.heads().seal(logkeeper_contract::SealEnvelope::new(&log.db, born.version, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap() {
            Sealed::Hot { head, writer } => (writer, head.version),
            Sealed::Settled(head) => panic!("a wake installs a Hot head, not {head:?}"),
        }
    }

    #[test]
    fn a_fresh_read_answers_at_the_committed_target_with_its_last_masking_position() {
        run(FaultPlan::empty(), |keepers| async move {
            let log = log_of(&keepers, None);
            let (writer, _) = awake(&log).await;
            writer.send(Lsn(1), vec![Record::plain(Bytes::from_static(b"a"), [0; 32]), Record::masking(Bytes::from_static(b"b"), [0; 32])])
                .unwrap()
                .await.unwrap();
            let probe = FreshProbe::new(log);
            assert_eq!(probe.cut().await.unwrap(), FreshCut::Hot { segment: writer.segment().id, target: Lsn(2), last_masking: Lsn(2) });
        });
    }

    #[test]
    fn a_target_accepted_by_one_keeper_only_is_never_answered() {
        run(minority_plan(), |keepers| async move {
            let log = log_of(&keepers, None);
            let (writer, _) = awake(&log).await;
            assert!(
                writer.send(Lsn(1), vec![Record::plain(Bytes::from_static(b"timed out"), [0; 32])]).unwrap().await.is_err(),
                "an append one keeper of three accepts commits nothing",
            );
            let probe = FreshProbe::new(log);
            match probe.cut().await {
                Ok(cut) => assert_eq!(cut, FreshCut::Hot { segment: writer.segment().id, target: Lsn(0), last_masking: Lsn(0) }),
                Err(error) => assert_eq!(error.code.name, "rtdb/log-unavailable"),
            }
        });
    }

    #[test]
    fn a_fenced_segment_sends_the_reader_back_to_the_head() {
        run(FaultPlan::empty(), |keepers| async move {
            let log = log_of(&keepers, None);
            let (writer, version) = awake(&log).await;
            let probe = FreshProbe::new(log.clone());
            assert!(matches!(probe.cut().await.unwrap(), FreshCut::Hot { .. }));
            let chain = chain_base(writer.segment().id);
            let park = crate::ParkedRoot::assumed(Bytes::from_static(b"root"), Lsn(0), chain, Lsn(0));
            log.seal_parked(version, park, crate::scoped_head::RecordedCut::default()).await.unwrap();
            assert_eq!(probe.cut().await.unwrap(), FreshCut::Cold { through: Lsn(0), last_masking: Lsn(0) });
        });
    }

    /// Counts `fresh` rounds, and holds each one until the test releases it.
    struct Gated {
        inner: Arc<Log>,
        rounds: std::sync::atomic::AtomicUsize,
        gate: tokio::sync::Semaphore,
    }

    impl HeadReads for Gated {
        fn fresh<'a>(&'a self, db: &'a DbRef) -> BoxFuture<'a, ReadResult<Fresh>> {
            Box::pin(async move {
                self.rounds.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                self.gate.acquire().await.expect("the gate stays open").forget();
                self.inner.fresh(db).await
            })
        }
        fn head<'a>(&'a self, db: &'a DbRef) -> BoxFuture<'a, ReadResult<Option<Versioned<Head>>>> {
            Box::pin(async move { self.inner.head(db).await })
        }
        fn feed<'a>(&'a self, db: &'a DbRef, from: Lsn, max: usize) -> BoxFuture<'a, ReadResult<Feed>> {
            Box::pin(async move { self.inner.feed(db, from, max).await })
        }
    }

    fn gated(keepers: &Keepers) -> Arc<Gated> {
        Arc::new(Gated { inner: Arc::clone(&keepers.log), rounds: Default::default(), gate: tokio::sync::Semaphore::new(0) })
    }

    async fn settle() {
        for _ in 0..16 { tokio::task::yield_now().await; }
    }

    #[test]
    fn dropping_the_last_read_evicts_its_sent_round() {
        run(FaultPlan::empty(), |keepers| async move {
            let (writer, _) = awake(&log_of(&keepers, None)).await;
            let gated = gated(&keepers);
            let probe = FreshProbe::new(log_of(&keepers, Some(gated.clone())));
            let mut first = Box::pin(probe.cut());
            assert!(futures::poll!(&mut first).is_pending());
            drop(first);
            assert!(probe.0.rounds().sent.is_none());

            writer.send(Lsn(1), vec![Record::plain(Bytes::from_static(b"after"), [0; 32])]).unwrap().await.unwrap();
            gated.gate.add_permits(1);
            assert_eq!(probe.cut().await.unwrap().position(), Lsn(1));
            assert_eq!(gated.rounds.load(std::sync::atomic::Ordering::SeqCst), 2);
        });
    }

    #[test]
    fn dropping_the_queued_reads_evicts_their_round_and_releases_the_sent_round() {
        run(FaultPlan::empty(), |keepers| async move {
            awake(&log_of(&keepers, None)).await;
            let gated = gated(&keepers);
            let probe = FreshProbe::new(log_of(&keepers, Some(gated.clone())));
            let mut first = Box::pin(probe.cut());
            let mut later = Box::pin(probe.cut());
            assert!(futures::poll!(&mut first).is_pending());
            assert!(futures::poll!(&mut later).is_pending());
            drop(first);
            {
                let rounds = probe.0.rounds();
                assert!(rounds.sent.is_some());
                assert!(rounds.next.is_some());
            }
            drop(later);
            let rounds = probe.0.rounds();
            assert!(rounds.sent.is_none());
            assert!(rounds.next.is_none());
            assert_eq!(gated.rounds.load(std::sync::atomic::Ordering::SeqCst), 1);
        });
    }

    #[test]
    fn dropping_a_queued_round_leaves_the_sent_round_closed_to_new_reads() {
        run(FaultPlan::empty(), |keepers| async move {
            awake(&log_of(&keepers, None)).await;
            let gated = gated(&keepers);
            let probe = FreshProbe::new(log_of(&keepers, Some(gated.clone())));
            let mut first = Box::pin(probe.cut());
            assert!(futures::poll!(&mut first).is_pending());
            let queued = probe.0.join();
            drop(queued);
            assert!(probe.0.rounds().next.is_none());

            let mut later = Box::pin(probe.cut());
            assert!(futures::poll!(&mut later).is_pending());
            gated.gate.add_permits(1);
            first.await.unwrap();
            assert!(futures::poll!(&mut later).is_pending());
            assert_eq!(gated.rounds.load(std::sync::atomic::Ordering::SeqCst), 2);
            gated.gate.add_permits(1);
            later.await.unwrap();
        });
    }

    #[test]
    fn concurrent_reads_invoked_while_a_round_is_in_flight_share_the_next_round() {
        run(FaultPlan::empty(), |keepers| async move {
            let (writer, _) = awake(&log_of(&keepers, None)).await;
            let gated = gated(&keepers);
            let probe = FreshProbe::new(log_of(&keepers, Some(Arc::clone(&gated) as Arc<dyn HeadReads>)));
            let first = tokio::spawn({ let probe = probe.clone(); async move { probe.cut().await } });
            settle().await;
            assert_eq!(gated.rounds.load(std::sync::atomic::Ordering::SeqCst), 1);
            // Invoked after the first round was sent: neither may answer from it.
            writer.send(Lsn(1), vec![Record::plain(Bytes::from_static(b"after"), [0; 32])]).unwrap().await.unwrap();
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
        });
    }

    #[test]
    fn a_read_after_every_round_finished_sends_a_round_of_its_own() {
        run(FaultPlan::empty(), |keepers| async move {
            awake(&log_of(&keepers, None)).await;
            let gated = gated(&keepers);
            gated.gate.add_permits(2);
            let probe = FreshProbe::new(log_of(&keepers, Some(Arc::clone(&gated) as Arc<dyn HeadReads>)));
            probe.cut().await.unwrap();
            probe.cut().await.unwrap();
            assert_eq!(gated.rounds.load(std::sync::atomic::Ordering::SeqCst), 2, "a finished round answers no later read");
        });
    }
}
