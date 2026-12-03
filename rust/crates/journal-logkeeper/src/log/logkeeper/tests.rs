//! One scenario per lifecycle act, run against [`MemoryLog`] and against the adapter over Logkeeper's in-process keepers
//! and memory head registers: the two must agree, and each run's history must pass Logkeeper's r4 history checker.

use std::{io::Write, path::PathBuf, sync::Arc, time::Duration};

use bytes::Bytes;
use journal_contract::{conformance::log_history::VERSION, next::log::NoRoots};
use signed_logkeeper::stream::log::{memory::MemoryKeepers, register::MemoryRegisters};

use super::{LogConfig, LogTier, LogkeeperLog};
use crate::log::{
    CellId, DbId, DbRef, Digest32, EMPTY_CHAIN, Feed, FetchedRoot, ForkFrom, Fresh, Head, HeadVersion, Log, LogError,
    LogLimits, LossEvidence, Lsn, Next, NodeId, PoolId, Predecessor, QUORUM, Record, RootBasis, RootFetch, RootPrev,
    SegmentRef, WriterKey, chain_base, chain_fold, chain_step, continues, leaf_digest, memory::MemoryLog,
    recording::{History, RecordingLog}, root_digest,
};

const Q: Duration = Duration::from_millis(1000);

/// The keepers' expiry of an empty segment: the least Logkeeper admits, 60 · `q`.
const EXPIRY: Duration = Duration::from_secs(60);

const LIMITS: LogLimits = LogLimits {
    quiet_ms: 1000, quota_bytes: 64 << 20, max_record_bytes: 1 << 20, journal: crate::JournalId(1),
};

fn key(n: u8) -> WriterKey { WriterKey([n; 32]) }

fn db(n: u128) -> DbId { DbId(uuid::Uuid::from_u128(n)) }

fn cell() -> CellId { CellId::new("cell").unwrap() }

fn pool() -> PoolId { PoolId::new("pool").unwrap() }

fn plain(bytes: &'static [u8]) -> Record { Record::plain(Bytes::from_static(bytes)) }

fn masking(bytes: &'static [u8]) -> Record { Record::masking(Bytes::from_static(bytes)) }

/// A park from `Hot`: no leaves.
fn cold(root: &'static [u8], through: u64, chain: Digest32) -> Next {
    reroot(root, through, chain, Vec::new())
}

/// A seal to `Cold` folding `leaves` on the parked root.
fn reroot(root: &'static [u8], through: u64, chain: Digest32, leaves: Vec<Digest32>) -> Next {
    Next::Cold { root: Bytes::from_static(root), through: Lsn(through), chain, leaves, last_masking: Lsn(0) }
}

/// The chain digest of `segment` after `records`, its records from its base.
fn chain_of(segment: &SegmentRef, records: &[Record]) -> Digest32 {
    chain_fold(chain_base(segment.id), records)
}

/// Nodes `1..=3` of one pool, and the faults a scenario needs.
trait World {
    fn node(&self, n: u8) -> &RecordingLog;
    /// Every head write, append and fresh read the nodes made.
    fn history(&self) -> &History;
    /// Keepers stop hearing from node `n` for longer than `q`.
    async fn silence(&self, n: u8);
    /// Node `n` reaches the keepers again.
    fn heal(&self, n: u8);
    /// One member of `segment` stops answering.
    fn lose_member(&self, segment: &SegmentRef);
    /// Two members of `segment` stop answering.
    fn lose_quorum(&self, segment: &SegmentRef);
    /// Lets background work (lanes, retries, beacons) finish.
    async fn settle(&self);
    /// The keepers expire `segment` if nothing was appended to it.
    async fn expire(&self, segment: &SegmentRef);
}

struct Memory {
    log: MemoryLog,
    nodes: Vec<RecordingLog>,
    history: Arc<History>,
}

impl Memory {
    fn new() -> Self {
        let log = MemoryLog::default();
        let history = History::new(cell(), pool());
        let nodes = (1..=3).map(|n| RecordingLog::new(Arc::new(log.as_writer(key(n))), history.clone())).collect();
        Self { log, nodes, history }
    }
}

impl World for Memory {
    fn node(&self, n: u8) -> &RecordingLog { &self.nodes[usize::from(n - 1)] }
    fn history(&self) -> &History { &self.history }
    async fn silence(&self, n: u8) { self.log.silence(key(n)) }
    fn heal(&self, _: u8) {}
    fn lose_member(&self, segment: &SegmentRef) { self.log.lose_member(segment.id) }
    fn lose_quorum(&self, segment: &SegmentRef) { self.log.lose_quorum(segment.id) }
    async fn settle(&self) {}
    async fn expire(&self, segment: &SegmentRef) { self.log.expire(segment.id) }
}

struct Keepers {
    keepers: MemoryKeepers,
    nodes: Vec<RecordingLog>,
    history: Arc<History>,
}

impl Keepers {
    fn new() -> Self {
        let keepers = MemoryKeepers::new(6, 3, u64::try_from(Q.as_millis()).unwrap())
            .with_expiry(u64::try_from(EXPIRY.as_millis()).unwrap())
            .unwrap();
        let registers = Arc::new(MemoryRegisters::new());
        let cell = cell();
        let history = History::new(cell.clone(), pool());
        let mut config = LogConfig::new(Q);
        config.call_timeout = Duration::from_millis(200);
        config.retries = 1;
        config.fresh_deadline = Duration::from_secs(3);
        let nodes = (1..=3)
            .map(|n| {
                let port = keepers.port(key(n).0, NodeId(u128::from(n)), cell.clone(), pool());
                let log: Arc<LogkeeperLog> =
                    LogTier::new(port, registers.clone(), keepers.members(), cell.clone(), LIMITS, config.clone(), keepers.identities())
                        .unwrap()
                        .log(&pool())
                        .unwrap();
                RecordingLog::new(log, history.clone())
            })
            .collect();
        Self { keepers, nodes, history }
    }

    fn cut(&self, n: u8, cut: bool) {
        for member in self.keepers.members() {
            self.keepers.cut(key(n).0, member.keeper, cut);
        }
    }
}

impl World for Keepers {
    fn node(&self, n: u8) -> &RecordingLog { &self.nodes[usize::from(n - 1)] }
    fn history(&self) -> &History { &self.history }

    async fn silence(&self, n: u8) {
        self.cut(n, true);
        tokio::time::sleep(Q * 2).await;
    }

    fn heal(&self, n: u8) { self.cut(n, false) }

    fn lose_member(&self, segment: &SegmentRef) { self.keepers.stop(segment.members()[0].keeper) }

    fn lose_quorum(&self, segment: &SegmentRef) {
        for member in &segment.members()[..2] {
            self.keepers.stop(member.keeper);
        }
    }

    async fn settle(&self) { tokio::time::sleep(Q * 2).await }

    async fn expire(&self, _: &SegmentRef) { tokio::time::sleep(EXPIRY + Q).await }
}

async fn wake<L: Log>(log: &L, n: u8, db: DbId) -> (SegmentRef, crate::log::HeadVersion) {
    let born = log.create(db, Bytes::from_static(b"empty")).await.unwrap();
    let won = log.seal(db, born.version, Next::Hot { writer: key(n) }).await.unwrap();
    (won.head.segment().expect("a wake installs a Hot head"), won.version)
}

async fn a_wake_appends_and_a_fresh_read_answers_at_the_committed_target(world: &impl World) {
    let (writer, reader) = (world.node(1), world.node(2));
    let born = writer.create(db(1), Bytes::from_static(b"empty")).await.unwrap();
    assert_eq!(born.head, Head::Cold {
        root: Bytes::from_static(b"empty"), through: Lsn(0), chain: EMPTY_CHAIN, basis: RootBasis::Empty, last_masking: Lsn(0),
    });
    let won = writer.seal(db(1), born.version, Next::Hot { writer: key(1) }).await.unwrap();
    assert_eq!(
        writer.seal(db(1), born.version, cold(b"stale", 0, EMPTY_CHAIN)).await,
        Err(LogError::Moved { current: Box::new(won.clone()) })
    );
    assert!(matches!(won.head, Head::Hot { writer, .. } if writer == key(1)));
    let segment = won.head.segment().unwrap();
    assert_eq!(segment.id, segment.genesis.id(), "the id is the digest of Logkeeper's canonical genesis");
    assert_eq!(segment.genesis.base, Lsn(1));
    assert_eq!(segment.genesis.predecessor, Predecessor::Root {
        digest: root_digest(b"empty"), through: Lsn(0), chain: EMPTY_CHAIN, basis: RootBasis::Empty,
    });

    let appended = writer.append(&segment, Lsn(1), vec![plain(b"a"), masking(b"b")]).await.unwrap();
    assert_eq!(appended.end, Lsn(2));
    assert!(appended.witnessed.acks.len() >= QUORUM, "a quorum of keepers witnessed the append");
    assert!(appended.witnessed.lo <= appended.witnessed.hi);

    let Ok(Fresh::Hot { segment: answered, query, .. }) = reader.fresh(db(1)).await else { panic!("awake and committed") };
    assert_eq!((answered.id, query.target, query.last_masking), (segment.id, Lsn(2), Lsn(2)));
    assert!(query.answers_at(Lsn(2)));
    let page = reader.read(&segment, Lsn(1), 10).await.unwrap();
    assert_eq!(page.records, vec![(Lsn(1), plain(b"a")), (Lsn(2), masking(b"b"))]);
    assert_eq!((page.committed, page.sealed), (Lsn(2), false));
}

async fn a_writer_fence_stops_its_own_appends(world: &impl World) {
    let writer = world.node(1);
    let (segment, _) = wake(writer, 1, db(2)).await;
    writer.append(&segment, Lsn(1), vec![plain(b"a")]).await.unwrap();
    let certificate = writer.fence(&segment).await.unwrap();
    assert_eq!(certificate.end(), Some((Lsn(1), chain_of(&segment, &[plain(b"a")]))));
    assert!(certificate.admits(&segment, Lsn(1), &chain_of(&segment, &[plain(b"a")]), false, writer.verifier()).is_ok(),
        "a quorum signed it under identities the cell CA issued");
    assert_eq!(writer.append(&segment, Lsn(2), vec![plain(b"b")]).await, Err(LogError::Fenced));
    assert!(writer.query(&segment).await.unwrap().fenced);
    assert!(writer.needs_reseal(segment.id));
}

async fn a_failover_waits_for_silence_and_fences_the_old_writer(world: &impl World) {
    let (old, new) = (world.node(1), world.node(2));
    let (segment, version) = wake(old, 1, db(3)).await;
    old.append(&segment, Lsn(1), vec![plain(b"a")]).await.unwrap();
    assert!(matches!(
        new.seal(db(3), version, Next::Hot { writer: key(2) }).await,
        Err(LogError::NotSilent { .. } | LogError::Unavailable)
    ), "a live writer is not fenced");

    world.silence(1).await;
    let moved = new.seal(db(3), version, Next::Hot { writer: key(2) }).await.unwrap();
    let next = moved.head.segment().unwrap();
    assert!(matches!(moved.head, Head::Hot { writer, .. } if writer == key(2)));
    assert_eq!(next.genesis.base, Lsn(2));
    assert!(matches!(&next.genesis.predecessor, Predecessor::Segment { id, end: Lsn(1), .. } if *id == segment.id));
    assert!(continues(&segment, &next.genesis.predecessor, new.verifier()), "the old writer signed the recovered end");
    assert_eq!(new.predecessor(&next).await, Ok(Some(segment.clone())));

    world.heal(1);
    assert_eq!(old.append(&segment, Lsn(2), vec![plain(b"b")]).await, Err(LogError::Fenced));
    assert_eq!(new.append(&next, Lsn(2), vec![plain(b"b")]).await.map(|appended| appended.end), Ok(Lsn(2)));
}

async fn a_park_names_the_recovered_end_and_a_cold_restore_moves_past_it(world: &impl World) {
    let writer = world.node(1);
    let (segment, version) = wake(writer, 1, db(4)).await;
    writer.append(&segment, Lsn(1), vec![plain(b"a"), masking(b"b")]).await.unwrap();
    let chain = chain_of(&segment, &[plain(b"a"), masking(b"b")]);
    assert_eq!(writer.seal(db(4), version, cold(b"r", 1, chain)).await, Err(LogError::TailBeyondRoot { end: Lsn(2) }));
    assert_eq!(writer.seal(db(4), version, cold(b"r", 3, chain)).await, Err(LogError::RootBeyondTail { end: Lsn(2) }));
    assert_eq!(writer.seal(db(4), version, cold(b"r", 2, chain_base(segment.id))).await, Err(LogError::ChainMismatch { chain }));
    assert_eq!(writer.seal(db(4), version, reroot(b"r", 2, chain, vec![[1; 32]])).await, Err(LogError::InvalidBasis),
        "a park from Hot folds no leaves");
    let parked = writer.seal(db(4), version, cold(b"r", 2, chain)).await.unwrap();
    let Head::Cold { root, through: Lsn(2), chain: parked_chain, basis: parked_basis, last_masking: Lsn(2) } = &parked.head
    else { panic!("a park from Hot parks at the recovered end: {:?}", parked.head) };
    assert!(root.as_ref() == b"r" && *parked_chain == chain);
    assert!(matches!(parked_basis, RootBasis::Segment { segment: sealed, end: Lsn(2), .. } if *sealed == segment.id));
    assert_eq!(parked.head.check_basis(writer.verifier()), Ok(()), "the park's quorum certificate admits its end");

    let leaves = vec![leaf_digest(&plain(b"restored"))];
    let extended = chain_step(&chain, &plain(b"restored"));
    assert_eq!(writer.seal(db(4), parked.version, reroot(b"s", 2, extended, leaves.clone())).await,
        Err(LogError::StaleRoot { through: Lsn(2) }));
    assert_eq!(writer.seal(db(4), parked.version, reroot(b"s", 3, extended, Vec::new())).await, Err(LogError::InvalidBasis),
        "a re-root names the leaves it folds");
    assert_eq!(writer.seal(db(4), parked.version, reroot(b"s", 3, [9; 32], leaves.clone())).await,
        Err(LogError::ChainMismatch { chain: extended }), "the chain is the parked one with the leaves folded on");
    let restored = writer.seal(db(4), parked.version, reroot(b"s", 3, extended, leaves.clone())).await.unwrap();
    let basis = RootBasis::reroot(b"r", Lsn(2), chain, parked_basis.clone(), leaves);
    assert_eq!(restored.head, Head::Cold {
        root: Bytes::from_static(b"s"), through: Lsn(3), chain: extended, basis: basis.clone(), last_masking: Lsn(2),
    });
    assert_eq!(restored.head.check_basis(writer.verifier()), Ok(()));

    let woken = writer.seal(db(4), restored.version, Next::Hot { writer: key(1) }).await.unwrap();
    let genesis = woken.head.segment().unwrap().genesis;
    assert_eq!((genesis.base, genesis.masking_base), (Lsn(4), Lsn(2)));
    assert_eq!(genesis.predecessor, Predecessor::Root { digest: root_digest(b"s"), through: Lsn(3), chain: extended, basis });
}

async fn a_fork_is_adopted_once_and_wakes_past_its_cut(world: &impl World) {
    let log = world.node(1);
    assert_eq!(log.adopt(db(5), Bytes::from_static(b"fork"), Lsn(5), [5; 32], RootBasis::Empty, Lsn(0), HeadVersion(0)).await,
        Err(LogError::InvalidBasis), "an empty basis admits only position zero");
    let adopted = log.adopt(db(5), Bytes::from_static(b"fork"), Lsn(0), EMPTY_CHAIN, RootBasis::Empty, Lsn(0), HeadVersion(0)).await.unwrap();
    assert_eq!(adopted.version, HeadVersion(1), "a fork child starts its own versions");
    assert_eq!(adopted.head, Head::Cold {
        root: Bytes::from_static(b"fork"), through: Lsn(0), chain: EMPTY_CHAIN, basis: RootBasis::Empty, last_masking: Lsn(0),
    });
    assert_eq!(log.adopt(db(5), Bytes::from_static(b"fork"), Lsn(0), EMPTY_CHAIN, RootBasis::Empty, Lsn(0), HeadVersion(0)).await,
        Err(LogError::Exists));
    assert_eq!(log.create(db(5), Bytes::from_static(b"fork")).await, Err(LogError::Exists));
    let woken = log.seal(db(5), adopted.version, Next::Hot { writer: key(1) }).await.unwrap();
    let genesis = woken.head.segment().unwrap().genesis;
    assert_eq!((genesis.base, genesis.masking_base), (Lsn(1), Lsn(0)));
}

async fn a_declared_loss_needs_evidence_naming_a_lost_quorum(world: &impl World) {
    let writer = world.node(1);
    let (segment, version) = wake(writer, 1, db(6)).await;
    writer.append(&segment, Lsn(1), vec![plain(b"a")]).await.unwrap();
    world.lose_quorum(&segment);
    let naming = |n: usize| Some(LossEvidence {
        keepers: segment.members()[..n].iter().map(|member| member.keeper).collect(),
        statement: Bytes::from_static(b"terminated"),
    });
    let end = |lost, evidence| Next::End { root: None, successor: Some((pool(), db(60))), lost, evidence };

    for (next, why) in [
        (end(true, None), "a loss without evidence"),
        (end(true, naming(1)), "evidence naming one member"),
        (end(false, naming(2)), "evidence without a loss"),
    ] {
        assert_eq!(writer.seal(db(6), version, next).await, Err(LogError::UnprovenLoss), "{why}");
    }
    assert_eq!(writer.seal(db(6), version, end(false, None)).await, Err(LogError::Unavailable),
        "without the declaration a minority fence refuses");

    let lost = writer.seal(db(6), version, end(true, naming(2))).await.unwrap();
    assert!(matches!(&lost.head, Head::End { end: Lsn(0), lost: true, successor: Some((_, named)), basis: RootBasis::Lost { .. }, .. }
        if *named == db(60)), "a declared loss records the segment's base − 1: {:?}", lost.head);
    assert_eq!(lost.head.check_basis(writer.verifier()), Ok(()), "a minority certificate admits only a declared loss");
}

async fn a_declared_loss_whose_fence_reaches_a_quorum_is_refused_and_a_plain_end_records_the_recovered_end(world: &impl World) {
    let writer = world.node(1);
    let (segment, version) = wake(writer, 1, db(11)).await;
    writer.append(&segment, Lsn(1), vec![plain(b"a")]).await.unwrap();
    let evidence = LossEvidence {
        keepers: segment.members()[..2].iter().map(|member| member.keeper).collect(),
        statement: Bytes::from_static(b"terminated"),
    };
    let next = Next::End { root: None, successor: Some((pool(), db(61))), lost: true, evidence: Some(evidence.clone()) };
    assert_eq!(writer.seal(db(11), version, next).await, Err(LogError::NotLost), "a quorum answered: nothing was lost");
    let next = Next::End { root: None, successor: Some((pool(), db(61))), lost: false, evidence: None };
    let ended = writer.seal(db(11), version, next).await.unwrap();
    assert!(matches!(&ended.head, Head::End { end: Lsn(1), lost: false, basis: RootBasis::Segment { .. }, .. }),
        "the recovered end, under a quorum certificate: {:?}", ended.head);
    assert_eq!(ended.head.check_basis(writer.verifier()), Ok(()));

    let parked = writer.create(db(12), Bytes::from_static(b"empty")).await.unwrap();
    let next = Next::End { root: None, successor: Some((pool(), db(62))), lost: true, evidence: Some(evidence) };
    assert_eq!(writer.seal(db(12), parked.version, next).await, Err(LogError::UnprovenLoss),
        "a loss is declared of a Hot head only");
}

async fn a_writer_that_lost_a_member_reseals_its_own_history(world: &impl World) {
    let (writer, other) = (world.node(1), world.node(2));
    let (segment, _) = wake(writer, 1, db(7)).await;
    writer.append(&segment, Lsn(1), vec![plain(b"a")]).await.unwrap();
    world.lose_member(&segment);
    writer.append(&segment, Lsn(2), vec![plain(b"b")]).await.unwrap();
    world.settle().await;
    assert!(writer.needs_reseal(segment.id));
    assert_eq!(other.reseal(db(7)).await, Err(LogError::NotWriter));

    let resealed = writer.reseal(db(7)).await.unwrap().head.segment().unwrap();
    assert_eq!((resealed.genesis.base, WriterKey(resealed.genesis.writer)), (Lsn(3), key(1)));
    assert!(matches!(&resealed.genesis.predecessor, Predecessor::Segment { id, end: Lsn(2), .. } if *id == segment.id));
    assert_eq!(writer.append(&resealed, Lsn(3), vec![plain(b"c")]).await.map(|appended| appended.end), Ok(Lsn(3)));
}

async fn a_trim_is_the_writers_and_a_segment_drops_once_a_root_covers_it(world: &impl World) {
    let (writer, other) = (world.node(1), world.node(2));
    let (segment, _) = wake(writer, 1, db(8)).await;
    writer.append(&segment, Lsn(1), vec![plain(b"a")]).await.unwrap();
    writer.append(&segment, Lsn(2), vec![plain(b"b")]).await.unwrap();
    assert_eq!(other.trim(&segment, Lsn(1)).await, Err(LogError::NotWriter));
    writer.trim(&segment, Lsn(1)).await.unwrap();
    assert_eq!(writer.read(&segment, Lsn(1), 10).await, Err(LogError::Trimmed { floor: Lsn(2) }),
        "the floor is the first position a read still returns");
    let page = writer.read(&segment, Lsn(2), 10).await.unwrap();
    assert_eq!((page.records, page.committed, page.sealed), (vec![(Lsn(2), plain(b"b"))], Lsn(2), false));

    assert_eq!(writer.drop_segment(&segment).await, Err(LogError::Needed { through: Lsn(0) }), "the head names it");
    let resealed = writer.reseal(db(8)).await.unwrap();
    assert_eq!(writer.drop_segment(&segment).await, Err(LogError::Needed { through: Lsn(2) }),
        "the new segment's predecessor chain reaches it before a root");
    assert_eq!(writer.genesis(segment.id, segment.members()).await, Ok(segment.clone()));
    let empty = resealed.head.segment().unwrap();
    writer.seal(db(8), resealed.version, cold(b"root", 2, chain_base(empty.id))).await.unwrap();
    writer.drop_segment(&segment).await.unwrap();
    assert_eq!(writer.genesis(segment.id, segment.members()).await, Err(LogError::NotFound));
}

async fn an_expired_segment_refuses_its_writers_first_append_and_it_reseals(world: &impl World) {
    let writer = world.node(1);
    let (segment, _) = wake(writer, 1, db(9)).await;
    world.expire(&segment).await;
    assert_eq!(writer.append(&segment, Lsn(1), vec![plain(b"a")]).await, Err(LogError::Expired));
    assert!(writer.needs_reseal(segment.id));
    let fresh = writer.reseal(db(9)).await.unwrap().head.segment().unwrap();
    assert_ne!(fresh.id, segment.id);
    assert_eq!(fresh.genesis.base, Lsn(1), "the tombstone accepted nothing");
    assert!(continues(&segment, &fresh.genesis.predecessor, writer.verifier()),
        "an empty predecessor ends at its base − 1 unsigned");
    assert_eq!(writer.append(&fresh, Lsn(1), vec![plain(b"a")]).await.map(|appended| appended.end), Ok(Lsn(1)));
}

async fn a_feed_reads_back_through_the_segment_chain_and_hands_off_below_it_to_the_history(world: &impl World) {
    let writer = world.node(1);
    let (segment, _) = wake(writer, 1, db(10)).await;
    writer.append(&segment, Lsn(1), vec![plain(b"a"), plain(b"b")]).await.unwrap();
    writer.trim(&segment, Lsn(1)).await.unwrap();
    assert_eq!(writer.feed(db(10), Lsn(1), 10).await, Ok(Feed::History { floor: Lsn(1) }), "trimmed");

    let resealed = writer.reseal(db(10)).await.unwrap();
    let next = resealed.head.segment().unwrap();
    writer.append(&next, Lsn(3), vec![plain(b"c")]).await.unwrap();
    assert_eq!(writer.feed(db(10), Lsn(2), 10).await, Ok(Feed::Records { records: vec![(Lsn(2), plain(b"b"))], committed: Lsn(2) }),
        "the predecessor holds position 2 up to its recovered end");
    assert_eq!(writer.feed(db(10), Lsn(3), 10).await, Ok(Feed::Records { records: vec![(Lsn(3), plain(b"c"))], committed: Lsn(3) }));

    writer.seal(db(10), resealed.version, cold(b"root", 3, chain_of(&next, &[plain(b"c")]))).await.unwrap();
    assert_eq!(writer.feed(db(10), Lsn(3), 10).await, Ok(Feed::History { floor: Lsn(3) }), "behind the parked root");
    assert_eq!(writer.feed(db(10), Lsn(4), 10).await, Ok(Feed::Records { records: Vec::new(), committed: Lsn(3) }));
}

/// Writes `history` where Logkeeper's `contract/replay` reads it, a header line then one call per line, and checks it.
fn checks(history: &History, world: &str, scenario: &str) {
    let dir = std::env::temp_dir().join("rtdb-log-history");
    std::fs::create_dir_all(&dir).unwrap();
    let path: PathBuf = dir.join(format!("{world}-{scenario}.jsonl"));
    let mut export = std::fs::File::create(&path).unwrap();
    writeln!(export, "{}", serde_json::json!({ "version": VERSION })).unwrap();
    for call in history.calls() {
        writeln!(export, "{}", serde_json::to_string(&call).unwrap()).unwrap();
    }
    history.assert_checks();
}

macro_rules! conformance {
    ($($scenario:ident),* $(,)?) => {
        mod memory_log {
            use super::World;
            $(
                #[tokio::test(start_paused = true)]
                async fn $scenario() {
                    let world = super::Memory::new();
                    super::$scenario(&world).await;
                    super::checks(world.history(), "memory_log", stringify!($scenario));
                }
            )*
        }

        mod over_logkeeper {
            use super::World;
            $(
                #[tokio::test(start_paused = true)]
                async fn $scenario() {
                    let world = super::Keepers::new();
                    super::$scenario(&world).await;
                    super::checks(world.history(), "over_logkeeper", stringify!($scenario));
                }
            )*
        }
    };
}

conformance!(
    a_wake_appends_and_a_fresh_read_answers_at_the_committed_target,
    a_writer_fence_stops_its_own_appends,
    a_failover_waits_for_silence_and_fences_the_old_writer,
    a_park_names_the_recovered_end_and_a_cold_restore_moves_past_it,
    a_fork_is_adopted_once_and_wakes_past_its_cut,
    a_declared_loss_needs_evidence_naming_a_lost_quorum,
    a_declared_loss_whose_fence_reaches_a_quorum_is_refused_and_a_plain_end_records_the_recovered_end,
    a_writer_that_lost_a_member_reseals_its_own_history,
    a_trim_is_the_writers_and_a_segment_drops_once_a_root_covers_it,
    an_expired_segment_refuses_its_writers_first_append_and_it_reseals,
    a_feed_reads_back_through_the_segment_chain_and_hands_off_below_it_to_the_history,
);

struct ParentRoot {
    digest: Digest32,
    reply: FetchedRoot,
}

impl RootFetch for ParentRoot {
    fn fetch_root(&self, parent: &DbRef, digest: &Digest32) -> Option<FetchedRoot> {
        (self.reply.db == *parent && self.digest == *digest).then(|| self.reply.clone())
    }
}

#[tokio::test(start_paused = true)]
async fn a_fork_requires_its_exact_parent_root_on_adopt_and_first_wake() {
    let keepers = MemoryKeepers::new(6, 3, LIMITS.quiet_ms);
    let port = keepers.port(key(1).0, NodeId(1), cell(), pool());
    let tier = LogTier::new(
        port,
        Arc::new(MemoryRegisters::new()),
        keepers.members(),
        cell(),
        LIMITS,
        LogConfig::new(Q),
        keepers.identities(),
    )
    .unwrap();
    let log = tier.log(&pool()).unwrap();
    let (parent, child) = (db(31), db(32));
    let (segment, version) = wake(log.as_ref(), 1, parent).await;
    let records = [plain(b"inherited"), plain(b"past the cap")];
    log.append(&segment, Lsn(1), records.to_vec())
        .await
        .unwrap();
    let parked = log
        .seal(
            parent,
            version,
            cold(b"parent root", 2, chain_of(&segment, &records)),
        )
        .await
        .unwrap();
    let Head::Cold {
        root,
        through,
        chain,
        basis: parent_basis,
        ..
    } = parked.head
    else {
        panic!("a park installs a cold head");
    };
    let digest = root_digest(&root);
    let parent = log.db(parent);
    let basis = RootBasis::Fork {
        parent: parent.clone(),
        from: ForkFrom::Root(Box::new(RootPrev {
            root: digest,
            through,
            chain,
            basis: parent_basis.clone(),
            leaves: Vec::new(),
        })),
        cap: Lsn(1),
    };
    let fetch = FetchedRoot {
        bytes: root,
        db: parent,
        through,
        chain,
        basis: parent_basis,
    };
    let adopt = || {
        log.adopt(
            child,
            Bytes::from_static(b"child root"),
            Lsn(1),
            chain_of(&segment, &records[..1]),
            basis.clone(),
            Lsn(0),
            HeadVersion(0),
        )
    };

    assert_eq!(adopt().await, Err(LogError::RootUnavailable));
    assert_eq!(log.head(child).await, Err(LogError::NotFound));
    log.set_root_fetch(Arc::new(ParentRoot {
        digest,
        reply: FetchedRoot {
            bytes: Bytes::from_static(b"substituted root"),
            ..fetch.clone()
        },
    }));
    assert_eq!(adopt().await, Err(LogError::ForkParent));
    assert_eq!(log.head(child).await, Err(LogError::NotFound));

    let exact = Arc::new(ParentRoot {
        digest,
        reply: fetch,
    });
    log.set_root_fetch(exact.clone());
    let adopted = adopt().await.unwrap();
    assert!(matches!(
        &adopted.head,
        Head::Cold {
            through: Lsn(1),
            ..
        }
    ));
    log.set_root_fetch(Arc::new(NoRoots));
    let wake_child = || log.seal(child, adopted.version, Next::Hot { writer: key(1) });
    assert_eq!(wake_child().await, Err(LogError::RootUnavailable));
    assert_eq!(log.head(child).await, Ok(adopted.clone()));
    log.set_root_fetch(exact);
    assert_eq!(
        wake_child()
            .await
            .unwrap()
            .head
            .segment()
            .unwrap()
            .genesis
            .base,
        Lsn(2)
    );
}

#[test]
fn a_keepers_list_names_each_keepers_zone_and_address_without_a_key() {
    let id = "6f1c2a3b-0000-4000-8000-000000000001";
    let endpoints = super::parse_keepers(&format!("{id}/a@k1:5448")).unwrap();
    assert_eq!(endpoints.len(), 1);
    assert_eq!(endpoints[0].member.keeper.0, uuid::Uuid::parse_str(id).unwrap().as_u128());
    assert_eq!((endpoints[0].member.zone.as_str(), endpoints[0].address.as_str()), ("a", "k1:5448"));
    assert!(super::parse_keepers(&format!("{id}/a/{}@k1:5448", "0a".repeat(32))).is_err(), "the old fence-key form");
    assert!(super::parse_keepers(&format!("{id}@k1:5448")).is_err(), "a keeper without a zone");
    assert!(super::parse_keepers(&format!("{id}/a@k1:5448,{id}/b@k2:5448")).is_err(), "a keeper listed twice");
}

#[tokio::test(start_paused = true)]
async fn both_logs_report_the_cells_limits() {
    let memory = Memory::new();
    assert_eq!(memory.node(1).limits(), None, "a memory log names none until it is given them");
    memory.log.set_limits(Some(LIMITS));
    assert_eq!(memory.node(2).limits(), Some(LIMITS));
    assert_eq!(Keepers::new().node(1).limits(), Some(LIMITS));
}
