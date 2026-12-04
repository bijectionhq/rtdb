use std::collections::HashMap;

use super::{super::{FetchedRoot, LossEvidence, fork_child, leaf_digest}, *};

fn db() -> DbId { DbId(uuid::Uuid::from_u128(7)) }

const ONE: WriterKey = WriterKey([1; 32]);
const TWO: WriterKey = WriterKey([2; 32]);

fn record(bytes: &'static [u8]) -> Vec<Record> { vec![Record::plain(Bytes::from_static(bytes))] }

fn cold(through: u64, chain: Digest32) -> Next {
    reroot(through, chain, Vec::new())
}

fn reroot(through: u64, chain: Digest32, leaves: Vec<Digest32>) -> Next {
    Next::Cold { root: Bytes::from_static(b"r"), through: Lsn(through), chain, leaves, last_masking: Lsn(0) }
}

fn hot(writer: WriterKey) -> Next { Next::Hot { writer, checkpoint: None } }

async fn awake_db(log: &MemoryLog, key: WriterKey, db: DbId) -> (MemoryLogHandle, SegmentRef, HeadVersion) {
    let handle = log.as_writer(key);
    let born = handle.create(db, Bytes::from_static(b"empty")).await.unwrap();
    let won = handle.seal(db, born.version, hot(key)).await.unwrap();
    (handle, won.head.segment().expect("a wake installs a Hot head"), won.version)
}

async fn awake(log: &MemoryLog, key: WriterKey) -> (MemoryLogHandle, SegmentRef, HeadVersion) {
    awake_db(log, key, db()).await
}

/// Root objects by digest, as RTDB's root store answers Logkeeper's `RootFetch`.
#[derive(Default)]
struct Roots(Mutex<HashMap<Digest32, FetchedRoot>>);

impl Roots {
    fn put(&self, db: DbId, bytes: &'static [u8], through: Lsn, chain: Digest32, basis: RootBasis) {
        let fetched = FetchedRoot { bytes: Bytes::from_static(bytes), db: scoped(db), through, chain, basis };
        self.0.lock().unwrap().insert(root_digest(bytes), fetched);
    }
}

impl RootFetch for Roots {
    fn fetch_root(&self, db: &DbRef, digest: &[u8; 32]) -> Option<FetchedRoot> {
        self.0.lock().unwrap().get(digest).filter(|root| root.db == *db).cloned()
    }
}

/// `db`, awake, with `records` appended in one batch and a flush root `root` checkpointed at their end, and the log
/// fetching roots from `roots`.
async fn flushed(log: &MemoryLog, roots: &Arc<Roots>, db: DbId, records: Vec<Record>, root: &'static [u8])
    -> (MemoryLogHandle, SegmentRef, HeadVersion, Checkpoint)
{
    let (handle, segment, version) = awake_db(log, ONE, db).await;
    handle.set_root_fetch(Arc::clone(roots) as Arc<dyn RootFetch>);
    let appended = handle.append(&segment, Lsn(1), records).await.unwrap();
    let checkpoint = handle.checkpoint(&segment, appended.end, root_digest(root), Lsn(0)).unwrap();
    roots.put(db, root, appended.end, appended.chain, RootBasis::Checkpoint(Box::new(checkpoint.clone())));
    (handle, segment, version, checkpoint)
}

#[tokio::test]
async fn a_flush_roots_checkpoint_verifies_against_its_root() {
    let log = MemoryLog::default();
    let roots = Arc::new(Roots::default());
    let (handle, segment, _, checkpoint) = flushed(&log, &roots, db(), [record(b"a"), record(b"b")].concat(), b"root").await;
    assert_eq!((checkpoint.through, checkpoint.db.clone()), (Lsn(2), scoped(db())));
    let fetched = checkpoint.verify(handle.verifier(), roots.as_ref()).expect("a committed checkpoint verifies");
    assert_eq!(fetched.bytes, Bytes::from_static(b"root"));
    assert!(checkpoint.verify(handle.verifier(), &super::super::NoRoots).is_err(), "a root that cannot be fetched fails closed");
    assert_eq!(handle.checkpoint(&segment, Lsn(1), root_digest(b"root"), Lsn(0)), Err(LogError::NotFound),
        "a checkpoint is taken only at a committed batch end");
    assert_eq!(log.as_writer(TWO).checkpoint(&segment, Lsn(2), root_digest(b"root"), Lsn(0)), Err(LogError::NotWriter));
}

#[tokio::test]
async fn a_fork_child_at_its_cap_reads_the_parent_there_and_starts_a_fresh_chain() {
    let log = MemoryLog::default();
    let roots = Arc::new(Roots::default());
    let parent = DbId(uuid::Uuid::from_u128(99));
    let records = [record(b"a"), record(b"b"), record(b"c")].concat();
    let (handle, _, _, checkpoint) = flushed(&log, &roots, parent, records, b"parent").await;

    let cap = Lsn(2);
    let (through, chain, last_masking) = fork_child(&checkpoint, cap);
    let basis = RootBasis::Fork { parent: Box::new(checkpoint.clone()), cap };
    assert_eq!(handle.adopt(db(), Bytes::from_static(b"child"), through, checkpoint.chain, basis.clone(), last_masking, HeadVersion(0)).await,
        Err(LogError::InvalidBasis), "a child does not continue its parent's chain");
    let past = RootBasis::Fork { parent: Box::new(checkpoint.clone()), cap: Lsn(4) };
    assert_eq!(handle.adopt(db(), Bytes::from_static(b"child"), Lsn(4), fork_child(&checkpoint, Lsn(4)).1, past, Lsn(0), HeadVersion(0)).await,
        Err(LogError::InvalidBasis), "a cap past the parent's checkpoint");
    let adopted = handle.adopt(db(), Bytes::from_static(b"child"), through, chain, basis.clone(), last_masking, HeadVersion(0)).await.unwrap();
    assert_eq!(adopted.head.recorded(), cap, "the child is exactly the parent at its cap");
    assert_eq!(handle.check_head(db(), &adopted.head), Ok(()));

    let woken = handle.seal(db(), adopted.version, hot(ONE)).await.unwrap();
    let segment = woken.head.segment().unwrap();
    assert_eq!(segment.genesis.base, Lsn(3), "the child's own records follow its cap");
    assert!(matches!(&segment.genesis.predecessor, Predecessor::Root { basis: found, through: Lsn(2), .. } if *found == basis));
    handle.append(&segment, Lsn(3), record(b"own")).await.unwrap();
    assert_eq!(handle.query(&segment).await.unwrap().commit, Lsn(3));
}

#[tokio::test]
async fn a_declared_loss_of_a_never_flushed_database_lands_on_its_birth_basis() {
    let log = MemoryLog::default();
    let (writer, segment, version) = awake(&log, ONE).await;
    writer.append(&segment, Lsn(1), record(b"unflushed")).await.unwrap();
    log.lose_quorum(segment.id);
    let evidence = LossEvidence { keepers: segment.genesis.members[..2].iter().map(|member| member.keeper).collect(), statement: Bytes::from_static(b"zones a and b") };
    let ended = writer.seal(db(), version, Next::End {
        root: None, successor: None, lost: true, evidence: Some(evidence.clone()), durable: None,
    }).await.expect("a declared loss is never refused for want of a checkpoint");
    let Head::End { end, chain, basis: RootBasis::Lost { durable: DurablePoint::Empty, .. }, lost: true, .. } = &ended.head else {
        panic!("a created database's birth basis is Empty: {:?}", ended.head)
    };
    assert_eq!((*end, *chain), (Lsn(0), EMPTY_CHAIN));
    assert_eq!(writer.check_head(db(), &ended.head), Ok(()));
}

#[tokio::test]
async fn a_declared_loss_of_a_never_flushed_fork_child_lands_on_its_fork() {
    let log = MemoryLog::default();
    let roots = Arc::new(Roots::default());
    let parent = DbId(uuid::Uuid::from_u128(99));
    let (handle, _, _, checkpoint) = flushed(&log, &roots, parent, record(b"a"), b"parent").await;
    let (through, chain, last_masking) = fork_child(&checkpoint, Lsn(1));
    let basis = RootBasis::Fork { parent: Box::new(checkpoint.clone()), cap: Lsn(1) };
    let adopted = handle.adopt(db(), Bytes::from_static(b"child"), through, chain, basis, last_masking, HeadVersion(0)).await.unwrap();
    let woken = handle.seal(db(), adopted.version, hot(ONE)).await.unwrap();
    let segment = woken.head.segment().unwrap();
    log.lose_quorum(segment.id);
    let evidence = LossEvidence { keepers: segment.genesis.members[1..].iter().map(|member| member.keeper).collect(), statement: Bytes::new() };
    let ended = handle.seal(db(), woken.version, Next::End {
        root: None, successor: None, lost: true, evidence: Some(evidence), durable: None,
    }).await.unwrap();
    assert!(matches!(&ended.head, Head::End { end: Lsn(1), basis: RootBasis::Lost { durable: DurablePoint::Fork { cap: Lsn(1), .. }, .. }, .. }),
        "{:?}", ended.head);
}

#[tokio::test]
async fn a_reseal_carries_the_predecessors_newest_checkpoint() {
    let log = MemoryLog::default();
    let roots = Arc::new(Roots::default());
    let (writer, first, _, checkpoint) = flushed(&log, &roots, db(), record(b"a"), b"root").await;
    writer.append(&first, Lsn(2), record(b"b")).await.unwrap();
    log.lose_member(first.id);
    assert!(writer.needs_reseal(first.id));
    let resealed = writer.reseal(db(), Some(checkpoint.clone())).await.unwrap();
    let second = resealed.head.segment().unwrap();
    let Predecessor::Segment { id, end, checkpoint: Some(carried), .. } = &second.genesis.predecessor else {
        panic!("a reseal continues the fenced segment with its checkpoint: {:?}", second.genesis.predecessor)
    };
    assert_eq!((*id, *end, carried.as_ref()), (first.id, Lsn(2), &checkpoint));
    assert_ne!(second.genesis.segment_key, first.genesis.segment_key, "a fresh writer key per segment");
    assert!(!writer.needs_reseal(second.id));
}

#[tokio::test]
async fn a_segment_drops_only_under_a_checkpoint_through_its_end_and_its_key_goes_with_it() {
    let log = MemoryLog::default();
    let roots = Arc::new(Roots::default());
    let (writer, first, _, early) = flushed(&log, &roots, db(), record(b"a"), b"early").await;
    writer.append(&first, Lsn(2), record(b"b")).await.unwrap();
    assert_eq!(writer.drop_segment(&first, &early).await, Err(LogError::NotFenced));
    let resealed = writer.reseal(db(), Some(early.clone())).await.unwrap();
    assert_eq!(writer.drop_segment(&first, &early).await, Err(LogError::Needed { through: Lsn(2) }),
        "the checkpoint stops short of the segment's end");
    let second = resealed.head.segment().unwrap();
    assert_eq!(writer.drop_segment(&second, &early).await, Err(LogError::NotFenced), "the head's own segment");
    let end = writer.append(&second, Lsn(3), record(b"c")).await.unwrap().end;
    let covering = writer.checkpoint(&second, end, root_digest(b"late"), Lsn(0)).unwrap();
    assert_eq!(writer.drop_segment(&first, &covering).await, Err(LogError::RootUnavailable),
        "a drop fetches the root its coverage names, and keeps K_S when it cannot");
    assert!(log.holds_key(first.id));
    roots.put(db(), b"late", end, covering.chain, RootBasis::Checkpoint(Box::new(covering.clone())));
    writer.drop_segment(&first, &covering).await.unwrap();
    assert!(!log.holds_key(first.id), "a dropped segment's K_S is deleted");
    assert_eq!(writer.read(&first, Lsn(1), 10).await, Err(LogError::Punctured));
    assert_eq!(writer.drop_segment(&first, &covering).await, Ok(()), "a drop is idempotent");
}

#[tokio::test]
async fn a_park_names_exactly_the_recovered_end_and_its_basis_is_the_fences_checkpoint() {
    let log = MemoryLog::default();
    let roots = Arc::new(Roots::default());
    let (writer, segment, version) = awake(&log, ONE).await;
    writer.set_root_fetch(Arc::clone(&roots) as Arc<dyn RootFetch>);
    let appended = writer.append(&segment, Lsn(1), record(b"a")).await.unwrap();
    let minority = Record::masking(Bytes::from_static(b"b"));
    log.accept_on_minority(segment.id, minority.clone());
    assert_eq!(
        writer.seal(db(), version, cold(1, appended.chain)).await,
        Err(LogError::TailBeyondRoot { end: Lsn(2) }),
    );
    let recovered = writer.read(&segment, Lsn(2), 1).await.unwrap();
    assert_eq!(recovered.records, vec![(Lsn(2), minority)]);
    assert_eq!((recovered.committed, recovered.sealed), (Lsn(2), true));
    let chain = recovered.chain;
    let parked = writer.seal(db(), version, cold(2, chain)).await.unwrap();
    let Head::Cold { through, basis: RootBasis::Checkpoint(checkpoint), last_masking, .. } = &parked.head else {
        panic!("a park from Hot is backed by the fence's checkpoint: {:?}", parked.head)
    };
    assert_eq!((*through, checkpoint.through, *last_masking), (Lsn(2), Lsn(2), Lsn(2)));
    assert!(matches!(checkpoint.evidence, super::super::CheckpointEvidence::Sealed { .. }));
    assert_eq!(writer.check_head(db(), &parked.head), Ok(()));

    let parked_basis = RootBasis::Checkpoint(checkpoint.clone());
    assert_eq!(writer.seal(db(), parked.version, reroot(3, chain_step(&chain, &record(b"restored")[0]), vec![leaf_digest(&record(b"restored")[0])])).await,
        Err(LogError::RootUnavailable), "a seal over a parked head fetches the root its checkpoint names");
    roots.put(db(), b"r", Lsn(2), chain, parked_basis);
    let leaves = vec![leaf_digest(&record(b"restored")[0])];
    let extended = chain_step(&chain, &record(b"restored")[0]);
    assert_eq!(writer.seal(db(), parked.version, cold(3, extended)).await, Err(LogError::InvalidBasis),
        "a re-root names the leaves it folds");
    let restored = writer.seal(db(), parked.version, reroot(3, extended, leaves.clone())).await.unwrap();
    assert!(matches!(&restored.head, Head::Cold { basis: RootBasis::Reroot { prev, leaves: folded }, .. }
        if prev.as_ref() == checkpoint.as_ref() && *folded == leaves));
}

#[tokio::test]
async fn a_known_stale_seal_keeps_the_current_segment_appendable() {
    let log = MemoryLog::default();
    let writer = log.as_writer(ONE);
    let born = writer.create(db(), Bytes::from_static(b"empty")).await.unwrap();
    let current = writer.seal(db(), born.version, hot(ONE)).await.unwrap();
    let segment = current.head.segment().unwrap();
    assert_eq!(writer.seal(db(), born.version, cold(0, EMPTY_CHAIN)).await, Err(LogError::Moved { current: Box::new(current.clone()) }));
    assert_eq!(writer.append(&segment, Lsn(1), record(b"write")).await.map(|appended| appended.end), Ok(Lsn(1)));
}

#[tokio::test]
async fn another_node_fences_a_live_writer_only_after_its_silence() {
    let log = MemoryLog::default();
    let (_, segment, version) = awake(&log, ONE).await;
    let other = log.as_writer(TWO);
    assert_eq!(other.fence(&segment).await, Err(LogError::NotSilent { remaining_ms: 1 }));
    log.silence(ONE);
    let taken = other.seal(db(), version, hot(TWO)).await.unwrap();
    assert!(matches!(taken.head, Head::Hot { writer: TWO, .. }));
    assert_eq!(log.as_writer(ONE).append(&segment, Lsn(1), record(b"late")).await, Err(LogError::Fenced));
}

#[tokio::test]
async fn a_segment_within_the_roll_lead_of_d_seg_asks_its_writer_to_roll() {
    let log = MemoryLog::default();
    let (writer, segment, _) = awake(&log, ONE).await;
    let rolls_at = i64::try_from((D_SEG - crate::log::ROLL_LEAD).as_micros()).unwrap();
    log.set_time(rolls_at - 1);
    assert!(!writer.needs_reseal(segment.id));
    log.set_time(rolls_at);
    assert!(writer.needs_reseal(segment.id), "it rolls before Logkeeper refuses its appends at D_SEG");
}

#[tokio::test]
async fn an_injected_fault_answers_the_next_call_of_its_kind_once() {
    let log = MemoryLog::default();
    let faults = FaultLog::new(Arc::new(log.as_writer(ONE)));
    faults.inject(LogCall::Create, LogError::Busy);
    assert_eq!(faults.create(db(), Bytes::from_static(b"empty")).await, Err(LogError::Busy));
    assert!(faults.create(db(), Bytes::from_static(b"empty")).await.is_ok());
}

#[tokio::test]
async fn a_witness_checks_for_the_memory_cell_and_follows_the_keepers_clocks() {
    let log = MemoryLog::default();
    let handle = log.as_writer(ONE);
    let nonce = [9; 32];
    log.set_time(5_000_000);
    let witnessed = handle.witness(nonce).await.unwrap();
    let time = witnessed.check(&cell(), &nonce, log.identities().as_ref()).unwrap();
    assert_eq!((time.lo, time.hi), (5_000_000, 5_000_000));
    assert!(witnessed.check(&cell(), &[8; 32], log.identities().as_ref()).is_err(), "a witness answers its own nonce only");

    log.set_time(7_000_000);
    log.skew(WITNESSES[2].0, 250);
    let time = handle.witness(nonce).await.unwrap().check(&cell(), &nonce, log.identities().as_ref()).unwrap();
    assert_eq!((time.lo, time.hi), (7_000_000, 7_000_250));
}
