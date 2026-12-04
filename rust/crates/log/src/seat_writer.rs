//! The capability to write one database's segment, as its seat holds it.

use std::{
    iter::once,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use logkeeper_contract::{
    Appended, BatchSeal, Checkpoint, D_SEG, Digest32, Lsn, ReadResult, Record, Refusal, SegmentId, SegmentRef, WriteError,
    WriteResult, Writer,
};
use tokio::{sync::RwLock, time::Instant};

use crate::roll_lead;

/// The one `Box<dyn Writer>` a seal returned for a database's segment, held for the seat's appender and flusher: a
/// Monitor, whose roll and withdrawal wait until every call in flight on the capability has returned.
///
/// The pipeline appends with the database unlocked while the flusher checkpoints under its lock, so both reach the
/// capability here. Only [`SeatWriter::roll`] swaps it, in place, and only [`SeatWriter::withdraw`] takes it out, once.
/// After that every call refuses `Fenced`, as Logkeeper's own handle does once fenced: nothing was sent.
pub struct SeatWriter {
    held: RwLock<Option<Box<dyn Writer>>>,
    /// Replaced whole, and by a roll only while it holds `held` for writing.
    stand: Mutex<Arc<Stand>>,
    lifetime: Duration,
}

/// Where a seat's capability writes and the segments below it that its reads reach: one value, which a roll replaces
/// whole, so a reader never sees a segment without the tail that leads to it.
#[derive(Clone, Debug)]
pub struct Stand {
    /// The segment the capability appends to.
    pub segment: SegmentRef,
    /// The fenced segments that hold the records between the root the writer opened from and `segment`, oldest first.
    pub tail: Vec<SegmentRef>,
    installed: Instant,
}

impl Stand {
    /// A stand seated now: its writer rolls one `roll_lead` before `lifetime` from here.
    fn seated(segment: SegmentRef, tail: Vec<SegmentRef>) -> Self {
        Self { segment, tail, installed: tokio::time::Instant::now() }
    }

    /// The segments a read walks, newest first.
    pub fn newest_first(&self) -> impl Iterator<Item = &SegmentRef> {
        once(&self.segment).chain(self.tail.iter().rev())
    }

    /// The oldest position the seat reads: only the writer drops a segment, and only under a checkpoint through its end.
    pub fn floor(&self) -> Lsn {
        self.tail.first().unwrap_or(&self.segment).genesis.base
    }

    /// The end of `from` that the roll off it recovered: the position before the segment that continues it.
    fn rolled_end(&self, from: SegmentId) -> Lsn {
        let next = self.tail.iter().chain(once(&self.segment)).skip_while(|segment| segment.id != from).nth(1)
            .unwrap_or(&self.segment);
        Lsn(next.genesis.base.0.saturating_sub(1))
    }
}

impl SeatWriter {
    /// The seat of `writer`, above the fenced segments `tail`, oldest first.
    pub fn new(writer: Box<dyn Writer>, tail: Vec<SegmentRef>) -> Self {
        Self::holding(writer.segment().clone(), tail, Some(writer))
    }

    /// The seat of a reader of `segment` above `tail`, which holds no capability: every write refuses `Fenced`, with
    /// nothing sent.
    pub fn reading(segment: SegmentRef, tail: Vec<SegmentRef>) -> Self {
        Self::holding(segment, tail, None)
    }

    fn holding(segment: SegmentRef, tail: Vec<SegmentRef>, writer: Option<Box<dyn Writer>>) -> Self {
        Self {
            held: RwLock::new(writer),
            stand: Mutex::new(Arc::new(Stand::seated(segment, tail))),
            lifetime: D_SEG,
        }
    }

    /// A writer whose client rolls segments after `lifetime` rather than `D_SEG`.
    pub fn rolling_within(self, lifetime: Duration) -> Self { Self { lifetime, ..self } }

    /// The stand as published now, which a roll in flight has not replaced yet.
    pub fn stand(&self) -> Arc<Stand> { Arc::clone(&lock(&self.stand)) }

    /// The stand once no roll is in flight.
    pub async fn settled(&self) -> Arc<Stand> {
        let _held = self.held.read().await;
        self.stand()
    }

    pub fn segment(&self) -> SegmentRef { self.stand().segment.clone() }

    /// Appends at `at`. A batch refused `Expired` holds nowhere (API-v1 §5.2), so the seat rolls in place
    /// ([`Self::roll`]) and sends it once more at `at`. Every other outcome is the caller's: an `Unknown` is settled by
    /// the recovered end and the caller's keyed retry, never sent again here.
    pub async fn append(&self, at: Lsn, records: Vec<Record>) -> WriteResult<Appended> {
        let expired = match self.held.read().await.as_ref() {
            None => return Err(WriteError::Definite(Refusal::Fenced)),
            Some(writer) => match writer.append(at, records.clone()).await {
                Err(WriteError::Definite(Refusal::Expired)) => writer.segment().id,
                outcome => return outcome,
            },
        };
        if self.roll(expired, None).await.is_err() {
            return Err(WriteError::Definite(Refusal::Expired));
        }
        match self.held.read().await.as_ref() {
            Some(writer) => writer.append(at, records).await,
            None => Err(WriteError::Definite(Refusal::Fenced)),
        }
    }

    pub async fn checkpoint(&self, through: Lsn, root: Digest32, last_masking: Lsn) -> ReadResult<Checkpoint> {
        self.held.read().await.as_ref().ok_or(Refusal::Fenced)?.checkpoint(through, root, last_masking)
    }

    pub async fn committed_seal(&self, through: Lsn) -> ReadResult<BatchSeal> {
        self.held.read().await.as_ref().ok_or(Refusal::Fenced)?.committed_seal(through)
    }

    /// Whether the writer must roll: Logkeeper says so (a member fenced, expired or degraded the segment, or its
    /// lifetime or record count is reached), or the segment is within [`roll_lead`] of its lifetime. A writer being
    /// rolled or withdrawn, or withdrawn, needs no roll here.
    pub fn needs_reseal(&self) -> bool {
        let Ok(held) = self.held.try_read() else { return false };
        held.as_ref().is_some_and(|writer| {
            writer.needs_reseal() || self.stand().installed.elapsed() + roll_lead(self.lifetime) >= self.lifetime
        })
    }

    /// Rolls the capability off `from` onto a fresh segment and `K_S` in place, once every call in flight on it has
    /// returned: `Writer::reseal`, the head CAS of every roll, with the fresh `K_S` written before it. The seat, its
    /// epoch and its tail stay, with `from` joining the tail. Answers the end of `from` the roll's fence recovered.
    /// A seat that already writes past `from` rolls nothing and answers the end its earlier roll recovered.
    ///
    /// A refusal decided before any fence leaves the capability writing `from`. Any other failure leaves the seat
    /// without one, as a withdrawal does, and the head names `from` or a segment no writer here holds, which the next
    /// wake seals onward.
    pub async fn roll(&self, from: SegmentId, checkpoint: Option<Checkpoint>) -> WriteResult<Lsn> {
        let mut held = self.held.write().await;
        let stand = self.stand();
        if stand.segment.id != from {
            return Ok(stand.rolled_end(from));
        }
        let writer = held.take().ok_or(WriteError::Definite(Refusal::Fenced))?;
        match writer.reseal(checkpoint).await {
            Ok(fresh) => {
                let segment = fresh.segment().clone();
                let end = Lsn(segment.genesis.base.0.saturating_sub(1));
                let mut published = lock(&self.stand);
                let mut tail = published.tail.clone();
                tail.push(published.segment.clone());
                *published = Arc::new(Stand::seated(segment, tail));
                drop(published);
                *held = Some(fresh);
                Ok(end)
            }
            Err(failed) => {
                *held = failed.writer;
                Err(failed.error)
            }
        }
    }

    /// Forgets the tail segments `dropped`: a covered drop deleted them, so they hold nothing to read again.
    pub fn forget(&self, dropped: &[SegmentId]) {
        if dropped.is_empty() {
            return;
        }
        let mut published = lock(&self.stand);
        let mut kept = Stand::clone(&published);
        kept.tail.retain(|segment| !dropped.contains(&segment.id));
        *published = Arc::new(kept);
    }

    /// Takes the capability out for a reseal, once every call in flight has returned. `None` once withdrawn.
    pub async fn withdraw(&self) -> Option<Box<dyn Writer>> {
        self.held.write().await.take()
    }
}

fn lock(stand: &Mutex<Arc<Stand>>) -> MutexGuard<'_, Arc<Stand>> {
    stand.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use logkeeper_contract::{BoxFuture, CellId, DbId, Head, Heads, NoRoots, NodeId, PoolId, Reads, ResealFailed, Sealed};
    use logkeeper_testkit::{MemoryLog, MemoryLogWorld};

    use super::*;

    async fn hot_writer() -> (Arc<std::sync::Mutex<MemoryLogWorld>>, MemoryLog, Box<dyn Writer>) {
        let world = MemoryLog::world(Duration::from_millis(100));
        let (cell, pool) = (CellId::new("cell").unwrap(), PoolId::new("pool").unwrap());
        let log = MemoryLog::handle(&world, [1; 32], NodeId(1), cell.clone(), pool.clone(), Arc::new(NoRoots));
        let db = logkeeper_contract::DbRef { cell, pool, db: DbId(7) };
        let born = log.create(&db, bytes::Bytes::from_static(b"root")).await.unwrap();
        match log.seal(&db, born.version, logkeeper_contract::Next::Hot { checkpoint: None }).await.unwrap() {
            Sealed::Hot { writer, .. } => (world, log, writer),
            Sealed::Settled(head) => panic!("a wake returns the writer, not {head:?}"),
        }
    }

    fn record() -> Vec<Record> { vec![Record::plain(bytes::Bytes::from_static(b"x"))] }

    /// A capability whose reseal Logkeeper refuses before it sends any fence, handing it back.
    struct RefusingReseal(Box<dyn Writer>);

    impl Writer for RefusingReseal {
        fn segment(&self) -> &SegmentRef { self.0.segment() }
        fn append<'a>(&'a self, at: Lsn, records: Vec<Record>) -> BoxFuture<'a, WriteResult<Appended>> { self.0.append(at, records) }
        fn checkpoint(&self, through: Lsn, root: Digest32, last_masking: Lsn) -> ReadResult<Checkpoint> {
            self.0.checkpoint(through, root, last_masking)
        }
        fn committed_seal(&self, through: Lsn) -> ReadResult<BatchSeal> { self.0.committed_seal(through) }
        fn needs_reseal(&self) -> bool { true }
        fn reseal(self: Box<Self>, _checkpoint: Option<Checkpoint>) -> BoxFuture<'static, Result<Box<dyn Writer>, ResealFailed>> {
            Box::pin(async move {
                Err(ResealFailed { error: WriteError::Definite(Refusal::Unreachable), writer: Some(self as Box<dyn Writer>) })
            })
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_writer_rolls_within_the_roll_lead_of_its_segments_lifetime() {
        let (_world, _log, writer) = hot_writer().await;
        let writer = SeatWriter::new(writer, Vec::new()).rolling_within(Duration::from_millis(800));
        assert!(!writer.needs_reseal(), "a fresh segment");
        tokio::time::sleep(Duration::from_millis(610)).await;
        assert!(writer.needs_reseal(), "within the 200 ms roll lead of its 800 ms lifetime");
    }

    #[tokio::test]
    async fn a_withdrawn_writer_hands_out_its_capability_once_and_then_appends_nothing() {
        let (_world, _log, writer) = hot_writer().await;
        let writer = SeatWriter::new(writer, Vec::new());
        let segment = writer.segment();
        let taken = writer.withdraw().await.expect("the capability");
        assert_eq!(taken.segment().id, segment.id);
        assert!(writer.withdraw().await.is_none(), "one capability, taken once");
        let at = Lsn(segment.genesis.base.0);
        assert_eq!(writer.append(at, record()).await, Err(WriteError::Definite(Refusal::Fenced)));
        assert!(!writer.needs_reseal(), "a withdrawn writer is resealed by whoever took its capability");
    }

    #[tokio::test]
    async fn a_roll_in_place_keeps_the_seat_writing_and_its_old_segment_joins_the_tail() {
        let (_world, log, writer) = hot_writer().await;
        let writer = SeatWriter::new(writer, Vec::new());
        let old = writer.segment();
        let first = writer.append(old.genesis.base, record()).await.expect("an append on the old segment").end;

        assert_eq!(writer.roll(old.id, None).await, Ok(first), "the roll recovers the old segment's end");
        let stand = writer.stand();
        assert_ne!(stand.segment.id, old.id, "on a fresh segment");
        assert_eq!(stand.segment.genesis.base, Lsn(first.0 + 1));
        assert_eq!(stand.tail.iter().map(|segment| segment.id).collect::<Vec<_>>(), vec![old.id]);
        assert_eq!(stand.floor(), old.genesis.base, "reads still reach the old segment");
        let Some(Head::Hot { segment, .. }) = Reads::head(&log, old.db()).await.unwrap().map(|head| head.value) else { panic!("still awake") };
        assert_eq!(segment, stand.segment.id, "the roll's CAS installed the fresh segment");

        assert_eq!(writer.roll(old.id, None).await, Ok(first), "a second roll off the same segment rolls nothing");
        assert_eq!(writer.segment().id, stand.segment.id);
        assert_eq!(writer.append(Lsn(first.0 + 1), record()).await.map(|appended| appended.end), Ok(Lsn(first.0 + 1)));
    }

    #[tokio::test]
    async fn an_expired_append_rolls_the_seat_in_place_and_lands_once_on_the_fresh_segment() {
        let (world, log, writer) = hot_writer().await;
        world.lock().unwrap().set_max_segment_records(1);
        let writer = SeatWriter::new(writer, Vec::new());
        let old = writer.segment();
        let first = writer.append(old.genesis.base, record()).await.expect("the old segment's one record").end;

        let second = Lsn(first.0 + 1);
        assert_eq!(writer.append(second, record()).await.map(|appended| appended.end), Ok(second),
            "the expired batch is sent again on the fresh segment");
        let fresh = writer.segment();
        assert_ne!(fresh.id, old.id);
        assert_eq!(fresh.genesis.base, second);
        assert_eq!(Reads::query(&log, &old).await.unwrap().commit, first, "the old segment holds nothing of the expired batch");
        assert_eq!(Reads::query(&log, &fresh).await.unwrap().commit, second, "the fresh segment holds it once");
    }

    #[tokio::test]
    async fn a_roll_refused_before_any_fence_leaves_the_seat_writing_its_old_segment() {
        let (_world, log, writer) = hot_writer().await;
        let old = writer.segment().clone();
        let writer = SeatWriter::new(Box::new(RefusingReseal(writer)), Vec::new());

        assert_eq!(writer.roll(old.id, None).await, Err(WriteError::Definite(Refusal::Unreachable)));
        let stand = writer.stand();
        assert_eq!(stand.segment.id, old.id, "the seat still writes the old segment");
        assert!(stand.tail.is_empty());
        let Some(Head::Hot { segment, .. }) = Reads::head(&log, old.db()).await.unwrap().map(|head| head.value) else { panic!("still awake") };
        assert_eq!(segment, old.id, "the head is unchanged");
        assert_eq!(writer.append(old.genesis.base, record()).await.map(|appended| appended.end), Ok(old.genesis.base),
            "the capability came back and appends on");
    }
}
