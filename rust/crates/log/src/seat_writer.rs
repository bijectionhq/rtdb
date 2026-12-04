//! The capability to write one database's segment, as its seat holds it.

use std::time::Duration;

use logkeeper_contract::{
    Appended, BatchSeal, Checkpoint, D_SEG, Digest32, Lsn, ReadResult, Record, Refusal, SegmentRef, WriteError,
    WriteResult, Writer,
};
use tokio::{sync::RwLock, time::Instant};

use crate::roll_lead;

/// The one `Box<dyn Writer>` a seal returned for a database's segment, held for the seat's appender and flusher.
///
/// The pipeline appends with the database unlocked while the flusher checkpoints under its lock, so both reach the
/// capability here; only [`SeatWriter::withdraw`] takes it out, once, waiting for every call in flight. After that every
/// call refuses `Fenced`, as Logkeeper's own handle does once fenced: nothing was sent.
pub struct SeatWriter {
    segment: SegmentRef,
    held: RwLock<Option<Box<dyn Writer>>>,
    installed: Instant,
    lifetime: Duration,
}

impl SeatWriter {
    pub fn new(writer: Box<dyn Writer>) -> Self {
        Self::holding(writer.segment().clone(), Some(writer))
    }

    /// The seat of a reader of `segment`, which holds no capability: every write refuses `Fenced`, with nothing sent.
    pub fn reading(segment: SegmentRef) -> Self {
        Self::holding(segment, None)
    }

    fn holding(segment: SegmentRef, writer: Option<Box<dyn Writer>>) -> Self {
        Self { segment, held: RwLock::new(writer), installed: tokio::time::Instant::now(), lifetime: D_SEG }
    }

    /// A writer whose client rolls segments after `lifetime` rather than `D_SEG`.
    pub fn rolling_within(self, lifetime: Duration) -> Self { Self { lifetime, ..self } }

    pub fn segment(&self) -> &SegmentRef { &self.segment }

    pub async fn append(&self, at: Lsn, records: Vec<Record>) -> WriteResult<Appended> {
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

    /// Whether the writer must self-seal: Logkeeper says so (a member fenced, expired or degraded the segment, or its
    /// lifetime or record count is reached), or the segment is within [`roll_lead`] of its lifetime. A writer being
    /// withdrawn, or withdrawn, needs no reseal here.
    pub fn needs_reseal(&self) -> bool {
        let Ok(held) = self.held.try_read() else { return false };
        held.as_ref().is_some_and(|writer| {
            writer.needs_reseal() || self.installed.elapsed() + roll_lead(self.lifetime) >= self.lifetime
        })
    }

    /// Takes the capability out for a reseal, once every call in flight has returned. `None` once withdrawn.
    pub async fn withdraw(&self) -> Option<Box<dyn Writer>> {
        self.held.write().await.take()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use logkeeper_contract::{CellId, DbId, Heads, NoRoots, NodeId, PoolId, Sealed};
    use logkeeper_testkit::MemoryLog;

    use super::*;

    async fn hot_writer() -> Box<dyn Writer> {
        let world = MemoryLog::world(Duration::from_millis(100));
        let (cell, pool) = (CellId::new("cell").unwrap(), PoolId::new("pool").unwrap());
        let log = MemoryLog::handle(&world, [1; 32], NodeId(1), cell.clone(), pool.clone(), Arc::new(NoRoots));
        let db = logkeeper_contract::DbRef { cell, pool, db: DbId(7) };
        let born = log.create(&db, bytes::Bytes::from_static(b"root")).await.unwrap();
        match log.seal(&db, born.version, logkeeper_contract::Next::Hot { checkpoint: None }).await.unwrap() {
            Sealed::Hot { writer, .. } => writer,
            Sealed::Settled(head) => panic!("a wake returns the writer, not {head:?}"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_writer_rolls_within_the_roll_lead_of_its_segments_lifetime() {
        let writer = SeatWriter::new(hot_writer().await).rolling_within(Duration::from_millis(800));
        assert!(!writer.needs_reseal(), "a fresh segment");
        tokio::time::sleep(Duration::from_millis(610)).await;
        assert!(writer.needs_reseal(), "within the 200 ms roll lead of its 800 ms lifetime");
    }

    #[tokio::test]
    async fn a_withdrawn_writer_hands_out_its_capability_once_and_then_appends_nothing() {
        let writer = SeatWriter::new(hot_writer().await);
        let segment = writer.segment().clone();
        let taken = writer.withdraw().await.expect("the capability");
        assert_eq!(taken.segment().id, segment.id);
        assert!(writer.withdraw().await.is_none(), "one capability, taken once");
        let at = Lsn(segment.genesis.base.0);
        assert_eq!(writer.append(at, vec![Record::plain(bytes::Bytes::from_static(b"x"))]).await,
            Err(WriteError::Definite(Refusal::Fenced)));
        assert!(!writer.needs_reseal(), "a withdrawn writer is resealed by whoever took its capability");
    }
}
