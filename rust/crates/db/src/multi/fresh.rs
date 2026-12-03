//! Fresh reads on the head register (IDEAL §2.3, SPEC r4 §4.1).
//!
//! A reader queries the head's segment and answers at its `target` once local state covers it and it is committed.
//! A fenced segment sends the reader back to the head, never to a cached `Cold` one: nothing tells a reader holding a
//! cached `Cold` head that the database woke.

use std::{sync::Arc, time::Duration};

use rtdb_stream_journal::{
    Lsn,
    log::{DbId, Head, Log, SegmentId},
};
use rtdb_types::{Anomaly, AnomalyCategory, Result};

use super::{MultiDatabase, QuorumHead, seat::log_anomaly};

/// How often a reader re-reads the head after finding its segment fenced before it refuses.
const HEAD_ATTEMPTS: usize = 4;
/// How many times a reader re-queries a target that is accepted but not yet committed: the writer's next append or
/// beacon commits it within about a millisecond.
const COMMIT_ATTEMPTS: usize = 64;
const COMMIT_WAIT: Duration = Duration::from_millis(1);

/// Where a fresh read answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FreshCut {
    /// The database is awake: answer at `target`, applying only records at or below it.
    Hot { target: Lsn, last_masking: Lsn },
    /// The database is parked: its root at `through` is its state.
    Cold { through: Lsn },
}

impl FreshCut {
    pub fn position(self) -> Lsn {
        match self {
            Self::Hot { target, .. } => target,
            Self::Cold { through } => through,
        }
    }
}

/// Passive: one database's head register and the segment it last named, shared by its readers.
#[derive(Clone)]
pub struct FreshProbe {
    log: Arc<dyn Log>,
    db: DbId,
    segment: Arc<std::sync::Mutex<Option<SegmentId>>>,
}

impl FreshProbe {
    pub fn new(log: Arc<dyn Log>, db: DbId) -> Self {
        Self { log, db, segment: Arc::default() }
    }

    /// The cut a fresh read answers at now. A cached `Hot` segment is queried directly; a fenced one, or none, reads
    /// the head again.
    pub async fn cut(&self) -> Result<FreshCut> {
        for _ in 0..HEAD_ATTEMPTS {
            let cached = *self.segment.lock().unwrap_or_else(|e| e.into_inner());
            let segment = match cached {
                Some(segment) => segment,
                None => match self.log.head(self.db).await.map_err(log_anomaly)?.head {
                    Head::Hot { segment, .. } => {
                        *self.segment.lock().unwrap_or_else(|e| e.into_inner()) = Some(segment);
                        segment
                    }
                    Head::Cold { through, .. } => return Ok(FreshCut::Cold { through }),
                    Head::End { .. } => return Err(Anomaly::gone("The database has ended")),
                },
            };
            if let Some(cut) = self.committed(segment).await? {
                return Ok(cut);
            }
            *self.segment.lock().unwrap_or_else(|e| e.into_inner()) = None;
        }
        Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/head-moving", "The database's head kept moving"))
    }

    /// The segment's target once it is committed, or `None` once the segment is fenced.
    async fn committed(&self, segment: SegmentId) -> Result<Option<FreshCut>> {
        let first = self.log.query(segment).await.map_err(log_anomaly)?;
        let mut query = first;
        for _ in 0..COMMIT_ATTEMPTS {
            if query.fenced {
                return Ok(None);
            }
            // Answer at the first target, not a later one: the read began before any write it did not see.
            if query.commit >= first.target {
                return Ok(Some(FreshCut::Hot { target: first.target, last_masking: first.last_masking }));
            }
            tokio::time::sleep(COMMIT_WAIT).await;
            query = self.log.query(segment).await.map_err(log_anomaly)?;
        }
        Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/fresh-uncommitted",
            "The segment's accepted records did not commit; its writer may be gone"))
    }

    /// The head an exact-cut mirror is checked against: the cut, with the last masking position at or below it.
    pub async fn quorum_head(&self) -> Result<QuorumHead> {
        Ok(match self.cut().await? {
            FreshCut::Hot { target, last_masking } => QuorumHead { head: target.0, last_masking: last_masking.0 },
            // A cached `Cold` image is never trusted, so a parked head agrees with nothing below it.
            FreshCut::Cold { through } => QuorumHead { head: through.0, last_masking: through.0 },
        })
    }
}

impl MultiDatabase {
    /// Has this residence's fresh reads, and its exact mirror's probe, ask `probe` rather than the journal's tenure view.
    pub fn read_fresh(&mut self, probe: FreshProbe) {
        self.fresh = Some(probe);
    }

    /// Makes this residence's state cover every commit up to now, or refuses: what a linearizable read and a lookup
    /// that must see every commit wait on. It never guesses; a query that cannot be answered refuses.
    ///
    /// - **A reader** with a probe asks the head's segment ([`MultiDatabase::confirm_fresh`]).
    /// - **A writer on the head register** pays one query on its own segment: a fenced segment withdraws it, and its
    ///   applied state must reach a committed target.
    /// - **A writer under a keepers claim**, the path the test cells still drive, must still hold its tenure at a head
    ///   equal to its acknowledged prefix; a reader without a probe catches up to the keepers head.
    pub(super) async fn confirm_fresh_read(&mut self) -> Result<Lsn> {
        if self.writer.is_none() && let Some(probe) = self.fresh.clone() {
            return self.confirm_fresh(&probe).await;
        }
        if let Some(seat) = self.stream.seat().cloned() {
            let query = seat.log.query(seat.segment).await.map_err(log_anomaly)?;
            if query.fenced {
                self.tenure = None;
                self.withdraw_writer();
                return Err(super::no_writer());
            }
            if !query.answers_at(self.state().head) {
                return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/fresh-uncommitted",
                    "The writer's own segment has not committed what it accepted"));
            }
            return Ok(query.target);
        }
        let head = self.stream.head_lin().await.map_err(super::journal_error)?;
        if head.ended {
            self.tenure = None;
            self.withdraw_writer();
            return Err(Anomaly::gone("The database journal has ended"));
        }
        if let Some(writer) = self.writer.as_ref().filter(|writer| !writer.recovering) {
            let (tenure, acknowledged) = (writer.tenure, writer.acknowledged);
            if !head.holds(tenure.epoch) {
                self.tenure = None;
                self.withdraw_writer();
                return Err(super::no_writer());
            }
            if head.head != acknowledged {
                return Err(super::no_writer());
            }
            return Ok(head.head);
        }
        self.catch_up(head.head).await?;
        Ok(head.head)
    }

    /// A reader's fresh read: the cut the head's segment answers at, with local state caught up to it.
    pub(super) async fn confirm_fresh(&mut self, probe: &FreshProbe) -> Result<Lsn> {
        let cut = probe.cut().await?;
        match cut {
            FreshCut::Hot { target, .. } => self.catch_up(target).await?,
            FreshCut::Cold { through } if self.committed.as_ref().is_some_and(|state| state.head == through) => {}
            FreshCut::Cold { .. } => return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/parked",
                "The database is parked at a root this residence has not opened")),
        }
        Ok(cut.position())
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use rtdb_stream_journal::log::{HeadVersion, Next, Record, WriterKey, memory::MemoryLog};

    use super::*;

    const KEY: WriterKey = WriterKey([1; 32]);

    fn db() -> DbId { DbId(uuid::Uuid::from_u128(9)) }

    async fn awake(log: &MemoryLog) -> (SegmentId, HeadVersion) {
        let handle = log.as_writer(KEY);
        let born = handle.create(db(), Bytes::from_static(b"empty")).await.unwrap();
        let won = handle.seal(db(), born.version, Next::Hot { writer: KEY }).await.unwrap();
        let Head::Hot { segment, .. } = won.head else { panic!("a wake installs a Hot head") };
        (segment, won.version)
    }

    #[tokio::test]
    async fn a_fresh_read_answers_at_the_committed_target_with_its_last_masking_position() {
        let log = MemoryLog::default();
        let (segment, _) = awake(&log).await;
        let handle = log.as_writer(KEY);
        handle.append(segment, Lsn(1), vec![Record::plain(Bytes::from_static(b"a")), Record::masking(Bytes::from_static(b"b"))])
            .await.unwrap();
        let probe = FreshProbe::new(Arc::new(handle), db());
        assert_eq!(probe.cut().await.unwrap(), FreshCut::Hot { target: Lsn(2), last_masking: Lsn(2) });
    }

    #[tokio::test]
    async fn a_target_accepted_by_one_keeper_only_is_never_answered() {
        let log = MemoryLog::default();
        let (segment, _) = awake(&log).await;
        log.accept_on_minority(segment, Record::plain(Bytes::from_static(b"timed out")));
        let probe = FreshProbe::new(Arc::new(log.as_writer(KEY)), db());
        assert_eq!(probe.cut().await.unwrap_err().code, "rtdb/fresh-uncommitted");
    }

    #[tokio::test]
    async fn a_fenced_segment_sends_the_reader_back_to_the_head() {
        let log = MemoryLog::default();
        let (_, version) = awake(&log).await;
        let handle = log.as_writer(KEY);
        let probe = FreshProbe::new(Arc::new(handle.clone()), db());
        assert!(matches!(probe.cut().await.unwrap(), FreshCut::Hot { .. }), "the probe caches the Hot segment");
        handle.seal(db(), version, Next::Cold { root: Bytes::from_static(b"root"), through: Lsn(0) }).await.unwrap();
        assert_eq!(probe.cut().await.unwrap(), FreshCut::Cold { through: Lsn(0) });
    }
}
