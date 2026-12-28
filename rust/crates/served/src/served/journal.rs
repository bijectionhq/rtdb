//! A reader's served log: the Logkeeper database in which a process keeps
//! what it served from unended tails, as [`ServedRecord`]s
//! ([`super::ledger`], Lean `RTDB.Log.Served.servedRun`).
//!
//! One database per reader, written by that reader alone. [`ServedLog::open`]
//! takes the database over the way any writer does: it seals a new
//! segment over whatever head it finds (fencing the segment of the process
//! that wrote before it, which recovers every append a quorum acknowledged),
//! then folds the lineage strictly below the new segment's base into a
//! private [`ServedLedger`]. Only a complete replay returns the ledger.
//! Reading after the seal, not before, is what makes the replay complete: no
//! earlier writer can append below the new base once its segment is fenced.
//!
//! [`ServedLog::append`] returns once a quorum acknowledged the records. An
//! ambiguous append consumes the seat. The caller must reopen and consult
//! the replayed ledger before deciding what remains owed. An implied
//! claim and a repeated loss raise no further incident
//! (`loss_once`). A claim whose append landed but whose position was never
//! served (the process died between the two) is kept like any other: the
//! served log is an over-approximation of what was served, never an
//! under-approximation, so a revoked served position always has its record.
//!
//! The served log is never parked or checkpointed, so its lineage is read as
//! records ([`Feed::Records`]); a feed answering from history is refused.

use std::sync::Arc;

use bytes::Bytes;
use {logkeeper_proto::{
    AppendExpectation, Birth, Feed, Head, HeadReads, Heads, Next, Cause, SealEnvelope, VerifiedAppendError, WriteFailure, Writer,
}, logkeeper_contract::{EvidenceVerifier, LogRef, Lsn, MAX_APPEND_RECORDS, Record, root_digest}};
use sha2::{Digest, Sha256};

use super::ledger::{ServedLedger, ServedRecord};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fault;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod journal_step;
#[allow(clippy::indexing_slicing, reason = "The cursor never advances beyond the page or the fenced base.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod replay;
#[cfg(verus_keep_ghost)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod laws;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rule;
use replay::{LogCursor, Replay};
pub(super) use rule::is_expired;
use rule::{Held, Room, asks_nothing, ended, is_own, is_raced, reported, room, seat_after, takes_seat, takes_writer};

/// The root reference of a served log's birth: it is born empty and never parked, so the digest names only its kind.
const SERVED_ROOT: &[u8] = b"served";

/// Most records one replay read asks for.
const REPLAY_PAGE: usize = 1024;

/// Why the served log could not be opened, replayed or appended to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ServedLogError {
    /// The head register or the keepers refused or did not answer.
    Write(WriteFailure),
    Read(Cause),
    /// A record of the served log is not a [`ServedRecord`] of this format.
    Undecodable { at: Lsn },
    /// The lineage answered from history: the served log is never parked.
    Parked { through: Lsn },
    /// No usable writer remains. Reopen and replay before appending.
    NoWriter,
}

impl std::fmt::Display for ServedLogError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ServedLogError::Write(error) => write!(formatter, "served log write: {error:?}"),
            ServedLogError::Read(refusal) => write!(formatter, "served log read: {refusal}"),
            ServedLogError::Undecodable { at } => write!(formatter, "served log record {} is not a served record", at.0),
            ServedLogError::Parked { through } => {
                write!(formatter, "served log answered from history through {}", through.0)
            }
            ServedLogError::NoWriter => formatter.write_str("served log requires a new writer and replay"),
        }
    }
}

impl std::error::Error for ServedLogError {}

/// The writer of the served log and the next position it appends at.
struct Seat {
    writer: Box<dyn Writer>,
    next: Lsn,
}

/// Bind the capability to this journal and to the exact `Open` head that
/// installed it. A later register read could observe a different generation.
fn installed_for(writer: &dyn Writer, log: &LogRef) -> bool {
    let segment = writer.segment();
    let head = writer.installed_head();
    let hot = Head::open(segment.genesis.clone());
    let held =
        Held { log: segment.log_ref(), owner: &head.owner, value: &head.value, hot: &hot, consistent: segment.consistent() };
    is_own(held, log, &log.owner, PartialEq::eq)
}

/// A passive journal. Revocations owns the turn across admission, append and fold.
/// Taking the seat before writing makes cancellation require a fresh fenced replay.
pub struct ServedLog {
    log: LogRef,
    verifier: Arc<dyn EvidenceVerifier>,
    seat: Option<Seat>,
}

impl ServedLog {
    /// Takes `log` over as the reader's served log, creating it when absent,
    /// and returns the ledger through the fenced prefix. The caller supplies
    /// the keeper trust policy independently of the writer and its replies.
    pub async fn open(
        heads: &dyn Heads, reads: &dyn HeadReads, log: LogRef, verifier: Arc<dyn EvidenceVerifier>,
    ) -> Result<(Self, ServedLedger), ServedLogError> {
        let head = match reads.head(&log).await.map_err(ServedLogError::Read)? {
            Some(head) => head,
            None => match heads.birth(&log, Birth::empty(root_digest(SERVED_ROOT))).await {
                Ok(head) => head,
                Err(error) if is_raced(error.definite()) => {
                    reads.head(&log).await.map_err(ServedLogError::Read)?.ok_or(ServedLogError::Read(Cause::Busy))?
                }
                Err(error) => return Err(ServedLogError::Write(error)),
            },
        };
        let sealed = heads
            .seal(SealEnvelope::new(&log, head.version, Next::Open { checkpoint: None, last_allowed: None }))
            .await
            .map_err(ServedLogError::Write)?;
        let (installed, writer) = sealed.into_parts();
        let writer = writer.ok_or(ServedLogError::NoWriter)?;
        if !takes_writer(installed_for(writer.as_ref(), &log), writer.installed_head(), &installed, PartialEq::eq) {
            return Err(ServedLogError::Read(Cause::Corrupted));
        }
        let base = writer.segment().genesis.base;
        let ledger = replay(reads, &log, LogCursor(base.0)).await?;
        Ok((Self { log, verifier, seat: Some(Seat { writer, next: base }) }, ledger))
    }

    fn next_cursor(next: Lsn, count: usize) -> Result<u64, ServedLogError> {
        match room(next.0, count as u64, MAX_APPEND_RECORDS as u64) {
            Room::Next(next) => Ok(next),
            Room::TooMany => Err(ServedLogError::Write(Cause::TooLarge { max: MAX_APPEND_RECORDS }.into())),
            Room::Exhausted => Err(ServedLogError::Write(Cause::Exhausted.into())),
        }
    }

    async fn settle_seat(&mut self, seat: Seat, next: u64, how: rule::Ended) {
        match seat_after(how) {
            rule::Seat::Advance => self.seat = Some(Seat { next: Lsn(next), writer: seat.writer }),
            // Self-seal is scoped to this writer's head. Taking over
            // an arbitrary newer head would skip its intervening claims.
            rule::Seat::Reseal => {
                if let Ok(writer) = seat.writer.reseal(None).await
                    && takes_seat(
                        installed_for(writer.as_ref(), &self.log), writer.segment().genesis.base.0, seat.next.0,
                    )
                {
                    self.seat = Some(Seat { next: seat.next, writer });
                }
            }
            rule::Seat::Gone => {}
        }
    }

    /// Appends `records` and returns once a quorum acknowledged them. Only a
    /// definite expiry permits retry on a successful self-seal at the same
    /// cursor. All other failures and cancellation require a fresh open.
    pub async fn append(&mut self, records: &[ServedRecord]) -> Result<(), ServedLogError> {
        if asks_nothing(records.len()) {
            return Ok(());
        }
        let seat = self.seat.take().ok_or(ServedLogError::NoWriter)?;
        let next = Self::next_cursor(seat.next, records.len())?;
        let batch: Vec<_> = records.iter().map(record).collect();
        let segment = seat.writer.segment();
        // Bind the ordered plaintext commitments before the writer sees the batch.
        let expected = AppendExpectation::for_records(segment.id, seat.next, &batch)
            .ok_or(ServedLogError::Write(Cause::Corrupted.into()))?;
        // An idle writer reads its data key again here.
        seat.writer.ready().await;
        let sent = match seat.writer.send(seat.next, batch) {
            Ok(pending) => pending.resolve_verified(segment, &expected, self.verifier.as_ref()).await,
            Err(error) => Err(VerifiedAppendError::Write(error)),
        };
        let (how, answer) = ended(sent);
        self.settle_seat(seat, next, how).await;
        answer.map_err(ServedLogError::Write)
    }
}

/// A served record as a log record: its encoding, committed by its digest.
fn record(served: &ServedRecord) -> Record {
    let bytes = Bytes::from(served.encode());
    let digest = commitment(&bytes);
    Record::new(bytes, digest)
}

fn commitment(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

/// Keep the journal on disk. A failed or cancelled walk drops its private
/// fold, including any incidents raised before the missing record.
async fn replay(reads: &dyn HeadReads, log: &LogRef, base: LogCursor) -> Result<ServedLedger, ServedLogError> {
    let mut prefix = Replay::start(base).ok_or(ServedLogError::Read(Cause::Corrupted))?;
    while let Some(from) = prefix.needed() {
        match reads.feed(log, Lsn(from.0), journal_step::rows_taken(REPLAY_PAGE, prefix.remaining())).await.map_err(ServedLogError::Read)? {
            Feed::History { through } => return Err(ServedLogError::Parked { through }),
            Feed::Records { records, .. } => prefix = fold_page(prefix, records)?,
        }
    }
    prefix.finish().ok_or(ServedLogError::Read(Cause::Corrupted))
}

fn fold_page(prefix: Replay, page: Vec<(Lsn, Record)>) -> Result<Replay, ServedLogError> {
    let taken = journal_step::rows_taken(page.len(), prefix.remaining());
    let mut rows = Vec::with_capacity(taken);
    for (at, stored) in page.iter().take(taken) {
        if commitment(&stored.bytes) != stored.plain_commit {
            return Err(ServedLogError::Read(Cause::Corrupted));
        }
        rows.push((LogCursor(at.0), stored.bytes.as_ref()));
    }
    prefix.fold_rows(&rows).map_err(|why| reported(why, ServedLogError::Read, |at| ServedLogError::Undecodable { at: Lsn(at.0) }))
}

#[cfg(test)]
mod tests {
    use {logkeeper_contract::{EvidenceVerifier, LogId, NodeId, SegmentId}, logkeeper_proto::UnknownCause};
    use logkeeper_testkit::MemoryLog;

    use crate::served::{ClaimDomain, tests::{Memory, named}};

    use super::{Arc, Bytes, HeadReads, Heads, LogRef, LogCursor, Lsn, Record, Cause, Replay, ServedLedger, ServedLog, ServedLogError, ServedRecord, WriteFailure, commitment, fold_page, record};

    const QUIET: std::time::Duration = std::time::Duration::from_millis(50);

    /// The writer key went with its process, so the next one waits as any
    /// other caller does.
    async fn silence() {
        tokio::time::sleep(QUIET * 2).await;
    }

    fn handle(world: &Arc<std::sync::Mutex<logkeeper_testkit::MemoryLogWorld>>) -> (Arc<dyn Heads>, Arc<dyn HeadReads>, LogRef) {
        let address = Memory::address(&named("c", "p").db(uuid::Uuid::from_u128(77)));
        let log = Arc::new(MemoryLog::handle(world, [1; 32], NodeId(1), address.cluster.clone(), address.owner.clone()));
        (Arc::clone(&log) as Arc<dyn Heads>, log as Arc<dyn HeadReads>, address)
    }

    #[tokio::test]
    async fn a_reopened_served_log_replays_every_record_its_predecessor_appended() {
        let world = MemoryLog::world(QUIET);
        let verifier: Arc<dyn EvidenceVerifier> = world.lock().unwrap().identities();
        let claim = ServedRecord::Claim { db: LogId(1), segment: SegmentId(5), base: Lsn(1), position: Lsn(8) };
        let revoked = ServedRecord::Revoked { db: LogId(1), segment: SegmentId(5), frontier: Lsn(5) };
        {
            let (heads, reads, db) = handle(&world);
            let (mut log, ledger) = ServedLog::open(heads.as_ref(), reads.as_ref(), db, verifier.clone()).await.unwrap();
            assert!(ledger.open_databases().is_empty());
            assert!(ledger.incidents().is_empty());
            log.append(&[claim]).await.unwrap();
            log.append(&[revoked, revoked]).await.unwrap();
        }
        silence().await;
        let (heads, reads, db) = handle(&world);
        let (mut log, ledger) = ServedLog::open(heads.as_ref(), reads.as_ref(), db, verifier.clone()).await.unwrap();
        assert_eq!(ledger.incidents().len(), 1);
        let next = ServedRecord::Claim { db: LogId(1), segment: SegmentId(6), base: Lsn(6), position: Lsn(8) };
        log.append(&[next]).await.unwrap();
        drop(log);
        silence().await;
        let (heads, reads, db) = handle(&world);
        let (_, again) = ServedLog::open(heads.as_ref(), reads.as_ref(), db, verifier).await.unwrap();
        let full = ServedLedger::replay(&[claim, revoked, revoked, next]);
        assert_eq!(again.incidents(), full.incidents());
        assert_eq!(again.above_loss(LogId(1), SegmentId(5), Lsn(8)), Some(Lsn(5)));
        assert_eq!(again.above_loss(LogId(1), SegmentId(6), Lsn(8)), None);
        assert_eq!(again.open(LogId(1)).map(|t| t.segment()).collect::<Vec<_>>(), [SegmentId(6)]);
    }

    #[test]
    fn only_a_definite_expiry_permits_reseal_and_retry() {
        use super::{VerifiedAppendError, ended, is_expired, rule::Ended};

        for (error, expected) in [
            (WriteFailure::Definite(Cause::Expired), Ended::Expired),
            (WriteFailure::Definite(Cause::Busy), Ended::Failed),
            (WriteFailure::unknown(UnknownCause::Append), Ended::Failed),
        ] {
            assert_eq!(is_expired(&error), expected == Ended::Expired);
            assert_eq!(ended::<()>(Err(VerifiedAppendError::Write(error.clone()))), (expected, Err(error)));
        }
    }

    #[tokio::test]
    async fn an_untrusted_ack_consumes_the_writer_even_when_the_batch_landed() {
        let world = MemoryLog::world(QUIET);
        let claim = ServedRecord::Claim { db: LogId(1), segment: SegmentId(5), base: Lsn(1), position: Lsn(8) };
        let (heads, reads, db) = handle(&world);
        let untrusted = Arc::new(logkeeper_testkit::TestIdentities::new());
        let (mut log, _) = ServedLog::open(heads.as_ref(), reads.as_ref(), db, untrusted).await.unwrap();
        assert_eq!(log.append(&[claim]).await, Err(ServedLogError::Write(WriteFailure::unknown(UnknownCause::Append))));
        assert_eq!(log.append(&[claim]).await, Err(ServedLogError::NoWriter));
        drop(log);
        silence().await;

        let (heads, reads, db) = handle(&world);
        let verifier = world.lock().unwrap().identities();
        let (_, ledger) = ServedLog::open(heads.as_ref(), reads.as_ref(), db, verifier).await.unwrap();
        assert_eq!(ledger.open(LogId(1)).next().unwrap().claim().unwrap().position, Lsn(8));
    }

    #[test]
    fn replay_counts_journal_rows_independently_of_the_claimed_position() {
        let row = ServedRecord::Claim { db: LogId(7), segment: SegmentId(9), base: Lsn(81), position: Lsn(93) }.encode();
        let start = || Replay::start(LogCursor(2)).unwrap();
        assert!(start().fold_rows(&[(LogCursor(93), &row)]).is_err());
        let ledger = start().fold_rows(&[(LogCursor(1), &row)]).unwrap().finish().unwrap();
        assert_eq!(ledger.open(LogId(7)).next().unwrap().claim().unwrap().position, Lsn(93));
    }

    #[test]
    fn page_cuts_preserve_independent_incident_order() {
        let claim = |db| ServedRecord::Claim { db, segment: SegmentId(5), base: Lsn(1), position: Lsn(8) };
        let loss = |db| ServedRecord::Revoked { db, segment: SegmentId(5), frontier: Lsn(5) };
        for (first, second) in [(LogId(1), LogId(2)), (LogId(2), LogId(1))] {
            let rows = [claim(LogId(1)), claim(LogId(2)), loss(first), loss(second), loss(first)];
            let full = ServedLedger::replay(&rows);
            for cut in 1..rows.len() {
                let mut prefix = Replay::start(LogCursor(6)).unwrap();
                for part in [&rows[..cut], &rows[cut..]] {
                    let from = prefix.needed().unwrap();
                    let page = part.iter().enumerate().map(|(i, r)| (Lsn(from.0 + i as u64), record(r))).collect();
                    prefix = fold_page(prefix, page).unwrap();
                }
                assert_eq!(prefix.needed(), None);
                let ledger = prefix.finish().unwrap();
                assert_eq!(ledger.incidents(), full.incidents());
                assert_eq!(ledger.incidents().iter().map(|i| i.db).collect::<Vec<_>>(), [first, second]);
                assert!(ledger.open_databases().is_empty());
            }
        }
    }

    #[test]
    fn replay_cannot_skip_a_loss_or_absorb_a_later_generation() {
        let claim = ServedRecord::Claim { db: LogId(1), segment: SegmentId(5), base: Lsn(1), position: Lsn(8) };
        let loss = ServedRecord::Revoked { db: LogId(1), segment: SegmentId(5), frontier: Lsn(5) };
        for wrong in [1, 3] {
            let private = Replay::start(LogCursor(3)).unwrap();
            let page = vec![(Lsn(1), record(&claim)), (Lsn(wrong), record(&loss))];
            assert!(matches!(fold_page(private, page), Err(ServedLogError::Read(Cause::Corrupted))));
        }
        assert!(Replay::start(LogCursor(0)).is_none());
        let start = || Replay::start(LogCursor(2)).unwrap();
        assert!(start().finish().is_none());
        assert!(matches!(fold_page(start(), vec![]), Err(ServedLogError::Read(Cause::Busy))));
        let mut wrong = record(&claim);
        wrong.plain_commit = commitment(&loss.encode());
        assert!(matches!(fold_page(start(), vec![(Lsn(1), wrong)]), Err(ServedLogError::Read(Cause::Corrupted))));
        let malformed = vec![(Lsn(1), Record::new(Bytes::new(), commitment(&[])))];
        assert!(matches!(fold_page(start(), malformed), Err(ServedLogError::Undecodable { at: Lsn(1) })));
        let page = vec![(Lsn(1), record(&claim)), (Lsn(2), Record::new(Bytes::new(), [0; 32]))];
        let ledger = fold_page(start(), page).unwrap().finish().unwrap();
        assert_eq!(ledger.open_databases(), [LogId(1)]);
        assert!(ledger.incidents().is_empty());
    }
}
