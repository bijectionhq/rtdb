use futures::StreamExt;
use logkeeper_contract::Lsn;
use rtdb_value::error::Result;
use sha2::{Digest, Sha256};

use super::{ConsumedTo, ExtensionKind, SegmentLog, SegmentLogError, ScanError, replay_order, segment_log_error, log_regressed};
use reading::{Reading, Settled};
use replay_order::Span;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reading;

/// A decoded frame and the digest of the bytes it came from.
pub struct Retained<T> {
    pub at: Lsn,
    pub entry: T,
    pub digest: [u8; 32],
    /// The signed packet the frame ends, if it ends one.
    pub consumed: Option<ConsumedTo>,
}

/// A retained scan stops at an extension before releasing any of that frame's payload.
pub enum RetainedEnd {
    Complete,
    Extension { at: Lsn, kind: ExtensionKind },
}

impl SegmentLog {
    /// The retained log from its floor, for a read at `target`: every frame through `target`, then the frames up to the
    /// head the read evidenced across every subsequent segment in the stand, so a checkpoint whose publication lies
    /// after `target` (including in a later segment) is still found (a checkpoint at `p` serves every read at or after
    /// `p`, `Logkeeper.Fold.Fold.clean_reads`). A trim restarts the read at the new floor exactly when
    /// the trim passes the next unread position and the new floor still serves `target`.
    pub async fn read_retained_prefix<T>(
        &self, target: Lsn, decode: impl Fn(Lsn, &[u8]) -> Result<T>,
    ) -> Result<(Lsn, Vec<Retained<T>>, RetainedEnd)> {
        let gap = || segment_log_error(SegmentLogError::Unavailable);
        let mut reading = Reading::of(target.0);
        'restart: loop {
            let newest = self.seat().map(|seat| seat.stand().segment.genesis.base.0);
            loop {
                // Only an accepted frame advances the read. A trim discards this
                // entire attempt, but keeps the promised cut.
                let from = Lsn(reading.from());
                let mut records = match reading.span(newest) {
                    Span::Probe => self.probe_for_replay(from),
                    Span::Through(n) => self.records_for_replay(from..=Lsn(n)),
                };
                while let Some(record) = records.next().await {
                    match read_frame(reading, record, &records, &decode)? {
                        Frame::Restart(next) => {
                            reading = next;
                            continue 'restart;
                        }
                        Frame::Taken(next) => reading = next,
                        Frame::Stopped(prefix) => return Ok(prefix),
                    }
                }
                reading = match reading.settle(records.head().map(|seen| seen.0), newest) {
                    Settled::Gap => return Err(gap()),
                    Settled::Complete(floor, decoded) => return Ok((Lsn(floor), decoded, RetainedEnd::Complete)),
                    Settled::More(next) => next,
                };
            }
        }
    }
}

type Prefix<T> = (Lsn, Vec<Retained<T>>, RetainedEnd);

enum Frame<T> {
    Restart(Reading<Retained<T>>),
    Taken(Reading<Retained<T>>),
    Stopped(Prefix<T>),
}

fn read_frame<T>(
    reading: Reading<Retained<T>>, record: std::result::Result<(Lsn, bytes::Bytes), ScanError>,
    records: &super::scan::Records<'_>, decode: &impl Fn(Lsn, &[u8]) -> Result<T>,
) -> Result<Frame<T>> {
    let gap = || segment_log_error(SegmentLogError::Unavailable);
    let (lsn, bytes) = match record {
        Ok(record) => record,
        Err(ScanError::Trimmed { floor: trimmed }) => {
            let Some(next) = reading.trimmed(trimmed.0, records.head().map(|seen| seen.0)) else {
                return Err(segment_log_error(SegmentLogError::Trimmed { base: trimmed }));
            };
            return Ok(Frame::Restart(next));
        }
        Err(ScanError::Gap) => return Err(gap()),
        Err(ScanError::Regressed) => return Err(log_regressed("the retained history moved backwards during recovery")),
        Err(ScanError::Read(SegmentLogError::Extension { at, kind })) => {
            let (floor, decoded) = reading.stopped(at.0).ok_or_else(gap)?;
            return Ok(Frame::Stopped((Lsn(floor), decoded, RetainedEnd::Extension { at, kind })));
        }
        Err(ScanError::Read(error)) => return Err(segment_log_error(error)),
    };
    decode_frame(reading, lsn, bytes, records.consumed(), decode)
}

fn decode_frame<T>(
    mut reading: Reading<Retained<T>>, lsn: Lsn, bytes: bytes::Bytes, consumed: Option<ConsumedTo>,
    decode: &impl Fn(Lsn, &[u8]) -> Result<T>,
) -> Result<Frame<T>> {
    let gap = || segment_log_error(SegmentLogError::Unavailable);
    let entry = match decode(lsn, &bytes) {
        Ok(entry) => entry,
        Err(error) => match ExtensionKind::from_anomaly(&error) {
            Some(kind) => {
                let (floor, decoded) = reading.stopped(lsn.0).ok_or_else(gap)?;
                return Ok(Frame::Stopped((Lsn(floor), decoded, RetainedEnd::Extension { at: lsn, kind })));
            }
            None => return Err(error),
        },
    };
    let frame = Retained { at: lsn, entry, digest: Sha256::digest(&bytes).into(), consumed };
    reading = reading.take(lsn.0, frame).ok_or_else(gap)?;
    Ok(Frame::Taken(reading))
}
