use futures::StreamExt;
use logkeeper_contract::Lsn;
use rtdb_value::error::Result;
use sha2::{Digest, Sha256};

use super::{ExtensionKind, SegmentLog, SegmentLogError, ScanError, replay_order, segment_log_error, log_regressed};
use replay_order::{Continuation, Pass, Span};

/// A decoded frame and the digest of the bytes it came from.
pub struct Retained<T> {
    pub at: Lsn,
    pub entry: T,
    pub digest: [u8; 32],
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
        let mut floor = Lsn(1);
        let mut pass = Pass::Target(target.0);
        'restart: loop {
            let newest = self.seat().map(|seat| seat.stand().segment.genesis.base.0);
            let mut decoded: Vec<Retained<T>> = Vec::new();
            loop {
                // Only an accepted frame advances the cursor. A trim discards this
                // entire attempt, including the cursor, but keeps the promised cut.
                let before = decoded.last().map_or(floor.0 - 1, |last| last.at.0);
                let Some(from) = replay_order::following(before) else {
                    return Err(segment_log_error(SegmentLogError::Unavailable));
                };
                let mut records = match replay_order::retained_span(pass, from, newest) {
                    Span::Probe => self.probe_for_replay(Lsn(from)),
                    Span::Through(n) => self.records_for_replay(Lsn(from)..=Lsn(n)),
                };
                while let Some(record) = records.next().await {
                    let (lsn, bytes) = match record {
                        Ok(record) => record,
                        Err(ScanError::Trimmed { floor: trimmed }) => {
                            let last = decoded.last().map_or(before, |last| last.at.0);
                            let Some(required) = replay_order::retained_retry(
                                pass, last, target.0, trimmed.0, records.head().map(|seen| seen.0),
                            ) else {
                                return Err(segment_log_error(SegmentLogError::Trimmed { base: trimmed }));
                            };
                            pass = Pass::Target(required);
                            floor = trimmed;
                            continue 'restart;
                        }
                        Err(ScanError::Gap) => return Err(segment_log_error(SegmentLogError::Unavailable)),
                        Err(ScanError::Regressed) => return Err(log_regressed("the retained history moved backwards during recovery")),
                        Err(ScanError::Read(SegmentLogError::Extension { at, kind })) => return Ok((floor, decoded, RetainedEnd::Extension { at, kind })),
                        Err(ScanError::Read(error)) => return Err(segment_log_error(error)),
                    };
                    let entry = match decode(lsn, &bytes) {
                        Ok(entry) => entry,
                        Err(error) => match ExtensionKind::from_anomaly(&error) {
                            Some(kind) => return Ok((floor, decoded, RetainedEnd::Extension { at: lsn, kind })),
                            None => return Err(error),
                        },
                    };
                    decoded.push(Retained { at: lsn, entry, digest: Sha256::digest(&bytes).into() });
                }
                let end = decoded.last().map_or(before, |last| last.at.0);
                pass = match replay_order::retained_next(pass, from, end, records.head().map(|seen| seen.0), newest) {
                    Continuation::Gap => return Err(segment_log_error(SegmentLogError::Unavailable)),
                    Continuation::Complete => return Ok((floor, decoded, RetainedEnd::Complete)),
                    Continuation::Next(next) => next,
                };
            }
        }
    }
}
