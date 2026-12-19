use futures::StreamExt;
use logkeeper_contract::Lsn;
use rtdb_value::error::Result;
use sha2::{Digest, Sha256};

use super::{ExtensionKind, SegmentLog, SegmentLogError, ScanError, replay_order, segment_log_error, log_regressed};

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
    /// `replay_order::after_trim` serves `target` from it.
    pub async fn read_retained_prefix<T>(
        &self, target: Lsn, decode: impl Fn(Lsn, &[u8]) -> Result<T>,
    ) -> Result<(Lsn, Vec<Retained<T>>, RetainedEnd)> {
        let mut floor = Lsn(1);
        'restart: loop {
            let newest_base = self.seat().map(|seat| seat.stand().segment.genesis.base);
            let mut decoded = Vec::new();
            let mut range = floor..=target;
            let mut pass = Pass::Target;
            loop {
                let mut records = self.records_for_replay(range.clone());
                while let Some(record) = records.next().await {
                    let (lsn, bytes) = match record {
                        Ok(record) => record,
                        Err(ScanError::Trimmed { floor: trimmed }) => match replay_order::after_trim(floor.0, None, target.0, trimmed.0) {
                            replay_order::TrimProgress::Restart => {
                                floor = trimmed;
                                continue 'restart;
                            }
                            _ => return Err(segment_log_error(SegmentLogError::Trimmed { base: trimmed })),
                        },
                        // The head a later quorum reports can be lower (Logkeeper K7): past the target, the scan ends there.
                        Err(ScanError::Gap) if pass != Pass::Target => return Ok((floor, decoded, RetainedEnd::Complete)),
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
                // Past the target, read on to the head a page evidenced, and when a sealed segment ends before a
                // newer segment in the stand, probe the next segment so its head is read too. A target pass that read
                // nothing (a target at `floor - 1`) first probes the next position for head evidence.
                let end = *range.end().max(&target);
                let Some(next) = end.0.checked_add(1).map(Lsn) else { return Ok((floor, decoded, RetainedEnd::Complete)) };
                (range, pass) = match (pass, records.head()) {
                    (Pass::Target | Pass::Probe, Some(head)) if head > end => (next..=head, Pass::Head),
                    (Pass::Target, None) => (next..=next, Pass::Probe),
                    _ if newest_base.is_some_and(|base| next <= base) => (next..=next, Pass::Probe),
                    _ => return Ok((floor, decoded, RetainedEnd::Complete)),
                };
            }
        }
    }
}

/// The passes of a retained read: through its target, a one-position probe for head evidence, and on to that head.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Pass {
    Target,
    Probe,
    Head,
}
