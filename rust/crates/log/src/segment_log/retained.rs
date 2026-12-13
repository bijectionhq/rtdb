use futures::StreamExt;
use logkeeper_contract::Lsn;
use rtdb_value::error::Result;
use sha2::{Digest, Sha256};

use super::{ExtensionKind, SegmentLog, SegmentLogError, ScanError, segment_log_error, log_regressed};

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
    /// Reads the retained prefix through the selected end before the caller chooses a root.
    /// A trim that overtakes the read restarts it from the new floor.
    pub async fn read_retained<T>(&self, end: Lsn, decode: impl Fn(Lsn, &[u8]) -> Result<T>) -> Result<(Lsn, Vec<Retained<T>>)> {
        let (floor, decoded, through) = self.read_retained_prefix(end, decode).await?;
        match through {
            RetainedEnd::Complete => Ok((floor, decoded)),
            RetainedEnd::Extension { at, kind } => Err(segment_log_error(SegmentLogError::Extension { at, kind })),
        }
    }

    pub async fn read_retained_prefix<T>(
        &self, end: Lsn, decode: impl Fn(Lsn, &[u8]) -> Result<T>,
    ) -> Result<(Lsn, Vec<Retained<T>>, RetainedEnd)> {
        let mut from = Lsn(1);
        'restart: loop {
            let mut records = self.records(from..=end);
            let mut decoded = Vec::new();
            while let Some(record) = records.next().await {
                let (lsn, bytes) = match record {
                    Ok(record) => record,
                    Err(ScanError::Trimmed { floor }) if floor > from => {
                        from = floor;
                        continue 'restart;
                    }
                    Err(ScanError::Trimmed { floor }) => return Err(segment_log_error(SegmentLogError::Trimmed { base: floor })),
                    Err(ScanError::Gap) => return Err(segment_log_error(SegmentLogError::Unavailable)),
                    Err(ScanError::Regressed) => return Err(log_regressed("the retained history moved backwards during recovery")),
                    Err(ScanError::Read(SegmentLogError::Extension { at, kind })) => return Ok((from, decoded, RetainedEnd::Extension { at, kind })),
                    Err(ScanError::Read(error)) => return Err(segment_log_error(error)),
                };
                let entry = match decode(lsn, &bytes) {
                    Ok(entry) => entry,
                    Err(error) => match ExtensionKind::from_anomaly(&error) {
                        Some(kind) => return Ok((from, decoded, RetainedEnd::Extension { at: lsn, kind })),
                        None => return Err(error),
                    },
                };
                decoded.push(Retained { at: lsn, entry, digest: Sha256::digest(&bytes).into() });
            }
            return Ok((from, decoded, RetainedEnd::Complete));
        }
    }
}
