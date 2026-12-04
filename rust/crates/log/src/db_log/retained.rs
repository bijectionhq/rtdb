use logkeeper_contract::Lsn;
use rtdb_types::{Anomaly, Result};
use sha2::{Digest, Sha256};

use super::{DbLog, DbLogError, db_log_error, next, replay_order};

/// A decoded frame and the digest of the bytes it came from.
pub struct Retained<T> {
    pub at: Lsn,
    pub entry: T,
    pub digest: [u8; 32],
}

impl DbLog {
    /// Reads the retained prefix through the selected end before the caller chooses a root.
    /// A trim that overtakes the read restarts it from the new floor.
    pub async fn read_retained<T>(&self, end: Lsn, decode: impl Fn(Lsn, &[u8]) -> Result<T>) -> Result<(Lsn, Vec<Retained<T>>)> {
        let mut from = Lsn(1);
        let mut floor = None;
        let mut decoded: Vec<Retained<T>> = Vec::new();
        while decoded.last().map_or(from <= end, |last| last.at < end) {
            let page = match self.read(from).await {
                Ok(page) => page,
                Err(DbLogError::Trimmed { base: trimmed }) if decoded.is_empty() => {
                    from = trimmed;
                    continue;
                }
                // A trim during the read moved the floor past records already decoded.
                Err(DbLogError::Trimmed { .. }) => return Box::pin(self.read_retained(end, decode)).await,
                Err(error) => return Err(db_log_error(error)),
            };
            if page.floor == Lsn(0) || page.head < Lsn(page.floor.0 - 1) {
                return Err(invalid_page("The log page has invalid bounds"));
            }
            floor.get_or_insert(page.floor);
            if page.records.is_empty() {
                if page.head < end {
                    return Err(db_log_error(DbLogError::Unavailable));
                }
                break;
            }
            for (lsn, bytes) in page.records.into_iter().take_while(|(lsn, _)| *lsn <= end) {
                let expected = decoded.last().map_or(Some(page.floor.max(from).0), |last| replay_order::following(last.at.0));
                if expected != Some(lsn.0) {
                    return Err(invalid_page("The log page does not supply the next record"));
                }
                let entry = decode(lsn, &bytes)?;
                decoded.push(Retained { at: lsn, entry, digest: Sha256::digest(&bytes).into() });
            }
            from = match decoded.last() {
                Some(last) => next(last.at)?,
                None => break,
            };
        }
        Ok((floor.unwrap_or(from), decoded))
    }
}

fn invalid_page(message: &str) -> Anomaly {
    Anomaly::fault("rtdb/multi-replay", message)
}
