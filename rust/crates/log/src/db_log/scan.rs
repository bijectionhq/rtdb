use logkeeper_contract::Lsn;
use rtdb_types::Result;

use super::{DbLog, db_log_error};

/// The coverage of a bounded log scan.
pub enum Scan {
    Complete,
    Gap,
    Match(Lsn),
}

impl DbLog {
    /// Finds the first matching frame in the retained range.
    /// A page gap or an already dropped frame makes the scan incomplete.
    pub async fn scan(&self, after: u64, floor: Lsn, head: Lsn, matches: impl Fn(Lsn, &[u8]) -> Result<bool>) -> Result<Scan> {
        let mut at = Lsn(after.saturating_add(1));
        if at > head { return Ok(Scan::Complete); }
        if at < floor { return Ok(Scan::Gap); }
        while at <= head {
            let page = self.read(at).await.map_err(db_log_error)?;
            let before = at;
            for (lsn, bytes) in page.records {
                if lsn < at { continue; }
                if lsn > head { break; }
                if lsn != at { return Ok(Scan::Gap); }
                if matches(lsn, &bytes)? { return Ok(Scan::Match(lsn)); }
                at = Lsn(lsn.0.saturating_add(1));
            }
            if at == before { return Ok(Scan::Gap); }
        }
        Ok(Scan::Complete)
    }
}
