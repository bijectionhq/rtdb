//! The record that waits for its evidence, over RTDB's [`Timestamp`] (`Logkeeper.Settlement`).
//!
//! A record claiming that something happened (a purge receipt, a settled disposal) is written only once every line
//! of its evidence is proved, and is dated by the latest proof, never earlier (`Settlement.Writer.inv_run`,
//! `Spec.stamp_upper`, `Spec.stamp_attained`); write-once is derived (`Writer.record_stable`).

use rtdb_value::timestamp::Timestamp;

/// A missing proof leaves the whole record waiting.
pub fn join_line(line: Option<Timestamp>, rest: Option<Timestamp>) -> Option<Timestamp> {
    Some(line?.max(rest?))
}

/// Only an empty record has a default date. A nonempty record can predate the epoch.
pub fn record_at(lines: impl IntoIterator<Item = Option<Timestamp>>) -> Option<Timestamp> {
    let mut lines = lines.into_iter();
    let first = lines.next().unwrap_or(Some(Timestamp(0)))?;
    lines.try_fold(first, |latest, line| join_line(Some(latest), line))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_record_waits_for_every_line_and_is_dated_by_the_latest_proof() {
        assert_eq!(record_at([]), Some(Timestamp(0)));
        assert_eq!(record_at([Some(Timestamp(-8)), Some(Timestamp(-5))]), Some(Timestamp(-5)));
        assert_eq!(record_at([Some(Timestamp(5)), None, Some(Timestamp(9))]), None);
        assert_eq!(record_at([Some(Timestamp(5)), Some(Timestamp(9)), Some(Timestamp(7))]), Some(Timestamp(9)));
        assert_eq!(join_line(Some(Timestamp(3)), Some(Timestamp(2))), Some(Timestamp(3)));
        assert_eq!(join_line(None, Some(Timestamp(2))), None);
    }
}
