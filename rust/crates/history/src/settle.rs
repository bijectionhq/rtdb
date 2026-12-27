//! The record that waits for its evidence, over RTDB's [`Timestamp`] (`Logkeeper.Settlement`).
//!
//! A record claiming that something happened (a purge receipt, a settled disposal) is written only once every line
//! of its evidence is proved, and is dated by the latest proof, never earlier (`Settlement.Writer.inv_run`,
//! `Spec.stamp_upper`, `Spec.stamp_attained`); write-once is derived (`Writer.record_stable`).
//! The rule is Logkeeper's (`logkeeper_law::{join_line, record_at}`), the one Rust copy; this module only carries
//! `Timestamp(t)`, which is `t` µs, across unchanged.

use rtdb_value::timestamp::Timestamp;

/// One line joined into the rest of a record that waits: owed if either is owed, else the later proof's time
/// ([`logkeeper_law::join_line`]).
pub fn join_line(line: Option<Timestamp>, rest: Option<Timestamp>) -> Option<Timestamp> {
    logkeeper_law::join_line(line.map(|at| at.0), rest.map(|at| at.0)).map(Timestamp)
}

/// The record's time: `None` while any line is owed, else its latest proof's ([`logkeeper_law::record_at`]).
pub fn record_at(lines: impl IntoIterator<Item = Option<Timestamp>>) -> Option<Timestamp> {
    logkeeper_law::record_at(lines.into_iter().map(|line| line.map(|at| at.0))).map(Timestamp)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_record_waits_for_every_line_and_is_dated_by_the_latest_proof() {
        assert_eq!(record_at([Some(Timestamp(5)), None, Some(Timestamp(9))]), None);
        assert_eq!(record_at([Some(Timestamp(5)), Some(Timestamp(9)), Some(Timestamp(7))]), Some(Timestamp(9)));
        assert_eq!(join_line(Some(Timestamp(3)), Some(Timestamp(2))), Some(Timestamp(3)));
        assert_eq!(join_line(None, Some(Timestamp(2))), None);
    }
}
