//! The legal deadline of each erase whose deadline has not yet passed.

use std::time::Duration;

use {rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_budget::kernel::EraseBy};

use super::{Cut, FoldMeta, Map};

/// The longest the law allows from an erase's recorded system time until its rows are unreadable everywhere. Every
/// erasure deadline, the eraser's and each descendant's, is capped at that time plus this bound.
pub const LEGAL_ERASURE_BOUND: Duration = Duration::from_secs(30 * 24 * 60 * 60);

/// The most open erases the fold keeps apart; past it, a new erase lowers the newest one's deadline instead, which is
/// earlier for every erase it then stands for.
const OPEN_ERASURES: usize = 1024;

/// The legal deadline of each erase the fold has recorded and whose deadline the head has not passed.
#[derive(Clone, Debug, Default)]
pub(crate) struct Erasure {
    /// By the erase's position.
    pub(super) deadlines: Map<u64, Timestamp>,
    /// The newest erase dropped from `deadlines` once the head passed its deadline.
    pub(super) closed_through: Option<u64>,
    /// Highest ancestor erase ledger position acknowledged on this database's fold, by ancestor database id.
    pub(super) applied_lineage_erases: Map<[u8; 16], u64>,
    /// Highest ancestor custody revocation position acknowledged on this database's fold, by ancestor database id.
    pub(super) applied_lineage_revocations: Map<[u8; 16], u64>,
}

impl FoldMeta {
    /// Records an erase committed at the head: its deadline is the head's system time plus [`LEGAL_ERASURE_BOUND`].
    /// Erases whose deadline the head has passed are dropped first, oldest first.
    pub fn record_erase(&self) -> Result<Self> {
        let mut next = self.clone();
        next.erasure.record(self.head.cut);
        Ok(next)
    }

    /// Monotonically records ancestor erase and custody revocation ledger positions that have taken effect on this
    /// fold's head and logical census.
    pub fn record_lineage_masks(&self, erases: &[([u8; 16], u64)], revocations: &[([u8; 16], u64)]) -> Self {
        let mut next = self.clone();
        for &(database, position) in erases {
            next.erasure.applied_lineage_erases = next.erasure.applied_lineage_erases.clone()
                .update_with(database, position, std::cmp::max);
        }
        for &(database, position) in revocations {
            next.erasure.applied_lineage_revocations = next.erasure.applied_lineage_revocations.clone()
                .update_with(database, position, std::cmp::max);
        }
        next
    }
}

impl Erasure {
    fn record(&mut self, head: Cut) {
        let (position, now) = (head.basis.position(), head.system_time);
        if self.deadlines.contains_key(&position) { return; }
        while let Some((oldest, deadline)) = self.deadlines.get_min().map(|(at, deadline)| (*at, *deadline)) {
            if deadline >= now { break; }
            self.deadlines.remove(&oldest);
            self.closed_through = Some(self.closed_through.map_or(oldest, |closed| closed.max(oldest)));
        }
        let deadline = Timestamp(now.0.saturating_add(i64::try_from(LEGAL_ERASURE_BOUND.as_micros()).unwrap_or(i64::MAX)));
        if self.deadlines.len() >= OPEN_ERASURES && let Some(newest) = self.deadlines.get_max().map(|(at, _)| *at) {
            self.deadlines = self.deadlines.clone().update_with(newest, deadline, std::cmp::min);
        } else {
            self.deadlines.insert(position, deadline);
        }
    }

    /// The legal deadline of the erase at `position`, δ_e itself.
    pub fn erase_by(&self, position: u64) -> EraseBy {
        if self.closed_through.is_some_and(|closed| position <= closed) { return EraseBy::Passed; }
        match self.deadlines.range(..=position).next_back() {
            Some((_, deadline)) => EraseBy::Due(*deadline),
            None => EraseBy::Unknown,
        }
    }

    /// Each erase this database folded above `position`, by position, with its admission time: its deadline less
    /// [`LEGAL_ERASURE_BOUND`]. Where one above it has closed, the closed position at the earliest time there is.
    pub fn erases_above(&self, position: u64) -> Vec<(u64, Timestamp)> {
        if let Some(closed) = self.closed_through.filter(|closed| *closed > position) { return vec![(closed, Timestamp::MIN)]; }
        let bound = i64::try_from(LEGAL_ERASURE_BOUND.as_micros()).unwrap_or(i64::MAX);
        self.deadlines.range(position..).filter(|(at, _)| **at > position)
            .map(|(at, deadline)| (*at, Timestamp(deadline.0.saturating_sub(bound)))).collect()
    }

    /// The earliest legal deadline of the open erases before `position`, which caps the deadline of the rotation cut
    /// there.
    pub fn earliest_erase_by(&self, position: u64) -> Option<Timestamp> {
        self.deadlines.range(..position).map(|(_, deadline)| *deadline).min()
    }

    pub fn applied_erase_mask(&self, ancestor: [u8; 16]) -> Option<u64> {
        self.applied_lineage_erases.get(&ancestor).copied()
    }

    pub fn applied_revocation_mask(&self, ancestor: [u8; 16]) -> Option<u64> {
        self.applied_lineage_revocations.get(&ancestor).copied()
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::position::WireBasis as Basis;

    use super::*;
    use rtdb_log::applied_cut::Cut;

    const INC: [u8; 16] = [3; 16];

    fn erase(meta: &FoldMeta, position: u64, micros: i64) -> FoldMeta {
        meta.advance(Cut { basis: Basis::new(INC, position), system_time: Timestamp(micros) }).unwrap().record_erase().unwrap()
    }

    #[test]
    fn an_erase_is_due_its_system_time_plus_the_bound_until_the_head_passes_it() {
        let bound = i64::try_from(LEGAL_ERASURE_BOUND.as_micros()).unwrap();
        let first = erase(&FoldMeta::new(INC), 5, 100);
        assert_eq!(first.erasure().erase_by(5), EraseBy::Due(Timestamp(100 + bound)));
        assert_eq!(first.erasure().erase_by(4), EraseBy::Unknown, "an erase before the fold's own history");
        assert_eq!(first.erasure().earliest_erase_by(6), Some(Timestamp(100 + bound)));
        assert_eq!(first.erasure().earliest_erase_by(5), None, "a rotation cut at the erase does not retire it");

        let second = erase(&first, 9, 100 + bound + 1);
        assert_eq!(second.erasure().erase_by(5), EraseBy::Passed);
        assert_eq!(second.erasure().erase_by(9), EraseBy::Due(Timestamp(100 + 2 * bound + 1)));
    }

    #[test]
    fn work_opened_below_an_erase_learns_its_admission_time_until_the_erase_closes() {
        let bound = i64::try_from(LEGAL_ERASURE_BOUND.as_micros()).unwrap();
        let first = erase(&FoldMeta::new(INC), 5, 100);
        assert_eq!(first.erasure().erases_above(4), vec![(5, Timestamp(100))]);
        assert_eq!(first.erasure().erases_above(5), Vec::new(), "work opened at the erase holds it");
        let second = erase(&first, 9, 100 + bound + 1);
        assert_eq!(second.erasure().erases_above(6), vec![(9, Timestamp(100 + bound + 1))]);
        assert_eq!(second.erasure().erases_above(4), vec![(5, Timestamp::MIN)], "a closed erase is past every deadline");
    }

}
