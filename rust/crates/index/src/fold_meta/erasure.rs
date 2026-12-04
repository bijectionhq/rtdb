//! The legal deadline of each erase whose deadline has not yet passed.

use std::time::Duration;

use rtdb_types::{Result, Timestamp};

use super::FoldMeta;

/// The longest the law allows from an erase's recorded system time until its rows are unreadable everywhere. Every
/// erasure deadline, the eraser's and each descendant's, is capped at that time plus this bound.
pub const LEGAL_ERASURE_BOUND: Duration = Duration::from_secs(30 * 24 * 60 * 60);

/// The most open erases the fold keeps apart; past it, a new erase lowers the newest one's deadline instead, which is
/// earlier for every erase it then stands for.
const OPEN_ERASURES: usize = 1024;

/// What the fold knows of the legal deadline of the erase at a position.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EraseBy {
    /// Its deadline has passed, so its generation is due for destruction now.
    Passed,
    Due(Timestamp),
    /// The fold recorded no erase there: one inherited through a fork, before the child's own history.
    Unknown,
}

impl FoldMeta {
    /// Records an erase committed at the head: its deadline is the head's system time plus [`LEGAL_ERASURE_BOUND`].
    /// Erases whose deadline the head has passed are dropped first, oldest first.
    pub fn record_erase(&self) -> Result<Self> {
        let mut next = self.clone();
        let (position, now) = (self.head.basis.position(), self.head.system_time);
        if next.erase_by.contains_key(&position) { return Ok(next); }
        while let Some((oldest, deadline)) = next.erase_by.get_min().map(|(at, deadline)| (*at, *deadline)) {
            if deadline >= now { break; }
            next.erase_by.remove(&oldest);
            next.erasures_closed_through = Some(next.erasures_closed_through.map_or(oldest, |closed| closed.max(oldest)));
        }
        let deadline = Timestamp(now.0.saturating_add(i64::try_from(LEGAL_ERASURE_BOUND.as_micros()).unwrap_or(i64::MAX)));
        if next.erase_by.len() >= OPEN_ERASURES && let Some(newest) = next.erase_by.get_max().map(|(at, _)| *at) {
            next.erase_by = next.erase_by.clone().update_with(newest, deadline, std::cmp::min);
        } else {
            next.erase_by.insert(position, deadline);
        }
        Ok(next)
    }

    /// The legal deadline of the erase at `position`, δ_e itself.
    pub fn erase_by(&self, position: u64) -> EraseBy {
        if self.erasures_closed_through.is_some_and(|closed| position <= closed) { return EraseBy::Passed; }
        match self.erase_by.range(..=position).next_back() {
            Some((_, deadline)) => EraseBy::Due(*deadline),
            None => EraseBy::Unknown,
        }
    }

<<<<<<< HEAD
=======
    /// The latest position at or below `position` at which this database's history may have recorded an erase: past
    /// [`OPEN_ERASURES`], or below the newest closed erase, the fold no longer tells, and answers `position` itself.
    pub fn latest_erase_through(&self, position: u64) -> Option<u64> {
        if self.erase_by.len() >= OPEN_ERASURES || self.erasures_closed_through.is_some_and(|closed| closed > position) {
            return Some(position);
        }
        self.erase_by.range(..=position).next_back().map(|(at, _)| *at).max(self.erasures_closed_through)
    }

    /// The earliest admission time of an erase this database folded above `position`: its deadline less
    /// [`LEGAL_ERASURE_BOUND`], and the earliest time there is where one above it has closed.
    pub fn erased_since(&self, position: u64) -> Option<Timestamp> {
        if self.erasures_closed_through.is_some_and(|closed| closed > position) { return Some(Timestamp::MIN); }
        let bound = i64::try_from(LEGAL_ERASURE_BOUND.as_micros()).unwrap_or(i64::MAX);
        self.erase_by.range(position..).filter(|(at, _)| **at > position).map(|(_, deadline)| Timestamp(deadline.0.saturating_sub(bound))).min()
    }

>>>>>>> e406f634bf (feat(db): work in flight from before an erase is refused past T_INFLIGHT and re-bases)
    /// The earliest legal deadline of the open erases before `position`, which caps the deadline of the rotation cut
    /// there.
    pub fn earliest_erase_by(&self, position: u64) -> Option<Timestamp> {
        self.erase_by.range(..position).map(|(_, deadline)| *deadline).min()
    }
}

#[cfg(test)]
mod tests {
    use rtdb_types::rtdb_v1::Basis;

    use super::*;
    use crate::fold_meta::Cut;

    const INC: [u8; 16] = [3; 16];

    fn erase(meta: &FoldMeta, position: u64, micros: i64) -> FoldMeta {
        meta.advance(Cut { basis: Basis::new(INC, position), system_time: Timestamp(micros) }).unwrap().record_erase().unwrap()
    }

    #[test]
    fn an_erase_is_due_its_system_time_plus_the_bound_until_the_head_passes_it() {
        let bound = i64::try_from(LEGAL_ERASURE_BOUND.as_micros()).unwrap();
        let first = erase(&FoldMeta::new(INC), 5, 100);
        assert_eq!(first.erase_by(5), EraseBy::Due(Timestamp(100 + bound)));
        assert_eq!(first.erase_by(4), EraseBy::Unknown, "an erase before the fold's own history");
        assert_eq!(first.earliest_erase_by(6), Some(Timestamp(100 + bound)));
        assert_eq!(first.earliest_erase_by(5), None, "a rotation cut at the erase does not retire it");

        let second = erase(&first, 9, 100 + bound + 1);
        assert_eq!(second.erase_by(5), EraseBy::Passed);
        assert_eq!(second.erase_by(9), EraseBy::Due(Timestamp(100 + 2 * bound + 1)));
    }
<<<<<<< HEAD
=======

    #[test]
    fn work_opened_below_an_erase_learns_its_admission_time_until_the_erase_closes() {
        let bound = i64::try_from(LEGAL_ERASURE_BOUND.as_micros()).unwrap();
        let first = erase(&FoldMeta::new(INC), 5, 100);
        assert_eq!(first.erased_since(4), Some(Timestamp(100)));
        assert_eq!(first.erased_since(5), None, "work opened at the erase holds it");
        let second = erase(&first, 9, 100 + bound + 1);
        assert_eq!(second.erased_since(6), Some(Timestamp(100 + bound + 1)));
        assert_eq!(second.erased_since(4), Some(Timestamp::MIN), "a closed erase is past every deadline");
    }

    #[test]
    fn the_latest_erase_through_a_position_is_unknown_below_a_closed_erase() {
        let bound = i64::try_from(LEGAL_ERASURE_BOUND.as_micros()).unwrap();
        let first = erase(&FoldMeta::new(INC), 5, 100);
        assert_eq!(first.latest_erase_through(4), None);
        assert_eq!(first.latest_erase_through(7), Some(5));
        let second = erase(&first, 9, 100 + bound + 1);
        assert_eq!(second.latest_erase_through(8), Some(5), "a closed erase is still the latest below the next");
        assert_eq!(second.latest_erase_through(4), Some(4));
    }
>>>>>>> e406f634bf (feat(db): work in flight from before an erase is refused past T_INFLIGHT and re-bases)
}
