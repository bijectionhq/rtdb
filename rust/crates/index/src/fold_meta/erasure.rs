//! The legal deadline of each erase whose deadline has not yet passed.

use std::time::Duration;

use rtdb_storage::sealing::unit_keys::UNIT_KEY_LEASE;
use rtdb_types::{Result, Timestamp};

use super::FoldMeta;

/// The longest the law allows from an erase's recorded system time until its rows are unreadable everywhere. Every
/// erasure deadline, the eraser's and each descendant's, is capped at that time plus this bound.
pub const LEGAL_ERASURE_BOUND: Duration = Duration::from_secs(30 * 24 * 60 * 60);

/// What a key's destruction leaves before its erasure deadline beyond [`UNIT_KEY_LEASE`]: the destroy pass's own
/// duration and the clock skew between the destroying node and the nodes still serving the key.
pub const ERASURE_DESTROY_MARGIN: Duration = Duration::from_secs(10);

/// How long before its erasure deadline a key is destroyed. Another node that unwrapped the key, or cached plaintext
/// under it, keeps serving until its lease ends, so the destroy time plus [`UNIT_KEY_LEASE`] must not pass δ_e.
pub const ERASURE_DESTROY_LEAD: Duration = UNIT_KEY_LEASE.saturating_add(ERASURE_DESTROY_MARGIN);

/// The latest a key whose erasure deadline is `unreadable_by` may be destroyed.
pub fn destroy_by(unreadable_by: Timestamp) -> Timestamp {
    Timestamp(unreadable_by.0.saturating_sub(i64::try_from(ERASURE_DESTROY_LEAD.as_micros()).unwrap_or(i64::MAX)))
}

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

    /// Lowers the newest erase's deadline to an ancestor's `erase_by`: a `NoticeApplied` follows the erase that applies
    /// the notice, so that a descendant never extends the ancestor's legal deadline.
    pub(super) fn adopt_erase_by(&mut self, erase_by: Timestamp) {
        match self.erase_by.get_max().map(|(at, _)| *at) {
            Some(newest) => self.erase_by = self.erase_by.clone().update_with(newest, erase_by, std::cmp::min),
            None => { self.erase_by.insert(self.head.basis.position(), erase_by); }
        }
    }

    /// The legal deadline of the erase at `position`, δ_e itself; its key goes by [`destroy_by`] of it.
    pub fn erase_by(&self, position: u64) -> EraseBy {
        if self.erasures_closed_through.is_some_and(|closed| position <= closed) { return EraseBy::Passed; }
        match self.erase_by.range(..=position).next_back() {
            Some((_, deadline)) => EraseBy::Due(*deadline),
            None => EraseBy::Unknown,
        }
    }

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

    #[test]
    fn a_key_destroyed_at_its_destroy_time_stops_serving_on_every_node_by_its_erasure_deadline() {
        let deadline = Timestamp(1_000_000_000);
        let lease = i64::try_from(UNIT_KEY_LEASE.as_micros()).unwrap();
        let margin = i64::try_from(ERASURE_DESTROY_MARGIN.as_micros()).unwrap();
        assert_eq!(destroy_by(deadline).0 + lease + margin, deadline.0);
        assert_eq!(destroy_by(Timestamp::MIN), Timestamp::MIN);
    }

    #[test]
    fn an_applied_notice_lowers_the_newest_erase_and_never_raises_it() {
        let meta = erase(&FoldMeta::new(INC), 5, 100);
        let mut lowered = meta.clone();
        lowered.adopt_erase_by(Timestamp(50));
        assert_eq!(lowered.erase_by(5), EraseBy::Due(Timestamp(50)));
        let mut kept = meta.clone();
        kept.adopt_erase_by(Timestamp::MAX);
        assert_eq!(kept.erase_by(5), meta.erase_by(5));
    }
}
