//! What a page says of the times of its versions, and which page a read may pass over because of it.
//!
//! A page that a read passes over can hold the version that masks an older one, and then the older one shows. So a page is
//! passed over only where its bounds exclude every version that the read looks for, and a page that records no bounds is
//! read. Several leaves can route to one page, whose bounds then enclose the versions of each. The Verus area `page_times`
//! mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The bounds of a page's times. None where its statistics record none.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) struct PageTimes {
    pub(crate) max_system_from: Option<Timestamp>,
    /// `[least _valid_from, greatest _valid_to)`, widened outward. An erase is stored over all of valid time. On a page that
    /// holds one IID they are that IID's summary on the page.
    pub(crate) valid: Option<(Timestamp, Timestamp)>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The times of one stored version.
pub ghost struct Held {
    pub system_from: int,
    pub valid_from: int,
    pub valid_to: int,
}

impl Held {
    /// The version is valid somewhere in `[from, to)`.
    pub open spec fn meets(self, from: i64, to: i64) -> bool {
        self.valid_from < to && from < self.valid_to
    }
}

impl PageTimes {
    pub(crate) open spec fn encloses(self, held: Held) -> bool {
        &&& match self.max_system_from { Some(newest) => held.system_from <= newest.0, None => true }
        &&& match self.valid { Some((least, most)) => least.0 <= held.valid_from && held.valid_to <= most.0, None => true }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PageTimes {
    /// The bounds of a page that both leaves route to. What one leaf does not record, the page does not know.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|held: Held| self.encloses(held) || other.encloses(held) ==> #[trigger] out.encloses(held),
    ))]
    pub(crate) fn joined(self, other: Self) -> Self {
        let max_system_from = match (self.max_system_from, other.max_system_from) {
            (Some(left), Some(right)) => Some(if left.0 < right.0 { right } else { left }),
            _ => None,
        };
        let valid = match (self.valid, other.valid) {
            (Some((from, to)), Some((other_from, other_to))) => Some((
                if other_from.0 < from.0 { other_from } else { from },
                if to.0 < other_to.0 { other_to } else { to },
            )),
            _ => None,
        };
        Self { max_system_from, valid }
    }

    /// Whether the page may hold a version that is valid somewhere in `[from, to)`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        !out ==> to <= from || forall|held: Held| #[trigger] self.encloses(held) ==> !held.meets(from, to),
    ))]
    pub(crate) fn may_meet(self, from: i64, to: i64) -> bool {
        from < to && match self.valid {
            Some((lower, upper)) => lower.0 < to && from < upper.0,
            None => true,
        }
    }

    /// Whether the page may hold a version of the system time `than` or a later one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        !out ==> forall|held: Held| #[trigger] self.encloses(held) ==> held.system_from < than.0,
    ))]
    pub(crate) fn may_reach(self, than: Timestamp) -> bool {
        match self.max_system_from {
            Some(newest) => than.0 <= newest.0,
            None => true,
        }
    }

    /// The valid time that the versions of the page can cover.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match self.valid { Some((least, most)) => (least.0, most.0), None => (i64::MIN, i64::MAX) },
    ))]
    pub(crate) fn span(self) -> (i64, i64) {
        match self.valid {
            Some((lower, upper)) => (lower.0, upper.0),
            None => (i64::MIN, i64::MAX),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_page_of_two_leaves_is_read_for_the_versions_of_either() {
        let leaf = |newest, from, to| PageTimes { max_system_from: Some(Timestamp(newest)), valid: Some((Timestamp(from), Timestamp(to))) };
        let page = leaf(5, 10, 20).joined(leaf(9, 40, 50));
        assert_eq!(page, leaf(9, 10, 50));
        assert!(page.may_meet(19, 20) && page.may_meet(40, 41) && page.may_reach(Timestamp(9)));
        assert!(!page.may_meet(50, 60) && !page.may_meet(0, 10) && !page.may_meet(15, 15) && !page.may_reach(Timestamp(10)));
        let unknown = page.joined(PageTimes { max_system_from: None, valid: None });
        assert!(unknown.may_meet(50, 60) && unknown.may_reach(Timestamp::MAX));
        assert_eq!(unknown.span(), (i64::MIN, i64::MAX));
    }
}
