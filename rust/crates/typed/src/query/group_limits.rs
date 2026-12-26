//! The widths shared by fragment merging and group pages, and the cost of committing a page.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One output term of a group: a key column or a measure, by position.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum GroupTerm {
    Key(usize),
    Measure(usize),
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct GroupOrder {
    pub term: GroupTerm,
    pub descending: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn addresses(order: GroupOrder, keys: usize, measures: usize) -> bool {
    match order.term {
        GroupTerm::Key(at) => at < keys,
        GroupTerm::Measure(at) => at < measures,
    }
}

}

/// Every term must address its own vector, even in an empty result.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        None => forall|i: int| 0 <= i < order@.len() ==> addresses(#[trigger] order@[i], keys, measures),
        Some(at) => {
            &&& at < order@.len() && !addresses(order@[at as int], keys, measures)
            &&& forall|i: int| 0 <= i < at ==> addresses(#[trigger] order@[i], keys, measures)
        },
    },
))]
pub(super) fn first_invalid(order: &[GroupOrder], keys: usize, measures: usize) -> Option<usize> {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= order@.len(),
            forall|i: int| 0 <= i < at ==> addresses(#[trigger] order@[i], keys, measures),
        decreases order@.len() - at,
    ))]
    while at < order.len() {
        let outside = match order[at].term {
            GroupTerm::Key(column) => column >= keys,
            GroupTerm::Measure(column) => column >= measures,
        };
        if outside { return Some(at); }
        at += 1;
    }
    None
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (keys == width.0 && measures == width.1),
))]
pub(super) fn matches_width(keys: usize, measures: usize, width: (usize, usize)) -> bool {
    keys == width.0 && measures == width.1
}

/// Called only for keys absent from both the page updates and the committed groups.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(next) => next == distinct + 1 && next <= limit,
        None => distinct >= limit,
    },
))]
pub(super) fn next_distinct(distinct: usize, limit: usize) -> Option<usize> {
    if distinct < limit { Some(distinct + 1) } else { None }
}

/// Return both the scratch space and the old slots, retaining the new slots once.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures ({
        let held = if pending as int + replaced as int <= u64::MAX {
            pending as int + replaced as int
        } else { u64::MAX as int };
        out as int == if held >= added { held - added } else { 0int }
    }),
))]
pub(super) fn released(pending: u64, replaced: u64, added: u64) -> u64 {
    pending.saturating_add(replaced).saturating_sub(added)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_first_bad_term_is_relative_to_its_own_vector() {
        let order = [GroupTerm::Key(0), GroupTerm::Measure(2), GroupTerm::Key(1)]
            .map(|term| GroupOrder { term, descending: true });
        assert_eq!(first_invalid(&order, 0, 3), Some(0));
        assert_eq!(first_invalid(&order, 2, 2), Some(1));
        assert_eq!(first_invalid(&order, 1, 3), Some(2));
        assert_eq!(first_invalid(&order, 2, 3), None);
        assert!(matches_width(2, 3, (2, 3)));
        assert!(!matches_width(2, 3, (3, 2)));
    }

    #[test]
    fn committing_at_the_limit_keeps_just_the_new_slots() {
        assert_eq!(next_distinct(2, 3), Some(3));
        assert_eq!(next_distinct(3, 3), None);
        assert_eq!(next_distinct(usize::MAX, usize::MAX), None);
        assert_eq!(released(8, 3, 4), 7);
        assert_eq!(released(u64::MAX, 1, 4), u64::MAX - 4);
        assert_eq!(released(8, 3, 12), 0);
    }
}
