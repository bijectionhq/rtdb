//! Where a cut that a reader names lies on the line of a head, and what a lookup at it reads.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::{Cut, TimedCut, Version};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a named cut lies.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Place {
    /// On the line of another database, whose versions have no order with this one's.
    Foreign,
    /// Above the head: no transaction has it.
    Ahead,
    /// At or below the head.
    Folded,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The cut whose definitions a lookup at `named` reads.
pub(crate) open spec fn reach(head: Cut, named: Cut) -> Cut {
    if named == head { Cut { database: named.database, version: Version(u64::MAX) } } else { named }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Foreign == (named.database != head.database),
    out is Ahead == (named.database == head.database && head.version.0 < named.version.0),
))]
pub(crate) fn place(head: Cut, named: Cut) -> Place {
    if !named.database.same(head.database) { return Place::Foreign; }
    if head.version.0 < named.version.0 { Place::Ahead } else { Place::Folded }
}

/// A lookup at the head reads every definition that is installed, one of a later global record too. Any other lookup reads
/// at the cut that it names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == reach(head, named)))]
pub(crate) fn reads_at(head: Cut, named: Cut) -> Cut {
    if named.is_at(head.database_id(), head.position()) { Cut::new(named.database_id(), u64::MAX) } else { named }
}

/// Whether a commit at `next` goes on from `head`: later on the line of the same database, and at no earlier time. The time of a
/// head that no commit has moved yet binds the first one as well.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out ==> next.after(head) && head.system_time.0 <= next.system_time.0,
    next.after(head) && head.system_time.0 <= next.system_time.0 ==> out,
))]
pub(crate) fn goes_on(head: TimedCut, next: TimedCut) -> bool {
    next.follows(head) && head.system_time.0 <= next.system_time.0
}

/// Whether evidence for `cut` belongs to the control entry that is decided at `decision` over `head`. Such an entry comes after
/// the head and changes no row, so its cut has the time of the head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out ==> cut.after(head) && cut.basis.version == decision && cut.system_time == head.system_time,
    cut.after(head) && cut.basis.version == decision && cut.system_time == head.system_time ==> out,
))]
pub(crate) fn decided_over(head: TimedCut, decision: Version, cut: TimedCut) -> bool {
    head.basis.position() < decision.0
        && cut.basis.is_at(head.basis.database_id(), decision.0)
        && cut.system_time.0 == head.system_time.0
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use rtdb_value::timestamp::Timestamp;

    use super::*;

    fn cut(database: u8, version: u64, time: i64) -> TimedCut {
        TimedCut { basis: Cut::new([database; 16], version), system_time: Timestamp(time) }
    }

    #[test]
    fn a_commit_goes_on_from_its_head() {
        let head = cut(1, 5, 50);
        assert!(goes_on(head, cut(1, 6, 50)) && goes_on(head, cut(1, 9, 51)));
        for next in [cut(1, 5, 51), cut(1, 4, 51), cut(1, 6, 49), cut(2, 6, 51)] { assert!(!goes_on(head, next)); }
        assert!(!goes_on(cut(1, 0, 50), cut(1, 1, 49)), "the time of a head without a commit binds the first one");
    }

    #[test]
    fn evidence_belongs_to_the_entry_decided_over_the_head() {
        let head = cut(1, 5, 50);
        assert!(decided_over(head, Version(7), cut(1, 7, 50)));
        for (decision, named) in [(7, cut(1, 6, 50)), (7, cut(1, 7, 51)), (7, cut(2, 7, 50)), (5, cut(1, 5, 50))] {
            assert!(!decided_over(head, Version(decision), named));
        }
    }

    #[test]
    fn a_named_cut_is_placed_on_the_line_of_its_own_database() {
        let head = Cut::new([1; 16], 5);
        assert_eq!(place(head, Cut::new([2; 16], 5)), Place::Foreign);
        assert_eq!(place(head, Cut::new([2; 16], 9)), Place::Foreign);
        assert_eq!(place(head, Cut::new([1; 16], 6)), Place::Ahead);
        assert_eq!(place(head, head), Place::Folded);
        assert_eq!(place(head, Cut::new([1; 16], 0)), Place::Folded);
    }

    #[test]
    fn only_a_lookup_at_the_head_reads_past_it() {
        let head = Cut::new([1; 16], 5);
        assert_eq!(reads_at(head, head), Cut::new([1; 16], u64::MAX));
        for named in [Cut::new([1; 16], 4), Cut::new([1; 16], 6), Cut::new([2; 16], 5)] {
            assert_eq!(reads_at(head, named), named);
        }
    }
}
