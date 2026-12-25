//! Where a cut that a reader names lies on the line of a head, and what a lookup at it reads.

#![allow(unexpected_cfgs)]

use rtdb_value::coord::Cut;
#[cfg(verus_keep_ghost)]
use rtdb_value::coord::Version;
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

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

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
