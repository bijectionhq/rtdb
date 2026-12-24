//! When the deadlines of a row end with it: the one rule of a live erase, of a restore and of a birth.
//!
//! An erase ends every slot of a row where it takes the version that the row shows. A record that removes a row or drops
//! its table leaves a marker in the folded table, and an arm stands unless a marker is later than it. So what a restore or a
//! birth reads back from the folded table is what the live index holds. `verification/verus/deadline_rebuild` mounts this
//! file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::time::EventOp;

/// The commit that wrote an entry of the folded table: its time, then its version.
pub type Written = (i64, Option<i64>);

/// What a row shows at an instant, and what the erases left of it.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ShownRow {
    /// No version: none holds then, or the newest one that does is a delete.
    Nothing,
    /// A version that no erase takes.
    Standing,
    /// A version that an erase takes.
    Erased,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `one` was committed after `other`.
pub open spec fn after(one: Written, other: Written) -> bool {
    one.0 > other.0 || (one.0 == other.0 && match (one.1, other.1) {
        (Some(a), Some(b)) => a > b,
        (Some(_), None) => true,
        (None, _) => false,
    })
}

/// The arm at `armed` stands beside the marker `removed`.
pub open spec fn beside(armed: Written, removed: Option<Written>) -> bool {
    match removed { Some(removed) => !after(removed, armed), None => true }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ShownRow {
    /// The row by its newest version at the instant: `taken` says whether an erase takes it, and is `None` without one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Nothing <==> taken is None,
        out is Erased <==> taken == Some(true),
    ))]
    pub fn of_version(taken: Option<bool>) -> ShownRow {
        match taken {
            None => ShownRow::Nothing,
            Some(true) => ShownRow::Erased,
            Some(false) => ShownRow::Standing,
        }
    }

    /// The row as a read under the erase masks finds it: `op` is what the masks left of its version at the instant.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Standing <==> op == Some(EventOp::Put),
        out is Erased <==> op == Some(EventOp::Redacted),
    ))]
    pub fn of_masked(op: Option<EventOp>) -> ShownRow {
        match op {
            Some(EventOp::Put) => ShownRow::Standing,
            Some(EventOp::Redacted) => ShownRow::Erased,
            Some(EventOp::Delete) | Some(EventOp::Erase) | None => ShownRow::Nothing,
        }
    }

    /// Whether the row keeps its deadlines. A row whose valid time ended keeps them until a record removes it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(self is Erased)))]
    pub fn keeps_deadlines(self) -> bool {
        match self {
            ShownRow::Erased => false,
            ShownRow::Nothing | ShownRow::Standing => true,
        }
    }
}

/// Whether a row still has a version, each entry of `taken` saying whether an erase takes that one. A record or a mask that
/// leaves none ends every slot of the row, so no slot of the index keeps the key of a row that an erase took whole. The
/// receipt of a purge rests on that: the review of the deadline copies takes the committed slots as they are.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> exists|v: int| 0 <= v < taken@.len() && !#[trigger] taken@[v]))]
pub fn names_row(taken: &[bool]) -> bool {
    let mut v = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant v <= taken@.len(), forall|w: int| 0 <= w < v ==> #[trigger] taken@[w],
        decreases taken@.len() - v,
    ))]
    while v < taken.len() {
        if !taken[v] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!taken@[v as int]); }
            return true;
        }
        v += 1;
    }
    false
}

/// Whether the slot armed at `armed` stands beside the newest removal of its row and the newest drop of its table. Within
/// one commit the removals come first, so its own arms stand.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> beside(armed, row) && beside(armed, table)))]
pub fn stands(armed: Written, row: Option<Written>, table: Option<Written>) -> bool {
    !removed_after(armed, row) && !removed_after(armed, table)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !beside(armed, removed)))]
fn removed_after(armed: Written, removed: Option<Written>) -> bool {
    match removed {
        None => false,
        Some((time, version)) => time > armed.0 || (time == armed.0 && match (version, armed.1) {
            (Some(removed), Some(armed)) => removed > armed,
            (Some(_), None) => true,
            (None, _) => false,
        }),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn an_erase_ends_the_deadlines_of_the_version_that_the_row_shows() {
        assert!(!ShownRow::of_version(Some(true)).keeps_deadlines());
        assert!(ShownRow::of_version(Some(false)).keeps_deadlines());
        assert!(ShownRow::of_version(None).keeps_deadlines(), "an erase of an older version ends nothing");
        assert!(!ShownRow::of_masked(Some(EventOp::Redacted)).keeps_deadlines());
        assert!(ShownRow::of_masked(Some(EventOp::Put)).keeps_deadlines());
        assert!(ShownRow::of_masked(None).keeps_deadlines(), "a row whose valid time ended was not removed");
    }

    #[test]
    fn a_row_has_its_name_as_long_as_one_version_stands() {
        assert!(names_row(&[true, false, true]));
        assert!(!names_row(&[true, true]));
        assert!(!names_row(&[]));
    }

    #[test]
    fn a_later_removal_ends_an_arm_and_one_of_the_same_commit_does_not() {
        let at = |time, version| (time, Some(version));
        assert!(stands(at(10, 2), Some(at(10, 2)), None));
        assert!(!stands(at(10, 1), Some(at(10, 2)), None));
        assert!(!stands(at(10, 1), None, Some(at(11, 2))));
        assert!(stands(at(10, 3), Some(at(10, 2)), Some(at(9, 1))));
        assert!(!stands((10, None), Some(at(10, 0)), None));
    }
}
