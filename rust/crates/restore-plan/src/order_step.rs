//! What a restore to an ordered cut appends to the log of its database.
//!
//! `verification/verus/restore_order` mounts this file; the link area `restore_order` proves `order` equal to Lean
//! `RTDB.System.OrderedRestore.order`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The one record that an ordered restore appends, or why it appends none.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: restore_order
pub enum RestoreOrder {
    /// The database already reads as the order asks. No record.
    Nothing,
    /// One marker with this cap.
    Rewind(u64),
    /// The cut lies below the head and no published root holds the head that the marker would name. No record.
    Unrooted,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: restore_order = RTDB.System.OrderedRestore.order
pub open spec fn order(cut: u64, head: u64, rooted: bool) -> RestoreOrder {
    if cut >= head {
        RestoreOrder::Nothing
    } else if rooted {
        RestoreOrder::Rewind(cut)
    } else {
        RestoreOrder::Unrooted
    }
}

} // verus!

/// Whether a restore to `cut` leaves the head at `head` where it is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (cut >= head)))]
pub fn at_head(cut: u64, head: u64) -> bool { cut >= head }

/// The one decision of both restore routes, that of an awake writer and that of a parked database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == order(cut, head, rooted)))]
pub fn ordered(cut: u64, head: u64, rooted: bool) -> RestoreOrder {
    match (at_head(cut, head), rooted) {
        (true, _) => RestoreOrder::Nothing,
        (false, true) => RestoreOrder::Rewind(cut),
        (false, false) => RestoreOrder::Unrooted,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_cut_below_the_head_gets_one_marker_with_that_cap_or_a_refusal() {
        assert_eq!(ordered(4, 7, true), RestoreOrder::Rewind(4));
        assert_eq!(ordered(4, 7, false), RestoreOrder::Unrooted);
    }

    #[test]
    fn a_cut_at_the_head_gets_no_marker() {
        for rooted in [false, true] {
            assert_eq!(ordered(7, 7, rooted), RestoreOrder::Nothing);
        }
    }
}
