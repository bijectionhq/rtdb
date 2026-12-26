//! Which change of a child a parent's register starts, and how a finished one is answered.
//!
//! `verification/verus/w29_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the caller of a change hears of an edit that ended.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ChangeEnd {
    Applied,
    /// The child joins this parent no more.
    Refused,
    /// Something holds the child, so it stays linked.
    Held,
    /// Another helper finished the edit, and the register says what became of it.
    Again,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A child joins the parent that its own register records, by the birth that is recorded there.
pub open spec fn joining(same_parent: bool, joins: bool) -> bool { same_parent && joins }

/// An unlink changes nothing for a child that is spent, or that another parent bore.
pub open spec fn unlinking(spent: bool, same_parent: bool) -> bool { same_parent && !spent }

pub open spec fn ended(link: bool, applied: bool, withdrawn: bool) -> ChangeEnd {
    if applied {
        ChangeEnd::Applied
    } else if !withdrawn {
        ChangeEnd::Again
    } else if link {
        ChangeEnd::Refused
    } else {
        ChangeEnd::Held
    }
}

}

/// Whether the birth record of a child is asked for a founder: its root stands, and its register records no birth.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (born || !rooted)))]
pub(super) fn asks_founder(rooted: bool, born: bool) -> bool {
    rooted && !born
}

/// Whether a child may be linked to the parent.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> joining(same_parent, joins)))]
pub(super) fn may_link(same_parent: bool, joins: bool) -> bool {
    same_parent && joins
}

/// Whether an unlink has nothing to count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> unlinking(spent, same_parent)))]
pub(super) fn is_moot_unlink(spent: bool, same_parent: bool) -> bool {
    spent || !same_parent
}

/// Whether a change that started no edit still takes the entries of the child away.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (link || !listed)))]
pub(super) fn takes_entries(link: bool, listed: bool) -> bool {
    !link && listed
}

/// How a finished edit is answered.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ended(link, applied, withdrawn)))]
pub(super) fn change_end(link: bool, applied: bool, withdrawn: bool) -> ChangeEnd {
    if applied {
        ChangeEnd::Applied
    } else if withdrawn {
        if link { ChangeEnd::Refused } else { ChangeEnd::Held }
    } else {
        ChangeEnd::Again
    }
}

/// Whether the register of a database records that it succeeds `lost`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!of_lost || !declared)))]
pub(super) fn records_loss(of_lost: bool, declared: bool) -> bool {
    of_lost && declared
}
