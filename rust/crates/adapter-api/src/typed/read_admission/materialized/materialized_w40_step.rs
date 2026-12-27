//! What a decoded row must show, and how much of a page its order proves.
//!
//! `verification/verus/w40_c03_steps` mounts this file, and `rust/crates/adapter-api` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the rows of a page can show of its order.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RowOrder {
    /// The rows are in the order of their storage keys, which every row carries.
    Storage,
    /// The projection leaves a sort key out, so the rows cannot be compared.
    Unseen,
    /// The rows are compared by their sort keys.
    Keyed,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A row of another database has no place in this log. A row of this one stands at the cut or before it.
pub(super) open spec fn stands(foreign: bool, position: u64, cut: u64) -> bool {
    position > 0 && (foreign || position <= cut)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stands(foreign, position, cut)))]
pub(super) fn is_committed(foreign: bool, position: u64, cut: u64) -> bool {
    position > 0 && (foreign || position <= cut)
}

/// Whether a row can be told as committed. One that the staged writes decide or edit is theirs.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (committed && !(decided || edited))))]
pub(super) fn is_untouched(committed: bool, decided: bool, edited: bool) -> bool {
    committed && !decided && !edited
}

/// Whether a column of a staged row is the one that was sent. `sent` says whether it equals the value sent, and is none where
/// no value was. Such a column reads as null.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    sent matches Some(same) ==> out == same,
    sent is None ==> out == null,
))]
pub(super) fn is_as_sent(sent: Option<bool>, null: bool) -> bool {
    match sent {
        Some(same) => same,
        None => null,
    }
}

/// Whether one group is a minimum: it has no key and one measure.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (key == 0 && measures == 1)))]
pub(super) fn is_minimum(key: usize, measures: usize) -> bool {
    key == 0 && measures == 1
}

/// `primary` says that the page asks for the order of the storage keys, `hidden` that the projection leaves a sort key out.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Storage <==> primary,
    out is Keyed <==> (!primary && !hidden),
))]
pub(super) fn row_order(primary: bool, hidden: bool) -> RowOrder {
    if primary {
        RowOrder::Storage
    } else if hidden {
        RowOrder::Unseen
    } else {
        RowOrder::Keyed
    }
}
