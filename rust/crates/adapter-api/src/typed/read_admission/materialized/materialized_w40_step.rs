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
// lean-link: adapter_read_page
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

// lean-link: adapter_read_page = RTDB.Read.AdapterPage.asSent
pub(super) open spec fn is_as_sent_spec(sent: Option<bool>, null: bool) -> bool {
    match sent { None => null, Some(equal) => equal }
}

// lean-link: adapter_read_page = RTDB.Read.AdapterPage.rowOrder
pub(super) open spec fn row_order_spec(primary: bool, hidden: bool) -> RowOrder {
    if primary { RowOrder::Storage } else if hidden { RowOrder::Unseen } else { RowOrder::Keyed }
}

// lean-link: adapter_read_page = RTDB.Read.AdapterPage.regionPrefix
pub(super) open spec fn region_prefix_spec(cell: u64, place: Seq<u8>, row: Seq<u8>) -> (u64, Seq<u8>, Seq<u8>) {
    (cell, row, place)
}

/// A row of another database has no place in this log. A row of this one stands at the cut or before it.
// lean-link: adapter_read_page = RTDB.Read.AdapterPage.stands
pub(super) open spec fn stands(foreign: bool, position: u64, cut: u64) -> bool {
    position > 0 && (foreign || position <= cut)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stands(foreign, position, cut)))]
pub(super) fn is_committed(foreign: bool, position: u64, cut: u64) -> bool {
    position > 0 && (foreign || position <= cut)
}

/// Whether a row can be told as committed. One that the staged writes decide or edit is theirs.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (committed && !(decided || edited))))]
// lean-link: adapter_read_page = RTDB.Read.AdapterPage.untouched
pub(super) fn is_untouched(committed: bool, decided: bool, edited: bool) -> bool {
    committed && !decided && !edited
}

/// Whether a column of a staged row is the one that was sent. `sent` says whether it equals the value sent, and is none where
/// no value was. Such a column reads as null.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == is_as_sent_spec(sent, null),
    sent matches Some(same) ==> out == same,
    sent is None ==> out == null,
))]
pub(super) fn is_as_sent(sent: Option<bool>, null: bool) -> bool {
    match sent {
        Some(same) => same,
        None => null,
    }
}

/// `primary` says that the page asks for the order of the storage keys, `hidden` that the projection leaves a sort key out.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == row_order_spec(primary, hidden),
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

/// The cursor always identifies the last row, including any ties carried on the wire.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (id_matches && place != Some(false) && start != Some(false)),
))]
// lean-link: adapter_read_page = RTDB.Read.AdapterPage.visibleTies
pub(super) fn visible_ties(id_matches: bool, place: Option<bool>, start: Option<bool>) -> bool {
    id_matches && !matches!(place, Some(false)) && !matches!(start, Some(false))
}

/// Spatial hits compare by cell, then row id, then place, even though a storage key starts with place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out.0, out.1@, out.2@) == region_prefix_spec(cell, place@, id@),
    out.0 == cell, out.1@ == id@, out.2@ == place@,
))]
pub(super) fn region_prefix<'a>(cell: u64, place: &'a [u8], id: &'a [u8]) -> (u64, &'a [u8], &'a [u8]) {
    (cell, id, place)
}

/// The visible prefix lies between the previous hit and the page resume, inclusive.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (before_previous != Some(true) && beyond_end != Some(true)),
))]
// lean-link: adapter_read_page = RTDB.Read.AdapterPage.regionPosition
pub(super) fn region_position(before_previous: Option<bool>, beyond_end: Option<bool>) -> bool {
    !(matches!(before_previous, Some(true)) || matches!(beyond_end, Some(true)))
}
