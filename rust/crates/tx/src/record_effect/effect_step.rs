//! Which changes of a record gate an erase, and which put of a unit binding is one that a live binding makes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The table that a binding row is in.
#[derive(Clone, Copy)]
pub(super) enum BindingTable {
    /// One row for each bound subject.
    Bindings,
    /// One row for each fork that carries a bound unit.
    Attachments,
    Other,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What the key of a live row is made of in each table. `forked` says that the row names the database of the fork.
pub(super) open spec fn keyed_by_its_table(table: BindingTable, is_subject: bool, is_anchor: bool, forked: bool) -> bool {
    match table {
        BindingTable::Bindings => is_subject,
        BindingTable::Attachments => is_anchor && forked,
        BindingTable::Other => false,
    }
}

}

/// Whether two byte strings are one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> one@ == other@))]
pub(super) fn is_same(one: &[u8], other: &[u8]) -> bool {
    if one.len() != other.len() {
        return false;
    }
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            one@.len() == other@.len(), at <= one@.len(),
            forall|i: int| 0 <= i < at ==> (#[trigger] one@[i]) == other@[i],
        decreases one@.len() - at,
    ))]
    while at < one.len() {
        if one[at] != other[at] {
            return false;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(one@ =~= other@); }
    true
}

/// Whether a put makes a row that stands from the first instant to the last, which a live binding does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!all_time || expires)))]
pub(super) fn is_lasting(all_time: bool, expires: bool) -> bool {
    all_time && !expires
}

/// Whether a place of `length` bytes is one that a typed key has.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 0 < length <= most))]
pub(super) fn place_fits(length: usize, most: usize) -> bool {
    length != 0 && length <= most
}

/// Whether a binding names its subject by a digest and says when it was issued.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (subject == 32 && issued)))]
pub(super) fn names_subject(subject: usize, issued: bool) -> bool {
    subject == 32 && issued
}

/// Whether the bytes of a descendant, where the row has any, are the id of a database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> descendant == Some(16usize)))]
pub(super) fn names_descendant(descendant: Option<usize>) -> bool {
    match descendant {
        Some(length) => length == 16,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> keyed_by_its_table(table, is_subject, is_anchor, descendant == Some(16usize)),
))]
pub(super) fn is_keyed_live(table: BindingTable, is_subject: bool, is_anchor: bool, descendant: Option<usize>) -> bool {
    match table {
        BindingTable::Bindings => is_subject,
        BindingTable::Attachments => is_anchor && names_descendant(descendant),
        BindingTable::Other => false,
    }
}

/// Whether a change of a table gates an erase. `live_put` is `None` for a table that holds no binding, and else whether the
/// change makes a live one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (holds || live_put == Some(false))))]
pub(super) fn gates(holds: bool, live_put: Option<bool>) -> bool {
    match live_put {
        Some(live) => holds || !live,
        None => holds,
    }
}

/// Whether the change of a record shows to an erase. Copies `ahead` of their erase show nothing until it closes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (gating && !ahead)))]
pub(super) fn shows(ahead: bool, gating: bool) -> bool {
    !ahead && gating
}

/// Whether an effect names a row by a key that can be read. `row` is `None` for an effect that names no row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> row == Some(true)))]
pub(super) fn is_keyed(row: Option<bool>) -> bool {
    match row {
        Some(keyed) => keyed,
        None => false,
    }
}
