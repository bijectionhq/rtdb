//! Which SQL declarations keep sections, where a row image stands on the line, and what a captured read is charged.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Only a nonempty key of a placed table needs a lineage lookup.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PlaceCheck { Home, Locate, Reject }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Home <==> home && len == 0,
        out is Locate <==> !home && len > 0,
        out is Reject <==> home != (len == 0),
))]
pub(super) fn check_place(home: bool, len: usize) -> PlaceCheck {
    match (home, len == 0) {
        (true, true) => PlaceCheck::Home,
        (false, false) => PlaceCheck::Locate,
        (true, false) | (false, true) => PlaceCheck::Reject,
    }
}

/// A generation must serve the captured cut and belong to the partition.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> !owns_place || !serves_cut,
))]
pub(super) fn admits_router(owns_place: bool, serves_cut: bool) -> bool {
    owns_place && serves_cut
}

/// Without a table restriction every declaration at the pinned version participates.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> requested == Some(false),
))]
pub(super) fn includes_table(requested: Option<bool>) -> bool {
    match requested {
        Some(matches_table) => matches_table,
        None => true,
    }
}

/// A placed index must enumerate its logical places before applying the range within each.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures home ==> out == requested, !home ==> out == all,
))]
pub(super) fn capture_range<R>(home: bool, requested: R, all: R) -> R {
    if home { requested } else { all }
}

/// The projection that a SQL declaration keeps.
pub(crate) enum Maintained {
    Ordered,
    Search,
    Vector,
    Spatial,
    /// Another owner keeps sections of this kind, or none does.
    Nothing,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn known(ordered: bool, search: bool, vector: bool, spatial: bool) -> bool {
    ordered || search || vector || spatial
}

pub(crate) open spec fn position_of(id: i64) -> Option<u64> {
    if id >= 0 { Some(id as u64) } else { None }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        ordered ==> out is Ordered,
        !ordered && search ==> out is Search,
        !ordered && !search && vector ==> out is Vector,
        !ordered && !search && !vector && spatial ==> out is Spatial,
        (out is Nothing) <==> !known(ordered, search, vector, spatial),
))]
pub(crate) fn maintained(ordered: bool, search: bool, vector: bool, spatial: bool) -> Maintained {
    if ordered {
        Maintained::Ordered
    } else if search {
        Maintained::Search
    } else if vector {
        Maintained::Vector
    } else if spatial {
        Maintained::Spatial
    } else {
        Maintained::Nothing
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(kind is Nothing),
))]
pub(crate) fn is_kept(kind: Maintained) -> bool {
    match kind {
        Maintained::Nothing => false,
        Maintained::Ordered | Maintained::Search | Maintained::Vector | Maintained::Spatial => true,
    }
}

/// The dimensions of a vector section, where its codec can hold them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        dimensions <= u16::MAX ==> out == Some(dimensions as u16),
        dimensions > u16::MAX ==> out is None,
))]
pub(crate) fn vector_width(dimensions: u32) -> Option<u16> {
    if dimensions <= u16::MAX as u32 { Some(dimensions as u16) } else { None }
}

/// The position that a transaction takes. A negative id takes none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == position_of(id),
))]
pub(crate) fn transaction_position(id: i64) -> Option<u64> {
    if id >= 0 { Some(id as u64) } else { None }
}

/// The position of an event of the reader's own open write. An event of another write takes none here.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same_time && same_write { position_of(id) } else { None },
))]
pub(crate) fn own_position(same_time: bool, same_write: bool, id: i64) -> Option<u64> {
    if same_time && same_write { transaction_position(id) } else { None }
}

/// The cut of a captured read: its committed basis, or the reader's own later write.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= basis,
        overlay matches Some(own) ==> out >= own && (out == basis || out == own),
        overlay is None ==> out == basis,
))]
pub(crate) fn read_cut(basis: u64, overlay: Option<u64>) -> u64 {
    match overlay {
        Some(own) => if own > basis { own } else { basis },
        None => basis,
    }
}

/// Whether statistics are held of a declaration's text.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> search && !dropped,
))]
pub(crate) fn holds_text(dropped: bool, search: bool) -> bool {
    !dropped && search
}

/// The valid time from which a write asks for a row's history. An erase takes back the whole row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if erases { i64::MIN } else { lower },
))]
pub(crate) fn asked_from(erases: bool, lower: i64) -> i64 {
    if erases { i64::MIN } else { lower }
}

/// The bytes charged for one captured place: its entry and the copy made of it, and the place itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        2 * entry as int + place as int <= usize::MAX as int ==> out as int == 2 * entry as int + place as int,
        2 * entry as int + place as int > usize::MAX as int ==> out as int == usize::MAX as int,
))]
pub(crate) fn place_charge(entry: usize, place: usize) -> u64 {
    entry.saturating_mul(2).saturating_add(place) as u64
}

/// A vector or spatial declaration names exactly one source column.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> columns@.len() == 1,
        out matches Some(column) ==> *column == columns@[0],
))]
pub(crate) fn single_column<T>(columns: &[T]) -> Option<&T> {
    if columns.len() == 1 { Some(&columns[0]) } else { None }
}

/// Invalid declarations contribute no names to a statistics transition.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        decoded matches Ok(targets) ==> out@ == targets@,
        decoded is Err ==> out@.len() == 0,
))]
pub(crate) fn text_targets<T, E>(decoded: Result<Vec<T>, E>) -> Vec<T> {
    match decoded { Ok(targets) => targets, Err(_) => Vec::new() }
}

/// Keep the section or build name only on the side of the transition that owns it alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> shared,
        !shared ==> out == Some(name),
))]
pub(crate) fn unshared<T>(name: T, shared: bool) -> Option<T> {
    if shared { None } else { Some(name) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> additional == 0,
))]
pub(super) fn compound_key(additional: usize) -> bool {
    additional != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !compound ==> call_requires(compatible, ()),
    ensures if !compound { call_ensures(compatible, (), out) } else { !out },
))]
pub(super) fn byte_range<F: FnOnce() -> bool>(compound: bool, compatible: F) -> bool {
    !compound && compatible()
}
