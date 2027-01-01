//! Admission of a point edit and lossless projection of its cells.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Edit { Put(bool), Delete, Other }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn preserved(nan: bool) -> bool { !nan }

pub open spec fn selected(table: bool, place: bool, projection: bool) -> bool {
    table && place && projection
}

pub open spec fn bound(shape: bool, clear: bool) -> bool {
    shape && clear
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == preserved(nan),
))]
pub(crate) fn stable_number(nan: bool) -> bool {
    !nan
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(lon_nan || lat_nan),
))]
pub(crate) fn stable_point(lon_nan: bool, lat_nan: bool) -> bool {
    stable_number(lon_nan) && stable_number(lat_nan)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!null && stable),
))]
pub(crate) fn stable_member(null: bool, stable: bool) -> bool {
    stable && !null
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (place && id),
))]
pub(crate) fn same_address(place: bool, id: bool) -> bool {
    place && id
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (table && source),
))]
pub(crate) fn source_allowed(table: bool, source: bool) -> bool {
    table && source
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (edit == Edit::Delete || edit == Edit::Put(true)),
))]
pub(crate) fn clear_action(edit: Edit) -> bool {
    match edit {
        Edit::Put(clear) => clear,
        Edit::Delete => true,
        Edit::Other => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == selected(table, place, projection),
))]
pub(crate) fn selection_allowed(table: bool, place: bool, projection: bool) -> bool {
    projection && table && place
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bound(shape, clear),
))]
pub(crate) fn bindable(shape: bool, clear: bool) -> bool {
    clear && shape
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (clear && (!full || conforms)),
))]
pub(crate) fn source_image(clear: bool, full: bool, conforms: bool) -> bool {
    clear && (!full || conforms)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (source && prior && (edit == Edit::Delete || edit == Edit::Put(true))),
))]
pub(crate) fn clear_edit(source: bool, prior: bool, edit: Edit) -> bool {
    source && prior && clear_action(edit)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (shape && clear && stable),
))]
pub(crate) fn digest_allowed(shape: bool, clear: bool, stable: bool) -> bool {
    bindable(shape, clear) && stable
}
