//! Checkpoint admission, archive membership and the newest run covered by a restore marker.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn under(through: u64, marker: u64) -> bool { through <= marker }

pub(super) open spec fn latest(held: u64, found: u64) -> u64 {
    if held < found { found } else { held }
}

pub(super) open spec fn nonempty(count: usize) -> bool { count > 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> nonempty(tables),
))]
pub(super) fn has_tables(tables: usize) -> bool {
    tables != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> nonempty(manifests),
))]
pub(super) fn has_manifests(manifests: usize) -> bool {
    manifests != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if nonempty(count) { Some(root) } else { None },
))]
pub(super) fn retained<T>(count: usize, root: T) -> Option<T> {
    if has_manifests(count) { Some(root) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> under(through, marker),
))]
pub(super) fn covered(through: u64, marker: u64) -> bool {
    through <= marker
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == latest(held, found),
))]
pub(super) fn newest(held: u64, found: u64) -> u64 {
    if found > held { found } else { held }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (schema > 0 && table > 0),
))]
pub(super) fn named_table(schema: usize, table: usize) -> bool {
    schema != 0 && table != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> previous is None,
))]
pub(super) fn first_entry<T>(previous: Option<T>) -> bool {
    match previous { None => true, Some(_) => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match root { Some(found) => Ok(found), None => Err(()) }),
))]
pub(super) fn replacement_target<T>(root: Option<T>) -> Result<T, ()> {
    match root { Some(found) => Ok(found), None => Err(()) }
}
