//! What a ranked seed page may bind, and which changes of a ranked state show.
//!
//! `verification/verus/w29_c17_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a page says of the evidence that the pages before it bound.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Binding {
    /// It is the first page, so its evidence holds from now on.
    Bind,
    /// It repeats what is bound.
    Keep,
    /// It is of another index, so the pages do not belong together.
    Changed,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes of a partner row. The key of a bucket that is there already is not held twice.
pub open spec fn unshared(total: u64, bucket: u64, fanout: usize) -> Option<u64> {
    if fanout == 0 { Some(total) } else if bucket <= total { Some((total - bucket) as u64) } else { None }
}

}

/// Whether a page of another ranking came for an exact spatial leg.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (routed || text),
))]
pub(super) fn page_is_foreign(routed: bool, text: bool) -> bool {
    if routed { true } else { text }
}

/// `same` compares the evidence of a page with the bound one, where some is bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Bind <==> same is None,
        out is Keep <==> same == Some(true),
        out is Changed <==> same == Some(false),
))]
pub(super) fn served_binding(same: Option<bool>) -> Binding {
    match same {
        None => Binding::Bind,
        Some(true) => Binding::Keep,
        Some(false) => Binding::Changed,
    }
}

/// Whether a row is held though its event says that none was there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (absent && held),
))]
pub(super) fn contradicts_absence(absent: bool, held: bool) -> bool {
    held && absent
}

/// Whether a joined page shows a change, of its pairs or of its left side.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (pairs || left),
))]
pub(super) fn output_changed(pairs: bool, left: bool) -> bool {
    if left { true } else { pairs }
}

/// Whether a commit can change which join keys the left side shows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (left_changed && complete),
))]
pub(super) fn reads_visible_keys(left_changed: bool, complete: bool) -> bool {
    complete && left_changed
}

/// Whether some leg of a fusion has a change, once a leg with `changes` was read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (before || changes > 0),
))]
pub(super) fn any_change(before: bool, changes: usize) -> bool {
    before || changes != 0
}

/// Whether a partner row is one that the partner side selects.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (admitted && matched),
))]
pub(super) fn partner_row_is_selected(admitted: bool, matched: bool) -> bool {
    matched && admitted
}

/// What a partner row adds to a side with `fanout` rows under its key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == unshared(total, bucket, fanout),
))]
pub(super) fn without_reused_bucket(total: u64, bucket: u64, fanout: usize) -> Option<u64> {
    if fanout == 0 {
        Some(total)
    } else if bucket <= total {
        Some(total - bucket)
    } else {
        None
    }
}

/// Whether the rows of a leg are held once for several readers: the partner side, or another leg of the same table.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (partner || legs > 1),
))]
pub(super) fn row_is_shared(partner: bool, legs: usize) -> bool {
    if partner { true } else { legs > 1 }
}
