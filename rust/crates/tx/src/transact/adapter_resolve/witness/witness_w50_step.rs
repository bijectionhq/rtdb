#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn reads_images_spec(selection: bool, row_scope: bool) -> bool {
    !(!selection && !row_scope)
}

pub(super) open spec fn recheck_group_spec(moving: bool, kept: bool) -> bool {
    !(!moving || !kept)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == reads_images_spec(selection, row_scope),
))]
pub(super) fn reads_images(selection: bool, row_scope: bool) -> bool {
    selection || row_scope
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == recheck_group_spec(moving, kept),
))]
pub(super) fn recheck_group(moving: bool, kept: bool) -> bool {
    moving && kept
}
