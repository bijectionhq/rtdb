//! The caller label and the restore named by a drop. Verus area `w21_c07_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a label of `bytes` is kept. One at the limit still is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> bytes <= limit))]
pub(crate) fn label_fits(bytes: usize, limit: usize) -> bool {
    bytes <= limit
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: control_settlement = RTDB.Cell.Settlement.dropOver
pub(super) open spec fn drop_over(named: Option<[u8; 32]>, hidden: Option<[u8; 32]>) -> bool {
    named == hidden
}
}

/// A refusal tells the caller which restore currently hides the head, including when it has gone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> drop_over(named, hidden),
    out matches Err(current) ==> current == hidden,
))]
pub(super) fn check_restore(named: Option<[u8; 32]>, hidden: Option<[u8; 32]>) -> Result<(), Option<[u8; 32]>> {
    if named == hidden { Ok(()) } else { Err(hidden) }
}
