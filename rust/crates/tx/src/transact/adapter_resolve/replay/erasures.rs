//! Consume exactly one erasure receipt at the original operation index.
#![allow(unexpected_cfgs)]

use rtdb_typed::submit::erasure_at;
use rtdb_value::coord::Version;
#[cfg(verus_keep_ghost)]
use crate::erasure::{fields, wire};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (position.0 > 0 && ordinal <= u32::MAX && ids@.len() > 0
            && ids@[0]@ == wire(position.0, ordinal as u32)),
        out matches Some(rest) ==> rest@ == ids@.skip(1),
))]
pub(super) fn take(ids: &[[u8; 16]], position: Version, ordinal: usize) -> Option<&[[u8; 16]]> {
    let (id, rest) = ids.split_first()?;
    #[cfg(verus_keep_ghost)]
    proof! { fields(position.0, ordinal as u32); }
    let issued = erasure_at(*id, position)?;
    if issued as usize != ordinal { return None; }
    Some(rest)
}
