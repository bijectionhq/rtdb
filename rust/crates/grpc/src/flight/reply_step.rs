//! Length admission and the final bytes field of an uncompressed Flight reply.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum TooLarge {
    Limit,
    Wire,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if len > limit { Err(TooLarge::Limit) }
        else if len > u32::MAX { Err(TooLarge::Wire) }
        else { Ok(len as u32) },
))]
pub(crate) fn wire_length(len: usize, limit: usize) -> Result<u32, TooLarge> {
    if len > limit {
        Err(TooLarge::Limit)
    } else if len > u32::MAX as usize {
        Err(TooLarge::Wire)
    } else {
        Ok(len as u32)
    }
}

pub(crate) enum Tail {
    Body,
    Metadata,
    Header,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if body > 0 { Tail::Body }
        else if metadata > 0 { Tail::Metadata }
        else { Tail::Header },
))]
pub(crate) fn last_field(body: usize, metadata: usize) -> Tail {
    if body != 0 {
        Tail::Body
    } else if metadata != 0 {
        Tail::Metadata
    } else {
        Tail::Header
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if tail <= len && len - tail + 5 <= usize::MAX {
        Some((len - tail + 5) as usize)
    } else { None },
))]
pub(crate) fn prefix_size(len: usize, tail: usize) -> Option<usize> {
    match len.checked_sub(tail) {
        Some(rest) => rest.checked_add(5),
        None => None,
    }
}
