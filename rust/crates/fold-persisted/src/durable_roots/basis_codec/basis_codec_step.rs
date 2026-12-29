//! The tag before a stored basis, and which bases may have bytes behind it.
//!
//! `verification/verus/w39_c09_steps` mounts this file and `rust/crates/fold-persisted` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A basis that a root object may state.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Stated {
    Empty,
    Own,
    Fork,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn tag(stated: Stated) -> u8 {
    match stated { Stated::Empty => 0, Stated::Own => 1, Stated::Fork => 2 }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == tag(stated)))]
pub(super) fn tag_of(stated: Stated) -> u8 {
    match stated {
        Stated::Empty => 0,
        Stated::Own => 1,
        Stated::Fork => 2,
    }
}

/// The bytes of one cut: a database, a position and a digest.
pub(super) const CUT_BYTES: usize = 56;

/// The basis whose tag is `found`, with `rest` bytes behind it. The empty one has none, and the others have one cut. None for bytes that state no basis.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> found <= 2 && rest == if found == 0 { 0 } else { CUT_BYTES },
    out matches Some(stated) ==> tag(stated) == found,
))]
pub(super) fn stated_by(found: u8, rest: usize) -> Option<Stated> {
    match found {
        0 => if rest == 0 { Some(Stated::Empty) } else { None },
        1 => if rest == CUT_BYTES { Some(Stated::Own) } else { None },
        2 => if rest == CUT_BYTES { Some(Stated::Fork) } else { None },
        _ => None,
    }
}

/// The database, big-endian log position and digest occupy the whole payload.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> bytes@.len() == 56,
    out matches Some(parts) ==> {
        &&& parts.0@ =~= bytes@.subrange(0, 16)
        &&& parts.1@ =~= bytes@.subrange(16, 24)
        &&& parts.2@ =~= bytes@.subrange(24, 56)
    },
))]
pub(super) fn cut_fields(bytes: &[u8]) -> Option<(&[u8], &[u8], &[u8])> {
    if bytes.len() != CUT_BYTES { return None; }
    let (prefix, digest) = bytes.split_at(24);
    let (database, through) = prefix.split_at(16);
    Some((database, through, digest))
}
