//! Canonical request tags and publication intent.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A canonical envelope leaves no reserved prefix in front of the protobuf.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match first { None => true, Some(b) => 0 < b && b < 255 },
))]
pub(super) fn payload_start(first: Option<u8>) -> bool {
    !matches!(first, Some(0 | 0xff))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (encoded@ == logged@),
))]
pub(super) fn canonical_bytes(encoded: &[u8], logged: &[u8]) -> bool {
    let same =
    encoded == logged
    ;
    #[cfg(verus_keep_ghost)]
    proof! {
        if same && encoded@.len() == logged@.len()
            && forall|i: int| 0 <= i < encoded@.len() ==> encoded@[i] == logged@[i]
        {
            assert(encoded@ =~= logged@);
        }
    }
    same
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (!intent || manifest),
))]
pub(crate) fn valid_publication(intent: bool, manifest: bool) -> bool {
    !intent || manifest
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == if second { second_tag } else { first_tag },
))]
pub(crate) fn wire_choice(second: bool, first_tag: i32, second_tag: i32) -> i32 {
    if second { second_tag } else { first_tag }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires first_tag != second_tag,
    ensures
        (out == Some(false)) <==> tag == first_tag,
        (out == Some(true)) <==> tag == second_tag,
        (out is None) <==> (tag != first_tag && tag != second_tag),
))]
pub(crate) fn read_choice(tag: i32, first_tag: i32, second_tag: i32) -> Option<bool> {
    if tag == first_tag { Some(false) }
    else if tag == second_tag { Some(true) }
    else { None }
}
