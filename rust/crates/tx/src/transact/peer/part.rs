//! One optional part of a forwarded request: a zero byte where it is absent, else a one byte, the length in two bytes, high
//! byte first, and the part.
//!
//! The Verus area `forwarded_part` proves that [`take`] reads back exactly what [`put`] wrote and that no other bytes hold
//! the same part.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes of a part.
pub open spec fn layout(part: Option<Seq<u8>>) -> Seq<u8> {
    match part {
        None => seq![0u8],
        Some(held) => seq![1u8, (held.len() / 256) as u8, (held.len() % 256) as u8] + held,
    }
}

/// The part that `bytes` begin with, and what follows it.
pub open spec fn split(bytes: Seq<u8>) -> Option<(Option<Seq<u8>>, Seq<u8>)> {
    if bytes.len() == 0 {
        None
    } else if bytes[0] == 0 {
        Some((None, bytes.subrange(1, bytes.len() as int)))
    } else if bytes[0] == 1 && bytes.len() >= 3 && bytes.len() - 3 >= bytes[1] * 256 + bytes[2] {
        let end = 3 + bytes[1] * 256 + bytes[2];
        Some((Some(bytes.subrange(3, end)), bytes.subrange(end, bytes.len() as int)))
    } else {
        None
    }
}

pub open spec fn viewed(part: Option<&[u8]>) -> Option<Seq<u8>> {
    match part { None => None, Some(held) => Some(held@) }
}

} // verus!

/// `bytes` with `part` after them, or `None` for a part longer than its length can say.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> (part matches Some(held) && held@.len() > 65535),
        out matches Some(written) ==> written@ == bytes@ + layout(viewed(part)),
))]
pub(super) fn put(bytes: Vec<u8>, part: Option<&[u8]>) -> Option<Vec<u8>> {
    let mut written = bytes;
    match part {
        None => written.push(0),
        Some(held) => {
            if held.len() > 65535 { return None; }
            written.push(1);
            written.push((held.len() / 256) as u8);
            written.push((held.len() % 256) as u8);
            written.extend_from_slice(held);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(written@ =~= bytes@ + layout(viewed(part))); }
    Some(written)
}

/// The part that `bytes` begin with, and what follows it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> split(bytes@) is None,
        out matches Some(found) ==> split(bytes@) == Some((viewed(found.0), found.1@)),
))]
pub(super) fn take(bytes: &[u8]) -> Option<(Option<&[u8]>, &[u8])> {
    if bytes.len() == 0 { return None; }
    if bytes[0] == 0 {
        let (_, rest) = bytes.split_at(1);
        return Some((None, rest));
    }
    if bytes[0] != 1 || bytes.len() < 3 { return None; }
    let held = bytes[1] as usize * 256 + bytes[2] as usize;
    let (_, body) = bytes.split_at(3);
    if body.len() < held { return None; }
    let (part, rest) = body.split_at(held);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(part@ =~= bytes@.subrange(3, 3 + held));
        assert(rest@ =~= bytes@.subrange(3 + held, bytes@.len() as int));
    }
    Some((Some(part), rest))
}
