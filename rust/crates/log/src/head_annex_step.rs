//! Annex tags, namespace order and control selection.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn equal_prefix(left: Seq<u8>, right: Seq<u8>, end: int) -> bool {
    forall|i: int| 0 <= i < end ==> #[trigger] left[i] == right[i]
}

// lean-link: neutral_annex
pub open spec fn tag(present: bool) -> u8 {
    if present { 1u8 } else { 0u8 }
}

// lean-link: neutral_annex
pub open spec fn parsed(byte: u8) -> Option<bool> {
    if byte == 0 { Some(false) } else if byte == 1 { Some(true) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == tag(present),
))]
// lean-link: neutral_annex = RTDB.Log.NeutralAnnex.appendTag
pub(crate) fn append_tag(present: bool) -> u8 {
    if present { 1 } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == parsed(byte),
))]
// lean-link: neutral_annex = RTDB.Log.NeutralAnnex.readTag
pub(crate) fn read_tag(byte: u8) -> Option<bool> {
    match byte {
        0 => Some(false),
        1 => Some(true),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= 32,
        out < 32 ==> left@[out as int] != right@[out as int],
        equal_prefix(left@, right@, out as int),
))]
pub(crate) fn first_difference(left: &[u8; 32], right: &[u8; 32]) -> usize {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 32,
            equal_prefix(left@, right@, at as int),
        decreases 32 - at,
    ))]
    while at < 32 {
        if left[at] != right[at] { return at; }
        at += 1;
    }
    at
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (exists|i: int| 0 <= i < 32 && #[trigger] equal_prefix(left@, right@, i) && left@[i] < right@[i]),
))]
pub(crate) fn namespace_before(left: &[u8; 32], right: &[u8; 32]) -> bool {
    let at = first_difference(left, right);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int| 0 <= i < 32 && #[trigger] equal_prefix(left@, right@, i) && left@[i] < right@[i] implies i == at by {
            if i < at { assert(left@[i] == right@[i]); }
            if i > at { assert(left@[at as int] == right@[at as int]); }
        }
    }
    at < 32 && left[at] < right[at]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (stored == requested),
))]
pub(crate) fn selects(stored: u8, requested: u8) -> bool {
    stored == requested
}

/// The namespaces take whole 32-byte words of the remaining bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (count * 32 <= available),
        out matches Some(bytes) ==> bytes == count * 32 && bytes <= available,
))]
pub(crate) fn namespace_bytes(count: u16, available: usize) -> Option<usize> {
    let bytes = count as usize * 32;
    if bytes > available { None } else { Some(bytes) }
}

/// Only the empty control means default Standing.
/// A matching tag with an empty body still has to pass the record decoder.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (control@.len() == 0 || (
            control@.len() >= tag@.len() && control@.take(tag@.len() as int) == tag@
        )),
        (out == Some(None)) == (control@.len() == 0),
        out matches Some(Some(body)) ==> control@ == tag@ + body@ && control@.len() > 0,
))]
pub(crate) fn standing_payload<'a>(control: &'a [u8], tag: &[u8]) -> Option<Option<&'a [u8]>> {
    if control.is_empty() { return Some(None); }
    if control.len() < tag.len() { return None; }
    let (prefix, body) = control.split_at(tag.len());
    let equal = prefix == tag;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(prefix@ =~= control@.take(tag@.len() as int));
        if equal {
            assert(prefix@ =~= tag@);
            assert(control@ =~= tag@ + body@);
        }
        if prefix@ == tag@ { assert(equal); }
    }
    if equal { Some(Some(body)) } else { None }
}
