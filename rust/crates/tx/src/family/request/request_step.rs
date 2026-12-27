//! Canonical request tags, fixed-width prefixes and admission accounting.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn tagged(bytes: Seq<u8>, tag: Seq<u8>) -> bool {
    tag.len() <= bytes.len() && bytes.subrange(0, tag.len() as int) == tag
}

pub(crate) open spec fn charge(encoded: usize, admission: usize) -> int {
    if encoded as int + admission as int > usize::MAX as int {
        usize::MAX as int
    } else {
        encoded as int + admission as int
    }
}

} // verus!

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
    encoded == logged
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

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) <==> tagged(bytes@, tag@),
        out matches Some(rest) ==> rest@ == bytes@.subrange(tag@.len() as int, bytes@.len() as int),
))]
pub(crate) fn strip_tag<'a>(bytes: &'a [u8], tag: &[u8]) -> Option<&'a [u8]> {
    if bytes.len() < tag.len() { return None; }
    let (prefix, rest) = bytes.split_at(tag.len());
    if prefix == tag {
        #[cfg(verus_keep_ghost)]
        proof! { assert(prefix@ =~= tag@); }
        Some(rest)
    } else {
        #[cfg(verus_keep_ghost)]
        proof! { assert(prefix@ != tag@); }
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) <==> width <= bytes@.len(),
        out matches Some(pair) ==> pair.0@ == bytes@.subrange(0, width as int)
            && pair.1@ == bytes@.subrange(width as int, bytes@.len() as int),
))]
pub(crate) fn take_field(bytes: &[u8], width: usize) -> Option<(&[u8], &[u8])> {
    if bytes.len() < width { None } else { Some(bytes.split_at(width)) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !tagged(bytes@, tag@) ==> out == Ok((None, bytes)),
        (out is Err) <==> (tagged(bytes@, tag@) && bytes@.len() < tag@.len() + width),
        tagged(bytes@, tag@) ==> (out matches Ok(pair) ==> (pair.0 is Some
            && pair.0->Some_0@.len() == width
            && pair.1@.len() + width + tag@.len() == bytes@.len())),
))]
pub(crate) fn read_stamp<'a>(bytes: &'a [u8], tag: &[u8], width: usize) -> Result<(Option<&'a [u8]>, &'a [u8]), ()> {
    match strip_tag(bytes, tag) {
        None => Ok((None, bytes)),
        Some(rest) => match take_field(rest, width) {
            Some((field, payload)) => Ok((Some(field), payload)),
            None => Err(()),
        },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires tag@.len() + field@.len() + payload@.len() <= usize::MAX,
    ensures
        out@ == (tag@ + field@) + payload@,
))]
pub(crate) fn prepend_stamp(tag: &[u8], field: &[u8], payload: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(tag.len() + field.len() + payload.len());
    bytes.extend_from_slice(tag);
    bytes.extend_from_slice(field);
    bytes.extend_from_slice(payload);
    bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires field is Some ==> tag@.len() + 8 + payload@.len() <= usize::MAX,
    ensures
        field is None ==> out == payload,
        field matches Some(value) ==> out@ == (tag@ + value@) + payload@,
))]
pub(crate) fn custody_payload(tag: &[u8], field: Option<[u8; 8]>, payload: Vec<u8>) -> Vec<u8> {
    match field {
        Some(value) => prepend_stamp(tag, &value, &payload),
        None => payload,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out as int == charge(encoded, admission),
))]
pub(crate) fn admission_total(encoded: usize, admission: usize) -> usize {
    encoded.saturating_add(admission)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out as int == charge(encoded, admission),
))]
pub(crate) fn admission_bytes(encoded: usize, admission: usize) -> u64 {
    admission_total(encoded, admission) as u64
}
