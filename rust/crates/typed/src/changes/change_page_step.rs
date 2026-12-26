//! Whole-group witnesses and native retained-image charges.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn charged(held: usize, extra: usize) -> usize {
    if held + extra > usize::MAX { usize::MAX } else { (held + extra) as usize }
}

pub open spec fn finished(held: usize, payload: Option<usize>) -> usize {
    match payload {
        Some(size) => charged(held, size),
        None => held,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if count == 0 { None } else { Some(None) },
))]
#[inline]
pub(super) fn whole_entry(count: usize) -> Option<Option<()>> {
    if count > 0 { Some(None) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == charged(held, extra),
))]
#[inline]
pub(super) fn add_bytes(held: usize, extra: usize) -> usize {
    if extra > usize::MAX - held { usize::MAX } else { held + extra }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == charged(schema, name),
))]
#[inline]
pub(super) fn table_bytes(schema: usize, name: usize) -> usize {
    add_bytes(schema, name)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == charged(charged(table, place), id),
))]
#[inline]
pub(super) fn address_bytes(table: usize, place: usize, id: usize) -> usize {
    add_bytes(add_bytes(table, place), id)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == charged(48, transition),
))]
#[inline]
pub(super) fn envelope_bytes(transition: usize) -> usize {
    add_bytes(48, transition)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == charged(envelope, address),
))]
#[inline]
pub(super) fn base_bytes(envelope: usize, address: usize) -> usize {
    add_bytes(envelope, address)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == charged(bytes, image),
))]
#[inline]
pub(super) fn retain_image(bytes: usize, image: usize) -> usize {
    add_bytes(bytes, image)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == finished(retained, payload),
))]
#[inline]
pub(super) fn finish_change(retained: usize, payload: Option<usize>) -> usize {
    match payload {
        Some(size) => add_bytes(retained, size),
        None => retained,
    }
}
