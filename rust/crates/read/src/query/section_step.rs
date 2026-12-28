//! The fixed-width part of a section or strict scan cursor, before the serialized request.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn ahead(index: Option<([u8; 32], [u8; 8])>) -> Seq<u8> {
    match index {
        Some((identity, generation)) => identity@ + generation@,
        None => Seq::empty(),
    }
}

pub open spec fn framed(
    index: Option<([u8; 32], [u8; 8])>, incarnation: [u8; 8], scope: [u8; 32], erasures: [u8; 32],
) -> Seq<u8> {
    ahead(index) + incarnation@ + scope@ + erasures@
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bytes as int <= u64::MAX as int,
    ensures out as int == bytes as int,
))]
pub(crate) fn codec_limit(bytes: usize) -> u64 {
    bytes as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == (if indexed { section@ } else { scan@ }),
))]
pub(crate) fn domain<'a>(indexed: bool, scan: &'a [u8], section: &'a [u8]) -> &'a [u8] {
    if indexed { section } else { scan }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == identity@ + generation@,
))]
pub(crate) fn index_frame(identity: [u8; 32], generation: [u8; 8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(112);
    bytes.extend_from_slice(&identity);
    bytes.extend_from_slice(&generation);
    bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == ahead(index),
        out@.len() == (if index is Some { 40int } else { 0int }),
))]
pub(crate) fn start_frame(index: Option<([u8; 32], [u8; 8])>) -> Vec<u8> {
    match index {
        Some((identity, generation)) => index_frame(identity, generation),
        None => Vec::with_capacity(72),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires frame@.len() == 0 || frame@.len() == 40,
    ensures out@ == frame@ + incarnation@,
))]
pub(crate) fn with_incarnation(frame: Vec<u8>, incarnation: [u8; 8]) -> Vec<u8> {
    let mut bytes = frame;
    bytes.extend_from_slice(&incarnation);
    bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires frame@.len() == 8 || frame@.len() == 48,
    ensures out@ == frame@ + scope@,
))]
pub(crate) fn with_scope(frame: Vec<u8>, scope: [u8; 32]) -> Vec<u8> {
    let mut bytes = frame;
    bytes.extend_from_slice(&scope);
    bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires frame@.len() == 40 || frame@.len() == 80,
    ensures out@ == frame@ + erasures@,
))]
pub(crate) fn with_erasures(frame: Vec<u8>, erasures: [u8; 32]) -> Vec<u8> {
    let mut bytes = frame;
    bytes.extend_from_slice(&erasures);
    bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == framed(index, incarnation, scope, erasures),
        out@.len() == (if index is Some { 112int } else { 72int }),
))]
pub(crate) fn header(
    index: Option<([u8; 32], [u8; 8])>, incarnation: [u8; 8], scope: [u8; 32], erasures: [u8; 32],
) -> Vec<u8> {
    let stamped = with_incarnation(start_frame(index), incarnation);
    let scoped = with_scope(stamped, scope);
    with_erasures(scoped, erasures)
}
