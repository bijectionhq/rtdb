//! Quarantine evidence framing, register key order and exchange outcomes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Exchange { Written, Kept, Contended, Unsettled }

pub(crate) enum Failure { Contended, Unsettled }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn tagged(present: bool) -> u8 { if present { 1 } else { 0 } }

pub open spec fn held_size(size: Option<usize>) -> Option<u32> {
    match size {
        None => None,
        Some(n) => Some(n as u32),
    }
}

pub open spec fn blocks(active: Option<bool>) -> bool { active == Some(true) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == size as u32,
))]
pub(crate) fn length_word(size: usize) -> u32 {
    size as u32
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == held_size(size),
))]
pub(crate) fn held_length(size: Option<usize>) -> Option<u32> {
    match size {
        Some(n) => Some(length_word(n)),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == tagged(present),
))]
pub(crate) fn held_tag(present: bool) -> u8 {
    if present { 1 } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (genesis as u32, (tagged(held is Some), held_size(held)), sent as u32),
))]
pub(crate) fn evidence_lengths(genesis: usize, held: Option<usize>, sent: usize) -> (u32, (u8, Option<u32>), u32) {
    (length_word(genesis), held_header(held), length_word(sent))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == database, out@[1] == digest,
))]
pub(crate) fn evidence_suffix<T>(database: T, digest: T) -> [T; 2] {
    [database, digest]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !blocks(active),
))]
pub(crate) fn clear(active: Option<bool>) -> bool {
    match active {
        Some(is_active) => !is_active,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (tagged(size is Some), held_size(size)),
))]
pub(crate) fn held_header(size: Option<usize>) -> (u8, Option<u32>) {
    (held_tag(size.is_some()), held_length(size))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Ok <==> (outcome is Written || outcome is Kept),
        out == Err(Failure::Contended) <==> outcome is Contended,
        out == Err(Failure::Unsettled) <==> outcome is Unsettled,
))]
pub(crate) fn recorded(outcome: Exchange) -> Result<(), Failure> {
    match outcome {
        Exchange::Written | Exchange::Kept => Ok(()),
        Exchange::Contended => Err(Failure::Contended),
        Exchange::Unsettled => Err(Failure::Unsettled),
    }
}
