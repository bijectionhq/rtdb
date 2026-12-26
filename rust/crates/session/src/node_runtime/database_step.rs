//! Write admission, optional services and the initial state of an attachment.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Refusal {
    Closed,
    ReadOnly,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Opening {
    pub(crate) attachment: u64,
    pub(crate) submitted: u64,
    pub(crate) fragment: [u8; 16],
    pub(crate) equality: [u8; 16],
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn access(analytical: Option<bool>) -> Result<(), Refusal> {
    match analytical {
        None => Err(Refusal::Closed),
        Some(true) => Err(Refusal::ReadOnly),
        Some(false) => Ok(()),
    }
}

pub open spec fn counters(ticket: u64) -> (u64, u64) { (ticket, 0) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == access(Some(analytical)),
))]
pub(crate) fn writer(analytical: bool) -> Result<(), Refusal> {
    if analytical { Err(Refusal::ReadOnly) } else { Ok(()) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == access(analytical),
))]
pub(crate) fn write_access(analytical: Option<bool>) -> Result<(), Refusal> {
    match analytical {
        None => Err(Refusal::Closed),
        Some(reader) => writer(reader),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match registered { Some(registered_codec) => Ok(registered_codec), None => Err(()) },
))]
pub(crate) fn codec<T>(registered: Option<T>) -> Result<T, ()> {
    match registered { Some(registered_codec) => Ok(registered_codec), None => Err(()) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if observed { Some(counter) } else { None },
))]
pub(crate) fn tracker<T>(counter: T, observed: bool) -> Option<T> {
    if observed { Some(counter) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bytes,
))]
pub(crate) fn retained_bytes(bytes: usize) -> u64 {
    bytes as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == counters(ticket),
))]
pub(crate) fn initial_counters(ticket: u64) -> (u64, u64) {
    (ticket, 0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == placed, out.1 == random,
))]
pub(crate) fn origins(placed: [u8; 16], random: [u8; 16]) -> ([u8; 16], [u8; 16]) {
    (placed, random)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out.attachment, out.submitted) == counters(ticket),
        out.fragment == placed, out.equality == random,
))]
pub(crate) fn opening(ticket: u64, placed: [u8; 16], random: [u8; 16]) -> Opening {
    let (attachment, submitted) = initial_counters(ticket);
    let (fragment, equality) = origins(placed, random);
    Opening { attachment, submitted, fragment, equality }
}
