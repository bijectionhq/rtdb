//! What the status of a refusal says of the object that a request named.
//!
//! `verification/verus/w40_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a refusal says.
#[derive(Clone, Copy)]
pub(crate) enum Meaning {
    Missing,
    BadRange,
    Denied,
    /// The store did not take the request.
    Busy,
    /// Nothing is known but what the store said.
    Remote,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What a status says where a `404` is about the object.
pub(crate) open spec fn meant(status: u16) -> Meaning {
    if status == 404 { Meaning::Missing }
    else if status == 416 { Meaning::BadRange }
    else if status == 401 || status == 403 { Meaning::Denied }
    else if status == 429 || status == 503 { Meaning::Busy }
    else { Meaning::Remote }
}

/// After these a write can have happened, or its container is what is missing.
pub(crate) open spec fn leaves_open(status: u16) -> bool {
    status == 404 || status == 408 || status == 503
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == meant(status)))]
pub(crate) fn meaning(status: u16) -> Meaning {
    match status {
        404 => Meaning::Missing,
        416 => Meaning::BadRange,
        401 | 403 => Meaning::Denied,
        429 | 503 => Meaning::Busy,
        _ => Meaning::Remote,
    }
}

/// Whether the store found nothing under the name of the request.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> status == 404))]
pub(crate) fn is_absent(status: u16) -> bool {
    status == 404
}

/// What a failed read says. `names_object` says that the store itself told a missing object from a missing container.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if status == 404 && !names_object { Meaning::Remote } else { meant(status) },
))]
pub(crate) fn read_meaning(status: u16, names_object: bool) -> Meaning {
    if status == 404 && !names_object { Meaning::Remote } else { meaning(status) }
}

/// What a failed write says.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if leaves_open(status) { Meaning::Remote } else { meant(status) },
))]
pub(crate) fn write_meaning(status: u16) -> Meaning {
    if status == 404 || status == 408 || status == 503 { Meaning::Remote } else { meaning(status) }
}

/// Whether an answer says too little without its body: a `404` leaves open what is missing, and a success is what the body holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (status == 404 || status < 300)))]
pub(crate) fn needs_body(status: u16) -> bool {
    status == 404 || status < 300
}
