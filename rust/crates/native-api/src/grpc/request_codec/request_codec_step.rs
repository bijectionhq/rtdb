//! What the refusal of a native request says of its retry key, and how it words the fault.
//!
//! `verification/verus/w24_c02_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The native requests whose fields are checked before Prost drops one.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum RequestKind {
    Capabilities,
    Query,
    Changes,
    TxStatus,
    Transact,
}

/// Where a frame failed.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Fault {
    /// The walk over its fields found one that this build does not take. The walk words the refusal itself.
    Field,
    /// Prost could not read it.
    Body,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The requests that only read.
pub(crate) open spec fn only_reads(kind: RequestKind) -> bool {
    kind is Capabilities || kind is Query || kind is Changes
}

}

/// Whether a request names a retry key, which its refusal then leaves unsettled.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !only_reads(kind)))]
pub(crate) fn names_key(kind: RequestKind) -> bool {
    match kind {
        RequestKind::TxStatus | RequestKind::Transact => true,
        RequestKind::Capabilities | RequestKind::Query | RequestKind::Changes => false,
    }
}

/// Whether the refusal has to say that the request is malformed, because the words of the fault do not.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> fault is Body))]
pub(crate) fn needs_words(fault: Fault) -> bool {
    match fault {
        Fault::Field => false,
        Fault::Body => true,
    }
}
