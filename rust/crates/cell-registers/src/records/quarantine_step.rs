//! Quarantine evidence, register key order and exchange outcomes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Exchange { Written, Kept, Contended, Unsettled }

pub(crate) enum Failure { Contended, Unsettled }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn blocks(active: Option<bool>) -> bool { active == Some(true) }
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
