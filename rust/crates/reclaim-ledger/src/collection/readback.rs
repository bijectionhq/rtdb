//! What a register write learns from reading the key again.
//! A proposal is recognised by its exact stored bytes. They carry its
//! own write identity, so another writer's equal register differs.

#![allow(unexpected_cfgs)]

use logkeeper_primitives::{TaggedSettlement, settle_tagged_mutation};
use super::create_doubt::Next;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn seen(bytes: Option<&[u8]>) -> Option<Seq<u8>> {
    match bytes { Some(bytes) => Some(bytes@), None => None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (a@ == b@)))]
fn same_bytes(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() { return false; }
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant a@.len() == b@.len(), i <= a@.len(), forall|j: int| 0 <= j < i ==> a@[j] == b@[j],
        decreases a@.len() - i,
    ))]
    while i < a.len() {
        if a[i] != b[i] { return false; }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(a@ =~= b@); }
    true
}

/// Settle a write whose reply was lost. The register can be replaced
/// and deleted, so only the proposal itself proves the write landed and
/// only the standing predecessor proves it can still land by replacing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if seen(observed) == Some(proposal@) {
        TaggedSettlement::Landed
    } else if predecessor is Some && seen(observed) == seen(predecessor) {
        TaggedSettlement::Resend
    } else {
        TaggedSettlement::Superseded
    },
))]
pub(super) fn settle(predecessor: Option<&[u8]>, proposal: &[u8], observed: Option<&[u8]>) -> TaggedSettlement {
    let own = match observed { Some(held) => same_bytes(held, proposal), None => false };
    let stands = match (predecessor, observed) {
        (Some(prior), Some(held)) => same_bytes(held, prior),
        _ => false,
    };
    settle_tagged_mutation(predecessor.is_none(), true, true, observed.is_some(), own, stands)
}

/// The outer option records a lost reply.
/// Only a write without a predecessor was a create.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> pending == Some(None),
))]
pub(super) fn unanswered_create_step<T>(pending: Option<Option<T>>) -> bool {
    matches!(pending, Some(None))
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) enum Resume<A> {
    Landed(A),
    InFlight,
    Exhausted,
    Decide,
}

/// Only an exact readback returns the saved answer. A standing predecessor or
/// an exhausted create budget ends the attempt without another send.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match prior {
        Some((TaggedSettlement::Landed, answer)) => out == Resume::Landed(answer),
        Some((TaggedSettlement::Resend, _)) => out == Resume::<A>::InFlight,
        _ => out == if next is Unknown { Resume::<A>::Exhausted } else { Resume::<A>::Decide },
    },
))]
pub(super) fn resume<A>(prior: Option<(TaggedSettlement, A)>, next: Next) -> Resume<A> {
    match prior {
        Some((TaggedSettlement::Landed, answer)) => Resume::Landed(answer),
        Some((TaggedSettlement::Resend, _)) => Resume::InFlight,
        None | Some((TaggedSettlement::Lost, _)) | Some((TaggedSettlement::Superseded, _)) => match next {
            Next::Decide => Resume::Decide,
            Next::Unknown => Resume::Exhausted,
        },
    }
}
