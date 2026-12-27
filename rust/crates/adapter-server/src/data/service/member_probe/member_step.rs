//! Who reads a member of a family, from which seat, and which reply answers. Verus area `family_member`.
//!
//! A probe stands on one authority: a delegation that the pool of the caller signed.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A descendant probe is tied to a parent request and names at least one binding.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> digest == 32 && bindings > 0,
))]
pub(super) fn probe_shape(digest: usize, bindings: usize) -> bool {
    digest == 32 && bindings != 0
}

/// Keep every result in the order received, or refuse before pairing any result with a request.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> results@.len() == asked,
    out matches Some(batch) ==> batch@ == results@,
))]
pub(super) fn probe_results<T>(results: Vec<T>, asked: usize) -> Option<Vec<T>> {
    if results.len() == asked { Some(results) } else { None }
}

/// The first live binding sets the basis. Every subsequent live binding must agree.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if prior_agrees == Some(false) { None } else { Some(observed) },
))]
pub(super) fn probe_basis<B>(prior_agrees: Option<bool>, observed: B) -> Option<B> {
    match prior_agrees {
        Some(false) => None,
        None | Some(true) => Some(observed),
    }
}

/// A live unit carries its issue version and an issuer carries its observed version, including zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (identity, Some(version))))]
pub(super) fn write_probe_point<T>(identity: T, version: u64) -> (T, Option<u64>) {
    (identity, Some(version))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> identity is Some && version is Some,
    out matches Some(point) ==> identity == Some(point.0) && version == Some(point.1),
))]
pub(super) fn read_probe_point<T>(identity: Option<T>, version: Option<u64>) -> Option<(T, u64)> {
    match (identity, version) {
        (Some(id), Some(at)) => Some((id, at)),
        (None, _) | (_, None) => None,
    }
}

/// A successful RPC cannot release its reply without a live delivery cutoff.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if live == Some(true) { Some(reply) } else { None },
))]
pub(super) fn release_probe<T>(live: Option<bool>, reply: T) -> Option<T> {
    match live {
        Some(true) => Some(reply),
        None | Some(false) => None,
    }
}

/// Keep the unit decoded from the reply only if it names the requested incarnation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (unit matches Some((_, true))) && issued is Some,
    out matches Some(point) ==> unit == Some((point.0, true)) && issued == Some(point.1),
))]
pub(super) fn read_live_point<T>(unit: Option<(T, bool)>, issued: Option<u64>) -> Option<(T, u64)> {
    match unit {
        Some((identity, true)) => read_probe_point(Some(identity), issued),
        Some((_, false)) | None => None,
    }
}

/// Whom a delegation reads for. The pool signature vouches for an account. Without one it is the holder of the chain.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum DelegateActor {
    Account,
    OfChain,
    /// The delegation names no account, and its chain has no holder.
    Nobody,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (of_pool && holds_right && !(actor is Nobody))))]
pub(super) fn admits_delegate(of_pool: bool, holds_right: bool, actor: DelegateActor) -> bool {
    of_pool && holds_right && match actor {
        DelegateActor::Account | DelegateActor::OfChain => true,
        DelegateActor::Nobody => false,
    }
}

/// Where a member is open.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Seat {
    Here,
    /// A peer of the pool serves the writer.
    AtPeer,
    /// No writer is open, and this node reads the stored head.
    Dormant,
}

/// Whether the member may be read from the seat. A call that a peer sent goes no further, and it reads no stored head: the
/// peer sent it to the writer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (seat is Here || !through_peer),
))]
pub(super) fn reads_at(seat: Seat, through_peer: bool) -> bool {
    match seat {
        Seat::Here => true,
        Seat::AtPeer | Seat::Dormant => !through_peer,
    }
}
