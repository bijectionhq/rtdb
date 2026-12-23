//! What the cell ingress decides about a call before it knows the answer of the pool.
//!
//! The Verus area `ingress_route` proves over the verb table that no failure of a call that can change state is settled
//! here, that a call goes to another pool only where the pools carry one for another, and that every read of a writer
//! port needs a keeper witness.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::protocol::Verb;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) enum RouteRefusal {
    /// Only an ingress drives the path.
    Private,
    /// The path does not cross pools, so the call may not name a home pool.
    NoHome,
}

/// The pool whose trust the certificate of the client must carry. `crosses`: pools carry the path for one another.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Ok(pool) => !private && match home {
            Some(home) => crosses && *pool == *home,
            None => *pool == *target,
        },
        Err(RouteRefusal::Private) => private,
        Err(RouteRefusal::NoHome) => !private && home is Some && !crosses,
    },
))]
pub(crate) fn authorizing_pool<'a, P>(
    private: bool, crosses: bool, target: &'a P, home: Option<&'a P>,
) -> Result<&'a P, RouteRefusal> {
    if private {
        return Err(RouteRefusal::Private);
    }
    match home {
        Some(home) => if crosses { Ok(home) } else { Err(RouteRefusal::NoHome) },
        None => Ok(target),
    }
}

/// Whether a call that the ingress sent on and lost may have applied. `changes` is `None` for a path with no verb.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (changes != Some(false))))]
pub(crate) fn lost_may_have_applied(changes: Option<bool>) -> bool {
    match changes {
        Some(changes) => changes,
        None => true,
    }
}

/// What a refusal of the ingress says of the retry key of the call. The ingress never compares the receipt of a key.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) enum KeyClaim {
    Unkeyed,
    Unsettled,
    /// The key is unsettled, and this exchange appended nothing.
    Unappended,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Unkeyed == !keyed, out is Unappended == (keyed && !sent),
))]
pub(crate) fn key_claim(keyed: bool, sent: bool) -> KeyClaim {
    if !keyed {
        KeyClaim::Unkeyed
    } else if sent {
        KeyClaim::Unsettled
    } else {
        KeyClaim::Unappended
    }
}

/// A unary read that the port of a writer serves.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) enum WriterRead {
    ReadFences,
    OwnerCounterPage,
    ReadGlobalGenerations,
    WatchIndexCoverage,
    LookupReactionLane,
    LookupReactionLayout,
    ReadRecoveryCertificate,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn read_verb(read: WriterRead) -> Verb {
    match read {
        WriterRead::ReadFences => Verb::ReadFences,
        WriterRead::OwnerCounterPage => Verb::OwnerCounterPage,
        WriterRead::ReadGlobalGenerations => Verb::ReadGlobalGenerations,
        WriterRead::WatchIndexCoverage => Verb::WatchIndexCoverage,
        WriterRead::LookupReactionLane => Verb::LookupReactionLane,
        WriterRead::LookupReactionLayout => Verb::LookupReactionLayout,
        WriterRead::ReadRecoveryCertificate => Verb::ReadRecoveryCertificate,
    }
}

pub(crate) open spec fn witnessed(verb: Verb) -> bool {
    match verb {
        Verb::Read | Verb::PlaceCensus | Verb::PlanJoinOrder | Verb::ReadFences | Verb::OwnerCounterPage
        | Verb::ReadGlobalGenerations | Verb::WatchIndexCoverage | Verb::LookupReactionLane
        | Verb::LookupReactionLayout | Verb::ReadRecoveryCertificate => true,
        _ => false,
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == read_verb(read)))]
pub(crate) fn writer_read_verb(read: WriterRead) -> Verb {
    match read {
        WriterRead::ReadFences => Verb::ReadFences,
        WriterRead::OwnerCounterPage => Verb::OwnerCounterPage,
        WriterRead::ReadGlobalGenerations => Verb::ReadGlobalGenerations,
        WriterRead::WatchIndexCoverage => Verb::WatchIndexCoverage,
        WriterRead::LookupReactionLane => Verb::LookupReactionLane,
        WriterRead::LookupReactionLayout => Verb::LookupReactionLayout,
        WriterRead::ReadRecoveryCertificate => Verb::ReadRecoveryCertificate,
    }
}

/// Whether the ingress gives an answer of `verb` to a client only under the keeper witness that the pool sent with it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == witnessed(verb)))]
pub(crate) fn needs_witness(verb: Verb) -> bool {
    match verb {
        Verb::Read | Verb::PlaceCensus | Verb::PlanJoinOrder | Verb::ReadFences | Verb::OwnerCounterPage
        | Verb::ReadGlobalGenerations | Verb::WatchIndexCoverage | Verb::LookupReactionLane
        | Verb::LookupReactionLayout | Verb::ReadRecoveryCertificate => true,
        _ => false,
    }
}
