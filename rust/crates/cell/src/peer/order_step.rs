//! What a node must know of a sender before it does what a request asks for.
//!
//! The certificates were judged before ([`super::ask_step`]). A certificate says what a process is, and only a record that was
//! read says that it still is that now. So every request needs one standing of its sender, and a sender whose standing
//! could not be read has none. The Verus area `peer_order` proves the table.
//!
//! The table judges requests, one for each connection. A stream does not go through it: the relay of a client's session is
//! judged when it opens and lives until the certificate ends, so a node that left the pool keeps the relays that it had.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::ask_step::Asks;

/// How recent the roster entry behind a request of Control has to be.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Seen {
    /// Read for this very request, so a process that has left the roster is refused at once. Whatever changes something or
    /// hands out a key needs this.
    Now,
    /// Read before, while the lease that it stated has not ended. Enough for a read.
    Kept,
}

/// What the records must say of the sender of a request.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Needs {
    /// Nothing: its certificate is enough.
    Certificate,
    /// That it is a live node of the receiver's pool.
    PoolNode,
    /// That it is a live reader of the receiver's pool.
    Reader,
    /// That it is a live node of its own pool, which is another one.
    AskingPool,
    /// That it is a live node of the pool that this cell's recovery is run by.
    Coordinator,
    /// That it is a live Control process.
    Control(Seen),
    /// Nothing that they say helps: a node does not do this for this sender.
    Never,
}

/// What the look at the records found.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Looked {
    Stands,
    /// The sender is not what the request needs, or is it no longer. A look that was not needed says this too.
    Not,
    /// The records could not be read.
    Unread,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What a node asks of a node of its own pool: work on a database that the receiver holds.
pub(super) open spec fn asked_within_a_pool(asks: Asks) -> bool {
    match asks {
        Asks::Read => true,
        Asks::Act { forwarded, .. } => forwarded,
        _ => false,
    }
}

/// What Control orders. Each changes something or hands out a key.
pub(super) open spec fn ordered(asks: Asks) -> bool {
    asks is Act || asks is Recovery || asks is PoolKey
}

} // verus!

/// What a node must know of the sender. `starting` says that the request is one that a reader sends before it can have an
/// entry, and `from_control` that the certificate of the sender names Control.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Certificate <==> asks is KeepClaims && starting,
        out is Reader <==> asks is KeepClaims && !starting,
        out is AskingPool <==> asks is Dues,
        out is Coordinator <==> asks is Image,
        out is PoolNode <==> asks is Handoff || asks is PoolWork || (!from_control && asked_within_a_pool(asks)),
        out == Needs::Control(Seen::Now) <==> from_control && ordered(asks),
        out == Needs::Control(Seen::Kept) <==> from_control && (asks is Read || asks is Roots),
))]
pub(super) fn needs(asks: Asks, starting: bool, from_control: bool) -> Needs {
    match asks {
        // A starting reader has no entry yet, and it only opens the receiver's own served log.
        Asks::KeepClaims => if starting { Needs::Certificate } else { Needs::Reader },
        Asks::Handoff { .. } | Asks::PoolWork => Needs::PoolNode,
        Asks::Dues => Needs::AskingPool,
        Asks::Image => Needs::Coordinator,
        Asks::Act { forwarded, .. } => if from_control {
            Needs::Control(Seen::Now)
        } else if forwarded {
            Needs::PoolNode
        } else {
            Needs::Never
        },
        Asks::Read => if from_control { Needs::Control(Seen::Kept) } else { Needs::PoolNode },
        // The word that the roots rotated only makes this node read them.
        Asks::Roots { .. } => if from_control { Needs::Control(Seen::Kept) } else { Needs::Never },
        Asks::Recovery | Asks::PoolKey => if from_control { Needs::Control(Seen::Now) } else { Needs::Never },
        Asks::Records | Asks::Routes => Needs::Never,
    }
}

/// Whether a node does what was asked, after the look that `needs` names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        needs is Certificate ==> out,
        needs is Never ==> !out,
        !(needs is Certificate) && !(looked is Stands) ==> !out,
        !(needs is Never) && looked is Stands ==> out,
))]
pub(super) fn admitted(needs: Needs, looked: Looked) -> bool {
    match (needs, looked) {
        (Needs::Certificate, _) => true,
        (Needs::Never, _) => false,
        (_, Looked::Stands) => true,
        (_, Looked::Not | Looked::Unread) => false,
    }
}

/// Cap the monotonic lease at the signed wall-clock interval measured before the roster read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    expires <= now ==> out == 0,
    expires > now && expires - now <= i64::MAX ==> out == expires - now,
    expires - now > i64::MAX ==> out == i64::MAX,
))]
pub(super) fn remaining_millis(expires: i64, now: i64) -> u64 {
    let delta = expires as i128 - now as i128;
    if delta <= 0 { 0 } else if delta > i64::MAX as i128 { i64::MAX as u64 } else { delta as u64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> seen is Kept))]
pub(super) fn permits_cache(seen: Seen) -> bool {
    match seen {
        Seen::Now => false,
        Seen::Kept => true,
    }
}

/// Eviction and admission agree at the exact end of a cached entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> elapsed_ns < left_ns))]
pub(super) fn within_lifetime(elapsed_ns: u128, left_ns: u128) -> bool {
    elapsed_ns < left_ns
}
