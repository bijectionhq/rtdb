//! Which process may ask which of another one of its cell.
//!
//! The certificates of both sides say what they are, and the request says only what it asks for. The Verus area `ask_step`
//! proves what the table below keeps apart: the pools of one cell from each other, the readers from every act, and the
//! relays of Control from everybody else.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the pool of a process is.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PoolOf {
    Data,
    Control,
    Ingress,
    Keepers,
}

/// What a request asks its receiver for.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Asks {
    /// To keep the claims that a reader of the receiver's pool served.
    KeepClaims,
    /// To seal over a head. `by_writer` says that the sender is the writer that the head names.
    Handoff { by_writer: bool },
    /// For work on a database that a node of the receiver's pool holds.
    PoolWork,
    /// For a change of the cell's records, which Control makes for the data pools.
    Records,
    /// To arm a due of the receiver's pool.
    Dues,
    /// To append to the route journal.
    Routes,
    /// To read the roots again at `version`.
    Roots { version: u64 },
    /// For a lifecycle act. `named` says that it names its database, and `forwarded` that a node may pass it on to the
    /// writer of its pool.
    Act { named: bool, forwarded: bool },
    Read,
    /// For recovery work that only Control orders.
    Recovery,
    /// For the newest generation of the pool's key-encryption key, or a new one.
    PoolKey,
    /// For the image of a database, or a new one. The receiver checks further that the sender is the designated pool.
    Image,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What a process that may send acts gets. Neither side is an ingress here.
pub(super) open spec fn actor_may_ask(own: PoolOf, from: PoolOf, same_pool: bool, asks: Asks) -> bool {
    match asks {
        Asks::KeepClaims => false,
        Asks::Handoff { by_writer } => !(own is Control) && same_pool && by_writer,
        Asks::PoolWork => !(own is Control) && same_pool,
        Asks::Records => own is Control && from is Data,
        Asks::Dues => own is Data && from is Data && !same_pool,
        Asks::Routes => own is Control && from is Control,
        Asks::Roots { version } => !(own is Control) && from is Control && version > 0,
        Asks::Act { named, forwarded } => !(own is Control) && named && (from is Control || (same_pool && forwarded)),
        Asks::Read => !(own is Control) && (from is Control || same_pool),
        Asks::Recovery => !(own is Control) && from is Control,
        Asks::PoolKey => own is Data && from is Control,
        Asks::Image => !(own is Control) && from is Data,
    }
}

} // verus!

/// `writes` says that the certificate of `from` lets it send acts at all, and `same_pool` that both are in one pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        own is Ingress || from is Ingress ==> !out,
        !(own is Ingress) && !(from is Ingress) ==> out == (if writes {
            actor_may_ask(own, from, same_pool, asks)
        } else {
            asks is KeepClaims && own is Data && same_pool
        }),
))]
pub(super) fn may_ask(own: PoolOf, from: PoolOf, same_pool: bool, writes: bool, asks: Asks) -> bool {
    let (own_control, own_data) = match own {
        PoolOf::Ingress => return false,
        PoolOf::Control => (true, false),
        PoolOf::Data => (false, true),
        PoolOf::Keepers => (false, false),
    };
    let (from_control, from_data) = match from {
        PoolOf::Ingress => return false,
        PoolOf::Control => (true, false),
        PoolOf::Data => (false, true),
        PoolOf::Keepers => (false, false),
    };
    if !writes {
        return match asks {
            Asks::KeepClaims => own_data && same_pool,
            _ => false,
        };
    }
    match asks {
        Asks::KeepClaims => false,
        Asks::Handoff { by_writer } => !own_control && same_pool && by_writer,
        Asks::PoolWork => !own_control && same_pool,
        Asks::Records => own_control && from_data,
        // A node arms its own pool's dues itself. The receiver proves the right from its own records.
        Asks::Dues => own_data && from_data && !same_pool,
        Asks::Routes => own_control && from_control,
        Asks::Roots { version } => !own_control && from_control && version > 0,
        // Control dispatches any lifecycle act or read. A pool node forwards only acts that a pool hosts, never an
        // operator's repair that Control alone orders, and reads, both to the writer of its own pool.
        Asks::Act { named, forwarded } => !own_control && named && (from_control || (same_pool && forwarded)),
        Asks::Read => !own_control && (from_control || same_pool),
        Asks::Recovery => !own_control && from_control,
        Asks::PoolKey => own_data && from_control,
        Asks::Image => !own_control && from_data,
    }
}
