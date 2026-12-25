//! Which process may open which service of another one's peer listener.
//!
//! The certificates of both sides decide it. Whether the sender still is what its certificate says is asked afterwards. The
//! Verus area `peer_opening` proves the table.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::ask_step::PoolOf;

/// What the certificate of the sender says that it is.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Holder {
    /// It may write databases of its pool.
    Member,
    /// It reads its pool and writes nothing.
    Reader,
    /// It carries the calls of clients into the cell.
    Ingress,
    /// Control or a keeper.
    Other,
}

/// What the sender opens.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Opens {
    /// The relay of a client's calls from one node of a pool to another process of it.
    Relay,
    /// The listener for clients, behind the ingress of the cell.
    Clients,
    /// The time of a database whose writer sits idle. `retired` says that the opening names a kind of owner that no longer exists.
    OwnerTime { retired: bool },
}

/// `same_cell` and `same_pool` say where the two certificates place their processes against each other.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        opens is Relay ==> out == (holder is Member && same_pool && !(own is Control)),
        opens is Clients ==> out == (own is Data && same_cell && from is Ingress && holder is Ingress),
        opens is OwnerTime ==> out == (own is Data && same_pool && opens != (Opens::OwnerTime { retired: true })),
))]
pub(super) fn may_open(own: PoolOf, from: PoolOf, same_cell: bool, same_pool: bool, holder: Holder, opens: Opens) -> bool {
    match (opens, own, from, holder) {
        (Opens::Relay, PoolOf::Control, _, _) => false,
        (Opens::Relay, _, _, Holder::Member) => same_pool,
        (Opens::Clients, PoolOf::Data, PoolOf::Ingress, Holder::Ingress) => same_cell,
        (Opens::OwnerTime { retired }, PoolOf::Data, _, _) => same_pool && !retired,
        _ => false,
    }
}
