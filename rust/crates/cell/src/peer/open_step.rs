//! Which process may open which service of another one's peer listener.
//!
//! The certificates of both sides decide it. Whether the sender still is what its certificate says is asked afterwards. The
//! Verus area `peer_opening` proves the table.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::ask_step::PoolOf;

/// What the certificate of the sender says that it is.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

/// The ingress must reach the data member named by the route, including its certified writer key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (scope is Data && same_pool && member && same_node && routed == Some(certified)),
))]
pub(super) fn routed_member_step(
    scope: PoolOf, same_pool: bool, member: bool, same_node: bool, routed: Option<[u8; 32]>, certified: [u8; 32],
) -> bool {
    if !matches!(scope, PoolOf::Data) || !same_pool || !member || !same_node { return false; }
    let Some(key) = routed else { return false };
    if key == certified {
        #[cfg(verus_keep_ghost)]
        proof! { assert(key =~= certified); }
        true
    } else {
        false
    }
}

/// A Control request may proceed to the roster recheck only for the selected Control node.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (scope is Control && control_role && same_node),
))]
pub(super) fn control_member_step(scope: PoolOf, control_role: bool, same_node: bool) -> bool {
    matches!(scope, PoolOf::Control) && control_role && same_node
}
