//! Which names a peer certificate must state in addition to its process role.

use rtdb_identity_records::{
    names_step::{self, Placement},
    pool_role::{Access, PoolKind},
    subject_step,
};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PeerFault {
    Missing,
    Evidence,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PlacementFault {
    Misplaced,
    Unbound,
}

/// Every RTDB cell certificate carries its owner group.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some(name),
))]
pub(super) fn issued_group(_pool: PoolKind, name: &str) -> Option<&str> {
    Some(name)
}

/// A URI outside Logkeeper's namespace still has to pass the process role reader.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !names_step::leads(uri@, prefix@),
))]
#[allow(clippy::indexing_slicing, reason = "The length check bounds the prefix.")]
pub(super) fn outside_namespace(uri: &[u8], prefix: &[u8]) -> bool {
    uri.len() < prefix.len() || !names_step::same(&uri[0..prefix.len()], prefix)
}

/// Missing names take precedence over a writer key, which names an evidence certificate.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Err::<(N, C), PeerFault>(PeerFault::Missing) <==>
            node is None || cluster is None || !group,
        out == Err::<(N, C), PeerFault>(PeerFault::Evidence) <==>
            node is Some && cluster is Some && group && writer_key,
        out matches Ok((n, c)) ==> node == Some(n) && cluster == Some(c)
            && group && !writer_key,
))]
pub(super) fn peer_names<N, C>(
    node: Option<N>, cluster: Option<C>, group: bool, _access: Option<Access>, writer_key: bool,
) -> Result<(N, C), PeerFault> {
    let present = subject_step::decoded_core_uris_present(
        node.is_some(), cluster.is_some(), group,
    );
    match (node, cluster, present, writer_key) {
        (Some(n), Some(c), true, false) => Ok((n, c)),
        (_, _, true, true) => Err(PeerFault::Evidence),
        _ => Err(PeerFault::Missing),
    }
}

/// Every cell certificate carries the group of its pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == group,
))]
pub(super) fn certified_pool<'a>(group: Option<&'a str>, _access: Option<Access>) -> Option<&'a str> {
    group
}

/// A data subject can await a binding during issuance. Its certificate must already name the domain.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Ok::<Placement, PlacementFault>(Placement::Domain) <==> pool is Data && domain && !zone,
        out == Ok::<Placement, PlacementFault>(Placement::Nothing) <==>
            (pool is Control || pool is Ingress) && !domain && !zone,
        out == Err::<Placement, PlacementFault>(PlacementFault::Unbound) <==> pool is Data && !domain && !zone,
))]
pub(super) fn certified_placement(pool: PoolKind, domain: bool, zone: bool) -> Result<Placement, PlacementFault> {
    match names_step::placement(pool, domain, zone) {
        None => Err(PlacementFault::Misplaced),
        Some(place) => {
            if subject_step::certificate_placement_step(matches!(pool, PoolKind::Data), matches!(place, Placement::Nothing)) {
                Ok(place)
            } else {
                Err(PlacementFault::Unbound)
            }
        }
    }
}
