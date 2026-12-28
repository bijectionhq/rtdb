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

/// Only a keeper omits the owner group when its certificate is issued.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if pool is Keeper { None } else { Some(name) },
))]
pub(super) fn issued_group(pool: PoolKind, name: &str) -> Option<&str> {
    match pool {
        PoolKind::Keeper => None,
        PoolKind::Control | PoolKind::Ingress | PoolKind::Data => Some(name),
    }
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
            node is None || cluster is None || (!group && access != Some(Access::Keeper)),
        out == Err::<(N, C), PeerFault>(PeerFault::Evidence) <==>
            node is Some && cluster is Some && (group || access == Some(Access::Keeper)) && writer_key,
        out matches Ok((n, c)) ==> node == Some(n) && cluster == Some(c)
            && (group || access == Some(Access::Keeper)) && !writer_key,
))]
pub(super) fn peer_names<N, C>(
    node: Option<N>, cluster: Option<C>, group: bool, access: Option<Access>, writer_key: bool,
) -> Result<(N, C), PeerFault> {
    let present = subject_step::decoded_core_uris_present(
        node.is_some(), cluster.is_some(), group || matches!(access, Some(Access::Keeper)),
    );
    match (node, cluster, present, writer_key) {
        (Some(n), Some(c), true, false) => Ok((n, c)),
        (_, _, true, true) => Err(PeerFault::Evidence),
        _ => Err(PeerFault::Missing),
    }
}

/// A group cannot claim the reserved keeper pool, even with keeper access.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match group {
        None => if access == Some(Access::Keeper) { Some(keepers) } else { None },
        Some(name) => if access != Some(Access::Keeper) && name@ != keepers@ { Some(name) } else { None },
    },
))]
pub(super) fn certified_pool<'a>(group: Option<&'a str>, access: Option<Access>, keepers: &'a str) -> Option<&'a str> {
    match (group, access) {
        (None, Some(Access::Keeper)) => Some(keepers),
        (Some(name), None | Some(Access::Writer | Access::Reader)) => {
            if name == keepers { None } else { Some(name) }
        }
        _ => None,
    }
}

/// A data subject can await a binding during issuance. Its certificate must already name the domain.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Ok::<Placement, PlacementFault>(Placement::Zone) <==> pool is Keeper && zone && !domain,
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
