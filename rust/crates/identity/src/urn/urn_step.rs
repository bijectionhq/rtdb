//! Which names a peer certificate must state in addition to its process role.

use rtdb_identity_records::{
    names_step::{self, Placement},
    pool_role::PoolKind,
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

/// A certificate states each kind of URI at most once, and never without a value.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !empty && !held))]
pub(super) fn named_once(empty: bool, held: bool) -> bool {
    !empty && !held
}

/// A URI outside Logkeeper's namespace still has to pass the process role reader.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !names_step::leads(uri@, prefix@),
))]
#[allow(clippy::indexing_slicing, reason = "The length check bounds the prefix.")]
pub(super) fn outside_namespace(uri: &[u8], prefix: &[u8]) -> bool {
    uri.len() < prefix.len() || !names_step::same(&uri[0..prefix.len()], prefix)
}

/// A peer names one node, cluster and group. Missing names take precedence over a writer key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Err::<(N, C, G), PeerFault>(PeerFault::Missing) <==>
            node is None || cluster is None || group is None,
        out == Err::<(N, C, G), PeerFault>(PeerFault::Evidence) <==>
            node is Some && cluster is Some && group is Some && writer_key,
        out matches Ok((n, c, g)) ==> node == Some(n) && cluster == Some(c)
            && group == Some(g) && !writer_key,
))]
pub(super) fn peer_names<N, C, G>(
    node: Option<N>, cluster: Option<C>, group: Option<G>, writer_key: bool,
) -> Result<(N, C, G), PeerFault> {
    let present = subject_step::decoded_core_uris_present(
        node.is_some(), cluster.is_some(), group.is_some(),
    );
    match (node, cluster, group, present, writer_key) {
        (Some(n), Some(c), Some(g), true, false) => Ok((n, c, g)),
        (_, _, _, true, true) => Err(PeerFault::Evidence),
        _ => Err(PeerFault::Missing),
    }
}

/// A data subject can await a binding during issuance. Its certificate must already name the domain.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Ok::<Placement, PlacementFault>(Placement::Domain) <==> pool is Data && domain && !zone,
        out == Ok::<Placement, PlacementFault>(Placement::Nothing) <==>
            (pool is Control || pool is Ingress) && !domain && !zone,
        out == Err::<Placement, PlacementFault>(PlacementFault::Misplaced) <==>
            zone || (domain && !(pool is Data)),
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

/// Only the first nonempty value fills a URI slot. A refusal leaves the slot intact.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> old(slot).is_none() && vstd::utf8::encode_utf8(value@).len() > 0,
        *final(slot) == if out { Some(value) } else { *old(slot) },
))]
pub(super) fn put_once<'a>(slot: &mut Option<&'a str>, value: &'a str) -> bool {
    if !named_once(value.as_bytes().is_empty(), slot.is_some()) {
        return false;
    }
    *slot = Some(value);
    true
}
