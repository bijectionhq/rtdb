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

/// The kinds of process URI that a certificate can carry in Logkeeper's namespace.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const KINDS: usize = 6;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const NODE: &[u8; 4] = b"node";
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const CLUSTER: &[u8; 7] = b"cluster";
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const GROUP: &[u8; 5] = b"group";
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const DOMAIN: &[u8; 5] = b"scope";
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const ROLE: &[u8; 4] = b"role";
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const WRITER_KEY: &[u8; 10] = b"writer-key";

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn place_of(kind: Seq<u8>) -> Option<usize> {
    if kind == NODE@ { Some(0) }
    else if kind == CLUSTER@ { Some(1) }
    else if kind == GROUP@ { Some(2) }
    else if kind == DOMAIN@ { Some(3) }
    else if kind == ROLE@ { Some(4) }
    else if kind == WRITER_KEY@ { Some(5) }
    else { None }
}

}

/// The place of a kind of process URI, or none for a kind that nobody knows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == place_of(kind@),
        out matches Some(place) ==> place < KINDS,
))]
pub(super) fn kind_place(kind: &[u8]) -> Option<usize> {
    if names_step::same(kind, NODE) { Some(0) }
    else if names_step::same(kind, CLUSTER) { Some(1) }
    else if names_step::same(kind, GROUP) { Some(2) }
    else if names_step::same(kind, DOMAIN) { Some(3) }
    else if names_step::same(kind, ROLE) { Some(4) }
    else if names_step::same(kind, WRITER_KEY) { Some(5) }
    else { None }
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
