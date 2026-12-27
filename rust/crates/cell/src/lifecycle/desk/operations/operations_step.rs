//! What a lifecycle desk decides beside its journals: a loss birth, a placement and the generation of a moved route.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn local_loss(same_cell: bool, declared: bool) -> bool {
    same_cell && declared
}

pub(crate) open spec fn described(domain: bool, class: bool) -> bool {
    domain && class
}

} // verus!

/// Whether a restore receipt names a loss birth of this cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> local_loss(same_cell, declared),
))]
pub(crate) fn names_local_loss(same_cell: bool, declared: bool) -> bool {
    same_cell && declared
}

/// Whether a pool says where its files lie. Without both nothing can be compared with it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> described(domain, class),
))]
pub(crate) fn storage_described(domain: bool, class: bool) -> bool {
    domain && class
}

/// The generation of a moved route. A prepared fork has had no route before, so its move admits none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        admitted matches Some(generation) ==> out == generation,
        admitted is None ==> out == first,
))]
pub(crate) fn moved_generation<G>(admitted: Option<G>, first: G) -> G {
    match admitted {
        Some(generation) => generation,
        None => first,
    }
}

/// The pool held for an attach. A placement that closed after the claim holds nothing, and any other refusal stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        reply matches Ok(pool) ==> out == Ok::<Option<P>, E>(Some(pool)),
        reply is Err && closed ==> out == Ok::<Option<P>, E>(None),
        reply matches Err(error) ==> !closed ==> out == Err::<Option<P>, E>(error),
))]
pub(crate) fn held_placement<P, E>(reply: Result<P, E>, closed: bool) -> Result<Option<P>, E> {
    match reply {
        Ok(pool) => Ok(Some(pool)),
        Err(error) => if closed { Ok(None) } else { Err(error) },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (owner && request),
))]
pub(super) fn owns_reservation(owner: bool, request: bool) -> bool {
    owner && request
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (child && placement),
))]
pub(super) fn published_child(child: bool, placement: bool) -> bool {
    child && placement
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (source && feed),
))]
pub(super) fn attach_birth(source: bool, feed: bool) -> bool {
    source && feed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (source && parent_key && child_key),
))]
pub(super) fn export_matches(source: bool, parent_key: bool, child_key: bool) -> bool {
    source && parent_key && child_key
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (owner && name && audience && export),
))]
pub(super) fn same_binding(owner: bool, name: bool, audience: bool, export: bool) -> bool {
    owner && name && audience && export
}
