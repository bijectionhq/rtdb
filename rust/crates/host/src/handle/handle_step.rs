//! What a host handle decides: which process may attach a database, how long a wait for capacity goes on, and what the
//! creation of a database states and answers.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the process behind a handle serves.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Role {
    /// A node with writer tenure.
    Writer,
    /// An analytical reader without tenure.
    Reader,
    /// A process that serves no database.
    NoNode,
}

/// Whether a process attaches a database, or why it does not.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum AttachRuling {
    Attaches,
    NoTenure,
    NoNode,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The process can become the writer of a database.
pub(super) open spec fn has_tenure(role: Role) -> bool { role is Writer }

/// The bytes of a UUID.
pub open spec fn id_length() -> int { 16 }

}

/// The role of a process with this node: `Some(true)` for one that writes, `None` for a process without a node.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        has_tenure(out) <==> writes == Some(true),
        out is Reader <==> writes == Some(false),
        out is NoNode <==> writes is None,
))]
pub(super) fn role_of(writes: Option<bool>) -> Role {
    match writes {
        Some(true) => Role::Writer,
        Some(false) => Role::Reader,
        None => Role::NoNode,
    }
}

/// Only a process with writer tenure attaches a database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Attaches <==> has_tenure(role),
        out is NoTenure <==> role is Reader,
))]
pub(super) fn attach_ruling(role: Role) -> AttachRuling {
    match role {
        Role::Writer => AttachRuling::Attaches,
        Role::Reader => AttachRuling::NoTenure,
        Role::NoNode => AttachRuling::NoNode,
    }
}

/// Whether a wait for capacity goes on: there is none yet, and the membership still tells of changes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (available || !watched),
))]
pub(super) fn keeps_waiting(available: bool, watched: bool) -> bool {
    !available && watched
}

/// Whether a create that ended so looks for the database that another process bound to the name. `refusal` says of a
/// refused create whether the name was taken.
#[cfg_attr(not(feature = "servers"), allow(dead_code))]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> refusal == Some(true)))]
pub(super) fn finds_other(refusal: Option<bool>) -> bool {
    match refusal {
        Some(taken) => taken,
        None => false,
    }
}

#[cfg_attr(not(feature = "servers"), allow(dead_code))]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> length == id_length()))]
fn is_id_length(length: usize) -> bool {
    length == 16
}

/// The id of a created database, where the answer has as many bytes as an id.
#[cfg_attr(not(feature = "servers"), allow(dead_code))]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> bytes@.len() == id_length(),
        out matches Some(id) ==> id@ == bytes@,
))]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(super) fn created_id(bytes: &[u8]) -> Option<[u8; 16]> {
    if !is_id_length(bytes.len()) {
        return None;
    }
    let id = [
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15],
    ];
    #[cfg(verus_keep_ghost)]
    proof! { assert(id@ =~= bytes@); }
    Some(id)
}

/// What an installation states before its digest: the domain, and then the name.
#[cfg_attr(not(feature = "servers"), allow(dead_code))]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == domain@ + name@))]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(super) fn statement(domain: &[u8], name: &[u8]) -> Vec<u8> {
    let mut stated: Vec<u8> = Vec::with_capacity(domain.len());
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= domain@.len(),
            stated@ =~= domain@.take(at as int),
        decreases domain@.len() - at,
    ))]
    while at < domain.len() {
        stated.push(domain[at]);
        at += 1;
    }
    let mut next = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(stated@ =~= domain@ + name@.take(0)); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= name@.len(),
            stated@ =~= domain@ + name@.take(next as int),
        decreases name@.len() - next,
    ))]
    while next < name.len() {
        stated.push(name[next]);
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(stated@ =~= domain@ + name@); }
    stated
}
