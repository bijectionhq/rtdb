//! What a certificate whose chain is verified lets its holder do.
//!
//! The callers compare the names; these steps say which of the answers admit a peer, until when a chain counts, which name
//! an operator can have and which chain takes the place of a process's own. The Verus area `peer_identity` proves this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_identity_records::pool_role::PoolRole;

/// Whether an issued chain can take the place of the one a process presents.
#[derive(Clone, Copy)]
pub(crate) enum Replacement {
    Taken,
    /// It names another process, pool, role or placement.
    OtherNames,
    /// It ends before the chain that it would replace.
    EndsEarlier,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A letter, digit, hyphen or underscore of an operator's name.
pub open spec fn named_with(byte: u8) -> bool {
    97 <= byte <= 122 || 48 <= byte <= 57 || byte == 45 || byte == 95
}

}

/// Whether a verified peer may hold a connection of the Cell protocols. A peer of our own pool needs our storage domain: one that
/// still runs under a certificate from before the pool was bound anew is refused here, for every protocol at once.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_cell && (same_pool ==> same_home))))]
pub(crate) fn may_connect(same_cell: bool, same_pool: bool, same_home: bool) -> bool {
    same_cell && (!same_pool || same_home)
}

/// Whether the peer is a member of the data pool that is asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_pool && data && role is Member)))]
pub(crate) fn is_pool_member(same_pool: bool, data: bool, role: PoolRole) -> bool {
    same_pool && data && matches!(role, PoolRole::Member)
}

/// Whether the peer is the process that the caller chose: its node, and its key where the caller knows one (`same_key`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_node && same_key != Some(false))))]
pub(crate) fn is_chosen(same_node: bool, same_key: Option<bool>) -> bool {
    same_node && !matches!(same_key, Some(false))
}

/// Whether the peer may answer a placed read of the pool that is asked for. `server` says that it was verified as a server.
/// A process of the pool itself takes the answer of any process of its pool, and the ingress only that of a member.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (server && data && asked_pool && (own_pool || (from_ingress && role is Member))),
))]
pub(crate) fn may_answer_reads(server: bool, data: bool, asked_pool: bool, own_pool: bool, from_ingress: bool, role: PoolRole) -> bool {
    server && data && asked_pool && (own_pool || (from_ingress && matches!(role, PoolRole::Member)))
}

/// Whether the peer may answer an RPC that only a serving member answers, given whether it may answer a read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (reads && role is Member)))]
pub(crate) fn may_answer_as_member(reads: bool, role: PoolRole) -> bool {
    reads && matches!(role, PoolRole::Member)
}

/// Whether a client's certificate that counts as ended from `cutoff` on lets it ask a pool that it does or does not grant.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (now < cutoff && granted)))]
pub(crate) fn may_ask_pool(now: i64, cutoff: i64, granted: bool) -> bool { now < cutoff && granted }

/// Whether a chain that ends at `end` is still valid at `now`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (now < end)))]
pub(crate) fn is_valid_until(now: i64, end: i64) -> bool { now < end }

/// The place of the certificate that ends first. A chain counts no longer than that one, and a chain without a certificate
/// has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> ends@.len() == 0,
        out matches Some(first) ==> first < ends@.len() && forall|i: int| 0 <= i < ends@.len() ==> ends@[first as int] <= #[trigger] ends@[i],
))]
pub(crate) fn first_end(ends: &[i64]) -> Option<usize> {
    if ends.len() == 0 {
        return None;
    }
    let mut first = 0;
    let mut at = 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            first < at <= ends@.len(),
            forall|i: int| 0 <= i < at ==> ends@[first as int] <= #[trigger] ends@[i],
        decreases ends@.len() - at,
    ))]
    while at < ends.len() {
        if ends[at] < ends[first] {
            first = at;
        }
        at += 1;
    }
    Some(first)
}

/// Whether an issued chain takes the place of the one a process presents: only under the same names, and only where it does
/// not end earlier.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Taken <==> same_names && next_end >= end,
        out is OtherNames <==> !same_names,
))]
pub(crate) fn replacement(same_names: bool, end: i64, next_end: i64) -> Replacement {
    if !same_names {
        Replacement::OtherNames
    } else if next_end < end {
        Replacement::EndsEarlier
    } else {
        Replacement::Taken
    }
}

/// Whether the bytes spell an operator's name: 1 to 64 lowercase letters, digits, hyphens and underscores.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (1 <= name@.len() <= 64 && forall|i: int| 0 <= i < name@.len() ==> named_with(#[trigger] name@[i])),
))]
pub(crate) fn is_operator_name(name: &[u8]) -> bool {
    if name.len() == 0 || name.len() > 64 {
        return false;
    }
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= name@.len(),
            1 <= name@.len() <= 64,
            forall|i: int| 0 <= i < at ==> named_with(#[trigger] name@[i]),
        decreases name@.len() - at,
    ))]
    while at < name.len() {
        let byte = name[at];
        if !((97 <= byte && byte <= 122) || (48 <= byte && byte <= 57) || byte == 45 || byte == 95) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!named_with(name@[at as int])); }
            return false;
        }
        at += 1;
    }
    true
}
