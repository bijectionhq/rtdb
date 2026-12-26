//! What the role of a member says of it, and what a statement or a count about members says.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(super) enum Role {
    Node,
    Worker,
    Control,
    Follower,
    AnalyticalReader,
}

/// A role with what its member states of itself. A role that has no such statement states `false`.
#[derive(Clone, Copy)]
pub(super) struct Stated {
    pub(super) role: Role,
    pub(super) draining: bool,
    pub(super) serves_cache: bool,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn draining(stated: Stated) -> bool { stated.draining && !(stated.role is Control) }

pub(super) open spec fn caching(stated: Stated) -> bool { stated.serves_cache && (stated.role is Node || stated.role is Worker) }

pub(super) open spec fn weighed(role: Role) -> bool { !(role is Worker) && !(role is Control) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> role == wanted))]
pub(super) fn same_role(role: Role, wanted: Role) -> bool {
    match (role, wanted) {
        (Role::Node, Role::Node) | (Role::Worker, Role::Worker) | (Role::Control, Role::Control)
        | (Role::Follower, Role::Follower) | (Role::AnalyticalReader, Role::AnalyticalReader) => true,
        _ => false,
    }
}

/// Whether a member leaves its work to others. A control member has none to leave.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> draining(stated)))]
pub(super) fn drains(stated: Stated) -> bool {
    stated.draining && !matches!(stated.role, Role::Control)
}

/// Whether a member serves the cache of its zone. Only a node and a worker can.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> caching(stated),
))]
pub(super) fn serves_cache(stated: Stated) -> bool {
    match stated.role {
        Role::Node | Role::Worker => stated.serves_cache,
        Role::Control | Role::Follower | Role::AnalyticalReader => false,
    }
}

/// Whether placement weighs the load of a member of this role.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> weighed(role)))]
pub(super) fn weighs_load(role: Role) -> bool {
    match role {
        Role::Node | Role::Follower | Role::AnalyticalReader => true,
        Role::Worker | Role::Control => false,
    }
}

/// Whether a member reads the schemas that its work needs, where the work needs any.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> admitted == Some(false)))]
pub(super) fn reads_needed(admitted: Option<bool>) -> bool {
    match admitted { Some(reads) => reads, None => true }
}

/// Whether a statement of `bytes` bytes says something, in one line of at most `most` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !blank && bytes <= most && !controls))]
pub(super) fn statement_fits(blank: bool, bytes: usize, most: usize, controls: bool) -> bool {
    !blank && bytes <= most && !controls
}

/// The shard that the first byte of a digest falls to.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires shards > 0,
    ensures out < shards, out == first as int % shards as int,
))]
pub(super) fn shard_of(first: u8, shards: u16) -> u16 {
    first as u16 % shards
}

/// Whether a census that could be counted misses no member. `missing` is `None` for one that could not.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> missing == Some(0u64)))]
pub(super) fn is_whole(missing: Option<u64>) -> bool {
    match missing { Some(missing) => missing == 0, None => false }
}
