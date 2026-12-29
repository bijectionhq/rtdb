//! Diagnostic role names for providers with and without storage media.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum StorageRole { Node, Worker, Follower }

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum RoutingRole { Ingress, Control }

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Role { Storage(StorageRole), Routing(RoutingRole) }

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn storage_text(role: StorageRole) -> Seq<char> {
    match role {
        StorageRole::Node => "node"@,
        StorageRole::Worker => "worker"@,
        StorageRole::Follower => "follower"@,
    }
}

pub(crate) open spec fn routing_text(role: RoutingRole) -> Seq<char> {
    match role {
        RoutingRole::Ingress => "ingress"@,
        RoutingRole::Control => "control"@,
    }
}

pub(crate) open spec fn text(role: Role) -> Seq<char> {
    match role {
        Role::Storage(storage) => storage_text(storage),
        Role::Routing(routing) => routing_text(routing),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "node"@,
))]
pub(crate) fn node_name() -> &'static str {
    "node"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "worker"@,
))]
pub(crate) fn worker_name() -> &'static str {
    "worker"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "follower"@,
))]
pub(crate) fn follower_name() -> &'static str {
    "follower"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "ingress"@,
))]
pub(crate) fn ingress_name() -> &'static str {
    "ingress"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "control"@,
))]
pub(crate) fn control_name() -> &'static str {
    "control"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == storage_text(role),
))]
pub(crate) fn storage_name(role: StorageRole) -> &'static str {
    match role {
        StorageRole::Node => node_name(),
        StorageRole::Worker => worker_name(),
        StorageRole::Follower => follower_name(),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == routing_text(role),
))]
pub(crate) fn routing_name(role: RoutingRole) -> &'static str {
    match role {
        RoutingRole::Ingress => ingress_name(),
        RoutingRole::Control => control_name(),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == text(role),
))]
pub(crate) fn name(role: Role) -> &'static str {
    match role {
        Role::Storage(storage) => storage_name(storage),
        Role::Routing(routing) => routing_name(routing),
    }
}
