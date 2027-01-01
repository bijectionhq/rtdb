//! Which settings of the configuration document stand together, and what holds where one is absent.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a node does with pgwire.
#[derive(Clone, Copy)]
pub enum PgwireStand {
    /// The node serves it under the settings of its engine.
    Served,
    /// The node serves none.
    Off,
    /// The node serves none, and its engine has settings for it.
    Contradicted,
}

/// What stands of the developer listener of a node.
#[derive(Clone, Copy)]
pub enum LocalStand {
    /// The document names none.
    Absent,
    /// Only a local deployment serves one.
    Foreign,
    /// It serves pgwire for a node that serves none.
    WithoutPgwire,
    /// The node serves it.
    Served,
}

/// Whether one local process can run Control and a node.
#[derive(Clone, Copy)]
pub enum CombinedStand {
    /// It can.
    Stands,
    /// The deployment is not a local one.
    Remote,
    /// The identity of Control is not named by absolute paths.
    RelativeIdentity,
}

#[cfg(verus_keep_ghost)]
verus! {
/// A listener of a local cell stays on the machine.
pub open spec fn stays_local(local: bool, loopback: bool) -> bool { local ==> loopback }

pub open spec fn listener_stand(named: bool, local: bool, pgwire: bool, served: bool) -> LocalStand {
    if !named { LocalStand::Absent }
    else if !local { LocalStand::Foreign }
    else if pgwire && !served { LocalStand::WithoutPgwire }
    else { LocalStand::Served }
}
}

/// The setting of the document, or what stands without it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match given { Some(setting) => setting, None => standing },
))]
pub(super) fn chosen<T>(given: Option<T>, standing: T) -> T {
    match given {
        Some(setting) => setting,
        None => standing,
    }
}

/// Whether a process may listen at an address.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == stays_local(local, loopback),
))]
pub(super) fn may_listen(local: bool, loopback: bool) -> bool {
    !local || loopback
}

/// Whether a process may advertise a host of its own. A local one is reached at its loopback address.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !(local && named),
))]
pub(super) fn may_advertise(local: bool, named: bool) -> bool {
    !local || !named
}

/// Whether two listeners of one process take the same port. Port zero takes a free one each time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (port != 0 && same),
))]
pub(super) fn collide(port: u16, same: bool) -> bool {
    port != 0 && same
}

/// Whether a part of a combined process names a probe, which only the whole process may.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (node || control),
))]
pub(super) fn part_names_probe(node: bool, control: bool) -> bool {
    node || control
}

/// What a node does with pgwire.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Served <==> served, out is Contradicted <==> !served && configured,
))]
pub(super) fn pgwire_stand(served: bool, configured: bool) -> PgwireStand {
    if served {
        PgwireStand::Served
    } else if configured {
        PgwireStand::Contradicted
    } else {
        PgwireStand::Off
    }
}

/// What stands of the developer listener. `pgwire` says that it names an address for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == listener_stand(named, local, pgwire, served),
))]
pub(super) fn local_stand(named: bool, local: bool, pgwire: bool, served: bool) -> LocalStand {
    if !named {
        LocalStand::Absent
    } else if !local {
        LocalStand::Foreign
    } else if pgwire && !served {
        LocalStand::WithoutPgwire
    } else {
        LocalStand::Served
    }
}

/// Whether one local process can run Control and a node.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Remote <==> !local, out is Stands <==> local && certificate && private_key,
))]
pub(super) fn combined(local: bool, certificate: bool, private_key: bool) -> CombinedStand {
    if !local {
        CombinedStand::Remote
    } else if certificate && private_key {
        CombinedStand::Stands
    } else {
        CombinedStand::RelativeIdentity
    }
}

/// The seconds that a node drains within where the deployment does not leave it the time of the host.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if local { Some(5u64) } else { None },
))]
pub(super) fn short_drain(local: bool) -> Option<u64> {
    if local { Some(5) } else { None }
}

/// Only roles that read sealed units carry a cache destination.
pub(super) enum NvmeRole<T> {
    Node(T),
    Worker(T),
    Follower(T),
    Ingress,
    Control,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match role {
        NvmeRole::Node(target) => Some(target),
        NvmeRole::Worker(target) => Some(target),
        NvmeRole::Follower(target) => Some(target),
        NvmeRole::Ingress => None,
        NvmeRole::Control => None,
    },
))]
pub(super) fn nvme_target<T>(role: NvmeRole<T>) -> Option<T> {
    match role {
        NvmeRole::Node(target) => Some(target),
        NvmeRole::Worker(target) => Some(target),
        NvmeRole::Follower(target) => Some(target),
        NvmeRole::Ingress | NvmeRole::Control => None,
    }
}

/// Whether a worker takes the disk cache of the document. The settings of its engine go first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!configured && named),
))]
pub(super) fn takes_cache(configured: bool, named: bool) -> bool {
    !configured && named
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if combined { None } else { Some(control) },
))]
pub(super) fn single_control<T>(control: T, combined: bool) -> Option<T> {
    if combined { None } else { Some(control) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match parsed { Some(Ok(ip)) => Some(ip), _ => None },
))]
pub(super) fn literal_host<T, E>(parsed: Option<Result<T, E>>) -> Option<T> {
    match parsed {
        Some(Ok(ip)) => Some(ip),
        Some(Err(_)) | None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (seconds > 0 || nanos > 0),
))]
pub(super) fn erasure_bound(seconds: u64, nanos: u32) -> bool {
    seconds != 0 || nanos != 0
}
