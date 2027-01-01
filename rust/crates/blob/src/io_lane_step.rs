//! Capacity, queue admission and virtual time of the shared blob lane.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn left(limit: int, used: int) -> int { if limit > used { limit - used } else { 0 } }
pub open spec fn fits(slots: usize, bytes: u64, charge: u64) -> bool { slots > 0 && charge <= bytes }
pub open spec fn later(a: u128, b: u128) -> u128 { if a < b { b } else { a } }
pub open spec fn capped(bytes: int) -> int { if bytes > u64::MAX { u64::MAX as int } else { bytes } }
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Capacity {
    pub requests: usize,
    pub bytes: u64,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for Capacity {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.requests == 0, out.bytes == 0))]
    fn default() -> Self { Self::new(0, 0) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Capacity {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.requests == requests, out.bytes == bytes,
    ))]
    pub(super) fn new(requests: usize, bytes: u64) -> Self {
        Self { requests, bytes }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.requests == left(self.requests as int, used.requests as int),
        out.bytes == left(self.bytes as int, used.bytes as int),
    ))]
    pub(super) fn remaining(self, used: Self) -> Self {
        Self::new(
            requests_left(self.requests, used.requests),
            bytes_left(self.bytes, used.bytes),
        )
    }

    /// The requester can spend its own reservation, but must leave every other class its unused share.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        class == owner ==> out == self,
        class != owner ==> out.requests == left(self.requests as int, reserved.requests as int),
        class != owner ==> out.bytes == left(self.bytes as int, reserved.bytes as int),
    ))]
    pub(super) fn after_reservation(self, class: usize, owner: usize, reserved: Self) -> Self {
        if owner == class { self } else { self.remaining(reserved) }
    }
}

/// The class pays for every waiter. A deployment pays only for its own requests.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct QueueLoad {
    pub(super) bytes: u64,
    pub(super) deployment: Capacity,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl QueueLoad {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.bytes == charge, out.deployment.requests == 1, out.deployment.bytes == charge,
    ))]
    pub(super) fn incoming(charge: u64) -> Self {
        Self { bytes: charge, deployment: Capacity::new(1, charge) }
    }

    /// None means the incoming request has no deployment to match.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.deployment.requests < usize::MAX,
        ensures
            out.bytes == capped(self.bytes + charge),
            same == Some(true) ==> out.deployment.requests == self.deployment.requests + 1,
            same == Some(true) ==> out.deployment.bytes == capped(self.deployment.bytes + charge),
            same != Some(true) ==> out.deployment == self.deployment,
    ))]
    pub(super) fn including(self, charge: u64, same: Option<bool>) -> Self {
        let deployment = if matches!(same, Some(true)) {
            Capacity::new(self.deployment.requests + 1, queued_bytes(self.deployment.bytes, charge))
        } else {
            self.deployment
        };
        Self { bytes: queued_bytes(self.bytes, charge), deployment }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out <==> (waiting < class_limit && self.bytes <= 2 * maximum
            && self.deployment.requests <= deployment_limit && self.deployment.bytes <= maximum),
    ))]
    pub(super) fn admits(self, waiting: usize, maximum: u64, class_limit: usize, deployment_limit: usize) -> bool {
        queue_fits(waiting, self.bytes, maximum, class_limit)
            && deployment_queue_fits(self.deployment.requests, self.deployment.bytes, maximum, deployment_limit)
    }
}

/// The first eligible request of one class, with its position in that queue.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Head {
    pub(super) finish: u128,
    pub(super) class: usize,
    pub(super) index: usize,
    pub(super) charge: u64,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Head {
    /// Each scan presents at most one head per class. Class priority breaks a finish tie.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if self.finish < other.finish || (self.finish == other.finish && self.class <= other.class) {
            self
        } else { other },
    ))]
    pub(super) fn earlier(self, other: Self) -> Self {
        if other.finish < self.finish || (other.finish == self.finish && other.class < self.class) {
            other
        } else {
            self
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out <==> (used.requests < reserved.requests && self.charge <= left(reserved.bytes as int, used.bytes as int)),
    ))]
    pub(super) fn fits_reserve(&self, reserved: Capacity, used: Capacity) -> bool {
        let spare = reserved.remaining(used);
        has_space(spare.requests, spare.bytes, self.charge)
    }

    /// The earliest head waits while shared capacity lacks room for it. Only a head within its own reserve passes it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if fits { Some(self) } else { reserved },
    ))]
    pub(super) fn or_reserved(self, fits: bool, reserved: Option<Self>) -> Option<Self> {
        if fits { Some(self) } else { reserved }
    }
}

/// A request overtakes no waiter, and starts only within its deployment's share and the free capacity.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (idle && member_fits && space_fits),
))]
pub(super) fn starts_now(idle: bool, member_fits: bool, space_fits: bool) -> bool {
    idle && member_fits && space_fits
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == left(limit as int, used as int),
))]
pub(crate) fn requests_left(limit: usize, used: usize) -> usize {
    if used < limit { limit - used } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == left(limit as int, used as int),
))]
pub(crate) fn bytes_left(limit: u64, used: u64) -> u64 {
    if limit <= used { 0 } else { limit - used }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if bytes <= maximum { bytes } else { maximum },
))]
pub(crate) fn charge(bytes: u64, maximum: u64) -> u64 {
    if bytes > maximum { maximum } else { bytes }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(bytes + charge),
))]
pub(crate) fn queued_bytes(bytes: u64, charge: u64) -> u64 {
    if charge > u64::MAX - bytes { u64::MAX } else { bytes + charge }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(2 * maximum),
))]
pub(crate) fn queue_limit(maximum: u64) -> u64 {
    queued_bytes(maximum, maximum)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (waiting < limit && bytes <= 2 * maximum),
))]
pub(crate) fn queue_fits(waiting: usize, bytes: u64, maximum: u64, limit: usize) -> bool {
    waiting < limit && bytes <= queue_limit(maximum)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (requests <= limit && bytes <= maximum),
))]
pub(crate) fn deployment_queue_fits(requests: usize, bytes: u64, maximum: u64, limit: usize) -> bool {
    requests <= limit && bytes <= maximum
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (active is None || active->0 < (capacity + 1) / 2),
))]
pub(crate) fn active_fits(active: Option<usize>, capacity: usize) -> bool {
    match active {
        None => true,
        Some(count) => count < capacity / 2 + capacity % 2,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> fits(requests, bytes, charge),
))]
pub(crate) fn has_space(requests: usize, bytes: u64, charge: u64) -> bool {
    requests != 0 && charge <= bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == later(finish, arrival),
))]
pub(crate) fn start_time(finish: u128, arrival: u128) -> u128 {
    if finish > arrival { finish } else { arrival }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == later(time, start),
))]
pub(crate) fn advance(time: u128, start: u128) -> u128 {
    if time < start { start } else { time }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if bytes < minimum { minimum } else { bytes },
))]
pub(crate) fn cost(bytes: u64, minimum: u64) -> u64 {
    if bytes < minimum { minimum } else { bytes }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start + service <= u128::MAX,
    ensures out == start + service,
))]
pub(crate) fn finish_time(start: u128, service: u128) -> u128 {
    start + service
}
