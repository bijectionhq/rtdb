//! The first component of a gRPC method path.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// The name between the first two slashes of a path ends at `end`.
pub(crate) open spec fn ends_service(path: Seq<u8>, end: int) -> bool {
    &&& 1 <= end < path.len()
    &&& path[0] == 47
    &&& path[end] == 47
    &&& forall|i: int| 1 <= i < end ==> #[trigger] path[i] != 47
}
}

/// Where the service of a path ends, which starts behind its first slash.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(end) ==> ends_service(path@, end as int),
    out is None ==> forall|end: int| !ends_service(path@, end),
))]
pub(crate) fn service_end(path: &[u8]) -> Option<usize> {
    if path.len() == 0 || path[0] != 47 {
        return None;
    }
    let mut at = 1usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= at <= path@.len(),
            path@[0] == 47,
            forall|i: int| 1 <= i < at ==> #[trigger] path@[i] != 47,
        decreases path@.len() - at,
    ))]
    while at < path.len() {
        if path[at] == 47 {
            return Some(at);
        }
        at += 1;
    }
    None
}

/// Only an insertion that displaced no service is a fresh registration.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (*previous) is None,
))]
pub(crate) fn fresh_registration<S>(previous: &Option<S>) -> bool {
    previous.is_none()
}

/// The half-open byte range used as the lookup key excludes both slashes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bounds) ==> (bounds.0 == 1 && ends_service(path@, bounds.1 as int)),
    out is None ==> forall|end: int| !ends_service(path@, end),
))]
pub(crate) fn service_bounds(path: &[u8]) -> Option<(usize, usize)> {
    match service_end(path) {
        Some(end) => Some((1, end)),
        None => None,
    }
}
