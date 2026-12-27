//! A finished batch always returns its terminal reply, even without a publication notice.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn describes<T, P, E>(
    reply: T, progress: Result<P, E>, parts: (Option<T>, Option<P>),
) -> bool {
    parts.0 == Some(reply) && parts.1 == match progress {
        Ok(place) => Some(place),
        Err(_) => None,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures describes(reply, progress, out),
))]
pub(super) fn receipt_parts<T, P, E>(reply: T, progress: Result<P, E>) -> (Option<T>, Option<P>) {
    let publication = match progress {
        Ok(place) => Some(place),
        Err(_) => None,
    };
    (Some(reply), publication)
}
