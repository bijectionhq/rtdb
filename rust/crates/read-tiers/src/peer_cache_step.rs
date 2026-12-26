//! Which peer may be asked, for how many bytes, and which of its answers are taken.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn lesser(one: usize, other: usize) -> usize { if one <= other { one } else { other } }

/// The bytes that a request for a whole object may take: those of the object, or the limit where its length is unknown.
pub open spec fn asked(length: Option<usize>, limit: usize) -> usize {
    match length { Some(length) => length, None => limit }
}

pub open spec fn ranged(start: int, end: int, maximum: int) -> bool { start < end && end - start <= maximum }

pub open spec fn taken(received: usize, maximum: usize, length: Option<usize>) -> bool {
    received <= maximum && (length is None || length == Some(received))
}

/// The bytes still to be reserved once an answer is there.
pub open spec fn unreserved(length: Option<usize>, received: usize) -> Option<usize> {
    if length is Some { None } else { Some(received) }
}

}

/// The permits of the bytes in flight: those of the configuration, as far as a semaphore holds them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lesser(configured, ceiling)))]
pub(crate) fn byte_permits(configured: usize, ceiling: usize) -> usize {
    if configured <= ceiling { configured } else { ceiling }
}

/// The largest object that one request may ask for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lesser(configured, range)))]
pub(crate) fn object_limit(configured: usize, range: usize) -> usize {
    if range < configured { range } else { configured }
}

/// The bytes that a request for a whole object allows. `None` where the object is above the limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> asked(length, limit) <= limit,
    out matches Some(bytes) ==> bytes == asked(length, limit),
))]
pub(crate) fn object_bytes(length: Option<usize>, limit: usize) -> Option<usize> {
    match length {
        Some(length) => if length <= limit { Some(length) } else { None },
        None => Some(limit),
    }
}

/// The length of a range that a peer may be asked for. `None` where it is empty, goes backwards or is too long.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> ranged(start as int, end as int, maximum as int),
    out matches Some(length) ==> length == end - start,
))]
pub(crate) fn range_length(start: u64, end: u64, maximum: usize) -> Option<usize> {
    if end <= start { return None; }
    let length = end - start;
    if length <= maximum as u64 { Some(length as usize) } else { None }
}

/// The permits that a request takes for its bytes. `None` where the semaphore cannot count them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> bytes <= u32::MAX,
    out matches Some(permits) ==> permits == bytes,
))]
pub(crate) fn permits(bytes: usize) -> Option<u32> {
    if bytes <= u32::MAX as usize { Some(bytes as u32) } else { None }
}

/// Whether an answer is what was asked: within its bound, and of the stated length if there is one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> taken(received, maximum, length)))]
pub(crate) fn takes_answer(received: usize, maximum: usize, length: Option<usize>) -> bool {
    received <= maximum && match length { Some(length) => received == length, None => true }
}

/// The bytes to reserve for an answer whose length was unknown when it was asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == unreserved(length, received)))]
pub(crate) fn owed_bytes(length: Option<usize>, received: usize) -> Option<usize> {
    match length { Some(_) => None, None => Some(received) }
}

/// Whether a node of the zone is another one than this.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> node != this))]
pub(crate) fn is_other(node: u128, this: u128) -> bool {
    node != this
}
