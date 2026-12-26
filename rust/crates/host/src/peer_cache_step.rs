//! What a request and an answer between two peer caches may be.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the first byte of an answer says.
pub enum Answered {
    Miss,
    Hit,
    Unknown,
}

/// How the stated length of an answer fits the request.
pub enum Stated {
    Fits,
    TooLarge,
    /// The length that the range has.
    Mismatch(u64),
}

/// What a request takes from the cache.
pub enum Asked {
    Nothing,
    Whole,
    Part,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn whole(start: u64, end: u64) -> bool {
    start == 0 && end == u64::MAX
}

pub open spec fn tagged(hit: bool) -> u8 {
    if hit { 1 } else { 0 }
}

pub open spec fn known(tag: u8) -> Answered {
    if tag == 0 { Answered::Miss } else if tag == 1 { Answered::Hit } else { Answered::Unknown }
}

pub open spec fn key_taken(bytes: int, limit: int) -> bool {
    bytes <= limit
}

pub open spec fn serves(admitted: bool, start: u64, end: u64, limit: u64) -> Asked {
    if !admitted { Asked::Nothing }
    else if whole(start, end) { Asked::Whole }
    else if start < end && end - start <= limit { Asked::Part }
    else { Asked::Nothing }
}

pub open spec fn fits(stated: u32, maximum: int, start: u64, end: u64) -> bool {
    stated <= maximum && (whole(start, end) || stated == end - start)
}
}

/// The length of a key as the frame states it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> key_taken(bytes as int, limit as int) && bytes <= u32::MAX,
        out matches Some(length) ==> length == bytes,
))]
pub(crate) fn key_length(bytes: usize, limit: usize) -> Option<u32> {
    if bytes <= limit && bytes <= 0xffff_ffff { Some(bytes as u32) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> key_taken(stated as int, limit as int),
))]
pub(crate) fn key_fits(stated: u32, limit: usize) -> bool {
    stated as usize <= limit
}

/// The length of the key, the key and the two ends of the range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires key <= 0xffff,
    ensures out == 4 + key + 8 + 8,
))]
pub(crate) fn request_bytes(key: usize) -> usize {
    4 + key + 16
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == tagged(hit),
))]
pub(crate) fn answer_tag(hit: bool) -> u8 {
    if !hit { 0 } else { 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == known(tag),
))]
pub(crate) fn answered(tag: u8) -> Answered {
    match tag {
        0 => Answered::Miss,
        1 => Answered::Hit,
        _ => Answered::Unknown,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> whole(start, end),
))]
fn is_whole(start: u64, end: u64) -> bool {
    end == u64::MAX && start == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Fits <==> fits(stated, maximum as int, start, end),
        out is TooLarge <==> stated > maximum,
        out matches Stated::Mismatch(wanted) ==> wanted == (if start <= end { end - start } else { 0 }),
))]
pub(crate) fn stated_length(stated: u32, maximum: usize, start: u64, end: u64) -> Stated {
    if stated as usize > maximum {
        return Stated::TooLarge;
    }
    if is_whole(start, end) {
        return Stated::Fits;
    }
    if start > end {
        return Stated::Mismatch(0);
    }
    let wanted = end - start;
    if stated as u64 == wanted { Stated::Fits } else { Stated::Mismatch(wanted) }
}

/// A process that left the pool still has a certificate. It is told nothing, not even that.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == serves(admitted, start, end, limit),
))]
pub(crate) fn asked(admitted: bool, start: u64, end: u64, limit: u64) -> Asked {
    if !admitted {
        Asked::Nothing
    } else if is_whole(start, end) {
        Asked::Whole
    } else if start < end && end - start <= limit {
        Asked::Part
    } else {
        Asked::Nothing
    }
}

/// Whether a peer keeps one more idle channel.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> idle < limit,
))]
pub(crate) fn keeps_channel(idle: usize, limit: usize) -> bool {
    limit > idle
}
