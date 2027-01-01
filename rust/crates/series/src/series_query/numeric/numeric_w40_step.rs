//! The tags, extents and counts of a stored series value, and what its fields cost before they are copied.
//!
//! `verification/verus/w40_c06_steps` mounts this file and `rust/crates/series` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The values that a stored record can hold.
pub(super) enum Stored {
    Null,
    Int64,
    Float64,
    Decimal,
}

/// How a stored frame gives the instants of its samples.
pub(super) enum Spaced {
    Step,
    Offsets,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn tag_of(stored: Stored) -> u8 {
    match stored { Stored::Null => 0, Stored::Int64 => 1, Stored::Float64 => 2, Stored::Decimal => 3 }
}

pub(super) open spec fn spacing_of(spaced: Spaced) -> u8 {
    match spaced { Spaced::Step => 0, Spaced::Offsets => 1 }
}

/// A cost beyond the largest one is the largest one, which no budget admits.
pub(super) open spec fn capped(cost: int) -> int {
    if cost > u64::MAX { u64::MAX as int } else { cost }
}
}

/// The tag under which a value is stored.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == tag_of(stored)))]
pub(super) fn value_tag(stored: Stored) -> u8 {
    match stored {
        Stored::Null => 0,
        Stored::Int64 => 1,
        Stored::Float64 => 2,
        Stored::Decimal => 3,
    }
}

/// The value that a tag announces. A tag that nothing writes announces none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(stored) => tag_of(stored) == tag,
        None => tag > 3,
    },
))]
pub(super) fn tagged_value(tag: u8) -> Option<Stored> {
    if tag == 0 {
        Some(Stored::Null)
    } else if tag == 1 {
        Some(Stored::Int64)
    } else if tag == 2 {
        Some(Stored::Float64)
    } else if tag == 3 {
        Some(Stored::Decimal)
    } else {
        None
    }
}

/// The tag under which a spacing is stored.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == spacing_of(spaced)))]
pub(super) fn spacing_tag(spaced: Spaced) -> u8 {
    match spaced {
        Spaced::Step => 0,
        Spaced::Offsets => 1,
    }
}

/// The spacing that a tag announces.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(spaced) => spacing_of(spaced) == tag,
        None => tag > 1,
    },
))]
pub(super) fn tagged_spacing(tag: u8) -> Option<Spaced> {
    if tag == 0 {
        Some(Spaced::Step)
    } else if tag == 1 {
        Some(Spaced::Offsets)
    } else {
        None
    }
}

/// A length or a count of samples in the two bytes that it is stored in.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(stored) => stored as int == count as int,
        None => count > 0xffff,
    },
))]
pub(super) fn stored_count(count: usize) -> Option<u16> {
    if count <= 0xffff { Some(count as u16) } else { None }
}

/// The payload behind a header, in the four bytes that hold its length.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(payload) => header + payload == len,
        None => len < header || len - header > 0xffff_ffff,
    },
))]
pub(super) fn payload_extent(len: usize, header: usize) -> Option<u32> {
    if len < header {
        return None;
    }
    let payload = len - header;
    if payload <= 0xffff_ffff { Some(payload as u32) } else { None }
}

/// Where the payload behind a header ends, if the stored value reaches that far.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(end) => end == header + payload && end <= stored,
        None => header + payload > stored || header + payload > usize::MAX,
    },
))]
pub(super) fn stored_end(header: usize, payload: usize, stored: u64) -> Option<usize> {
    if payload > usize::MAX - header {
        return None;
    }
    let end = header + payload;
    if end as u64 <= stored { Some(end) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(cost + more)))]
pub(super) fn plus(cost: u64, more: u64) -> u64 {
    if more > u64::MAX - cost { u64::MAX } else { cost + more }
}

/// What `samples` numbers of eight bytes cost.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(8 * samples)))]
pub(super) fn numbers_charge(samples: usize) -> u64 {
    if samples as u64 > 0x1fff_ffff_ffff_ffff { u64::MAX } else { 8 * (samples as u64) }
}

/// What one field of a record costs: its entry and its name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(entry + name)))]
pub(super) fn field_charge(entry: usize, name: usize) -> u64 {
    plus(entry as u64, name as u64)
}

/// What one column of a frame costs: its field, and one number for each sample.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(entry + name + 8 * samples)))]
pub(super) fn column_charge(entry: usize, name: usize, samples: usize) -> u64 {
    plus(field_charge(entry, name), numbers_charge(samples))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if valid { Some((3u8, scale)) } else { None },
))]
pub(super) fn decimal_header(valid: bool, scale: u8) -> Option<(u8, u8)> {
    if valid { Some((value_tag(Stored::Decimal), scale)) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if replaced { None } else { Some(()) },
))]
pub(super) fn distinct_column(replaced: bool) -> Option<()> {
    if replaced { None } else { Some(()) }
}
