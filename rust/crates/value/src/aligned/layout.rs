//! RTDBAF01 byte offsets shared by the reader and writer.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::aligned_step;

pub(super) const HEADER: usize = 16;
pub(super) const ENTRY: usize = 16;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FrameError {
    Alignment,
    Magic,
    Version,
    Bounds,
    Directory,
    Padding,
    Projection,
    Capacity,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: aligned_frame = RTDB.Read.AlignedFrame.advance
pub open spec fn aligned_spec(stop: nat) -> nat {
    (stop + 7) / 8 * 8
}

// lean-link: aligned_frame = RTDB.Read.AlignedFrame.directory
pub open spec fn payload_spec(count: nat) -> nat {
    16 + 16 * count
}

// lean-link: aligned_frame = RTDB.Read.AlignedFrame.epochFits
pub open spec fn epoch_end_spec(start: nat, limit: nat) -> bool {
    start + 8 <= limit
}

/// A field can end where it starts. Only the bytes after its exclusive end are padding.
pub open spec fn field_result(bytes: Seq<u8>, cursor: usize, end: usize) -> Result<usize, FrameError> {
    let next = aligned_spec(end as nat);
    if end < cursor {
        Err(FrameError::Directory)
    } else if end as int + 7 > usize::MAX || next > bytes.len() {
        Err(FrameError::Bounds)
    } else {
        let pad = bytes.subrange(end as int, next as int);
        if forall|i: int| 0 <= i < pad.len() ==> #[trigger] pad[i] == 0 {
            Ok(next as usize)
        } else {
            Err(FrameError::Padding)
        }
    }
}

/// The first failed check in wire order, or the end of the row's entire epoch.
pub open spec fn entry_result(bytes: Seq<u8>, cursor: usize, offsets: [usize; 4]) -> Result<usize, FrameError> {
    if offsets@[0] != cursor {
        Err(FrameError::Directory)
    } else {
        match field_result(bytes, cursor, offsets@[1]) {
            Err(error) => Err(error),
            Ok(value) => match field_result(bytes, value, offsets@[2]) {
                Err(error) => Err(error),
                Ok(label) => match field_result(bytes, label, offsets@[3]) {
                    Err(error) => Err(error),
                    Ok(epoch) => if epoch_end_spec(epoch as nat, bytes.len()) {
                        Ok((epoch + 8) as usize)
                    } else {
                        Err(FrameError::Bounds)
                    },
                },
            },
        }
    }
}
}

/// Advance by exactly the padding of RTDB.Read.AlignedFrame.advance.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> n as int + 7 <= usize::MAX,
        out matches Some(next) ==> {
            &&& next == aligned_spec(n as nat)
            &&& next as int == n as int + (8 - n as int % 8) % 8
            &&& next % 8 == 0
            &&& n <= next < n as int + 8
        },
))]
pub(super) fn aligned(n: usize) -> Option<usize> {
    let rounded = n.checked_add(7)?;
    Some(rounded - rounded % 8)
}

/// A directory must fit both the host and a wire offset.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (16 + 16 * count as int <= usize::MAX && 16 + 16 * count as int <= u32::MAX),
        out matches Some(start) ==> start == payload_spec(count as nat),
        out matches Some(start) ==> start as int == 16 + 16 * count as int,
))]
pub(super) fn payload(count: usize) -> Option<usize> {
    let start = count.checked_mul(ENTRY)?.checked_add(HEADER)?;
    if start > u32::MAX as usize { None } else { Some(start) }
}

/// Space for a complete epoch word, including one ending exactly at the limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> start as int + 8 <= limit,
        out is Some <==> epoch_end_spec(start as nat, limit as nat),
        out matches Some(end) ==> end as int == start as int + 8,
))]
pub(super) fn epoch_end(start: usize, limit: usize) -> Option<usize> {
    let end = start.checked_add(8)?;
    if end > limit { None } else { Some(end) }
}

#[allow(clippy::indexing_slicing, reason = "The checked aligned end bounds the entire padding slice.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == field_result(bytes@, cursor, end),
    out matches Ok(next) ==> cursor <= end <= next <= bytes@.len() && next == aligned_spec(end as nat),
))]
fn read_field(bytes: &[u8], cursor: usize, end: usize) -> Result<usize, FrameError> {
    if !aligned_step::field_end(cursor, end) {
        return Err(FrameError::Directory);
    }
    let next = match aligned(end) {
        Some(next) => next,
        None => return Err(FrameError::Bounds),
    };
    if next > bytes.len() {
        return Err(FrameError::Bounds);
    }
    let padding = &bytes[end..next];
    #[cfg(verus_keep_ghost)]
    proof! { assert(padding@ =~= bytes@.subrange(end as int, next as int)); }
    if !aligned_step::zero_padding(padding) {
        return Err(FrameError::Padding);
    }
    Ok(next)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == entry_result(bytes@, cursor, offsets),
    out matches Ok(next) ==> {
        &&& offsets@[0] == cursor
        &&& cursor <= offsets@[1]
        &&& aligned_spec(offsets@[1] as nat) <= offsets@[2]
        &&& aligned_spec(offsets@[2] as nat) <= offsets@[3]
        &&& next == aligned_spec(offsets@[3] as nat) + 8
        &&& next <= bytes@.len()
    },
))]
pub(super) fn read_entry(bytes: &[u8], cursor: usize, offsets: [usize; 4]) -> Result<usize, FrameError> {
    if !aligned_step::starts_at(offsets[0], cursor) {
        return Err(FrameError::Directory);
    }
    let value = read_field(bytes, cursor, offsets[1])?;
    let label = read_field(bytes, value, offsets[2])?;
    let epoch = read_field(bytes, label, offsets[3])?;
    match epoch_end(epoch, bytes.len()) {
        Some(next) => Ok(next),
        None => Err(FrameError::Bounds),
    }
}

/// Alignment slack consumes allocation space but is outside the wire frame.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (size <= u32::MAX && size as int + 7 <= usize::MAX),
        out matches Some(needed) ==> needed as int == size as int + 7,
))]
pub(super) fn capacity(size: usize) -> Option<usize> {
    if size > u32::MAX as usize { return None; }
    size.checked_add(7)
}
