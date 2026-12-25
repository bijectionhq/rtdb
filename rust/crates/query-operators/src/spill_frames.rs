//! Where the frames of a spill file stand.
//!
//! A frame is a length of [`PREFIX`] bytes and then its body. A page has a frame of one byte before it, its marker, which says
//! how the page is written. The writer keeps the end of each frame in memory, and the reader takes a frame's length from
//! there and refuses a file that says otherwise. `what_is_written_is_read` in Verus area `spill_frames` says that the
//! reader finds each body at the place and with the length that the writer gave it.

#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The bytes of a length.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const PREFIX: u64 = 8;

/// The bytes of a marker with its length.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const MARKER: u64 = 9;

/// The place of a frame that follows its marker, if it has one.
#[derive(Clone, Copy)]
pub struct Extent {
    pub start: u64,
    pub end: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn extent_of(from: int, has_marker: bool, length: int) -> (int, int) {
    let start = from + if has_marker { 9int } else { 0 };
    (start, start + 8 + length)
}

pub open spec fn body_of(start: int, end: int, file: int) -> Option<int> {
    if start + 8 <= end <= file { Some(end - start - 8) } else { None }
}

/// The reader finds the length that the writer gave, of the frame and of its marker, in each file that has them whole.
pub proof fn what_is_written_is_read(from: int, has_marker: bool, length: int, file: int)
    requires
        0 <= from,
        0 <= length,
        extent_of(from, has_marker, length).1 <= file,
    ensures
        body_of(extent_of(from, has_marker, length).0, extent_of(from, has_marker, length).1, file) == Some(length),
        has_marker ==> body_of(from, extent_of(from, has_marker, length).0, file) == Some(1int),
{
}

} // verus!

/// The place of the next frame of `length` bytes in a file that ends at `from`. `None` where no file is that long.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(extent) => (extent.start as int, extent.end as int) == extent_of(from as int, has_marker, length as int),
        None => extent_of(from as int, has_marker, length as int).1 > u64::MAX,
    },
))]
pub fn extent(from: u64, has_marker: bool, length: u64) -> Option<Extent> {
    let start = if has_marker { from.checked_add(MARKER) } else { Some(from) };
    let Some(start) = start else { return None; };
    let Some(body) = start.checked_add(PREFIX) else { return None; };
    let Some(end) = body.checked_add(length) else { return None; };
    Some(Extent { start, end })
}

/// The length of the body of the frame from `start` to `end`. `None` where the file of `file` bytes has no such frame.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some == (body_of(start as int, end as int, file as int) is Some),
        out matches Some(length) ==> body_of(start as int, end as int, file as int) == Some(length as int),
))]
pub fn body(start: u64, end: u64, file: u64) -> Option<u64> {
    if end > file || end < start || end - start < PREFIX { return None; }
    Some(end - start - PREFIX)
}

/// Where a frame starts: at the end of the one before it. `None` behind the last end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if frame == 0 { Some(0u64) } else if frame <= ends@.len() { Some(ends@[frame - 1]) } else { None }),
))]
pub fn start_of(ends: &[u64], frame: usize) -> Option<u64> {
    if frame == 0 { return Some(0); }
    if frame > ends.len() { return None; }
    Some(ends[frame - 1])
}
