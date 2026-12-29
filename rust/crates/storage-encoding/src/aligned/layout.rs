//! RTDBAF01 byte offsets shared by the reader and writer.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{bytes::spec_u32_from_le_bytes, prelude::*};

use super::aligned_step;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub struct AlignedFrameRef<'a> {
    pub(super) bytes: &'a [u8],
    pub(super) count: usize,
}

#[cfg(verus_keep_ghost)]
verus! {
    // lean-link: aligned_frame = RTDB.Read.AlignedFrame.directory
    pub open spec fn is_empty_spec(count: nat) -> bool {
        count == 0
    }

    impl<'a> AlignedFrameRef<'a> {
        pub closed spec fn frame(self) -> (Seq<u8>, usize) { (self.bytes@, self.count) }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> AlignedFrameRef<'a> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.frame().0))]
    pub fn as_bytes(self) -> &'a [u8] {
        self.bytes
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.frame().1))]
    pub fn len(self) -> usize {
        self.count
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == is_empty_spec(self.frame().1 as nat)))]
    pub fn is_empty(self) -> bool {
        self.count == 0
    }
}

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
pub open spec fn word_at(bytes: Seq<u8>, at: int) -> usize
    recommends 0 <= at, at + 4 <= bytes.len(),
{
    spec_u32_from_le_bytes(seq![bytes[at], bytes[at + 1], bytes[at + 2], bytes[at + 3]]) as usize
}

pub open spec fn wire_offsets(entry: Seq<u8>) -> [usize; 4]
    recommends entry.len() >= 16,
{
    [word_at(entry, 0), word_at(entry, 4), word_at(entry, 8), word_at(entry, 12)]
}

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

/// The payload starts after the entire directory, even when only its first entry has been checked.
#[verifier::opaque]
pub open spec fn directory_prefix(bytes: Seq<u8>, count: usize, rows: int) -> Result<usize, FrameError>
    decreases rows,
{
    let start = 16 + 16 * count as int;
    if start > u32::MAX || start > bytes.len() || rows < 0 || rows > count {
        Err(FrameError::Bounds)
    } else if rows == 0 {
        Ok(start as usize)
    } else {
        match directory_prefix(bytes, count, rows - 1) {
            Err(error) => Err(error),
            Ok(cursor) => {
                let at = 16 * rows;
                entry_result(bytes, cursor, wire_offsets(bytes.subrange(at, at + 16)))
            },
        }
    }
}

proof fn first_failure(bytes: Seq<u8>, count: usize, rows: int, error: FrameError)
    requires
        0 <= rows <= count, 16 + 16 * count <= u32::MAX, 16 + 16 * count <= bytes.len(),
        directory_prefix(bytes, count, rows) == Err(error),
    ensures directory_prefix(bytes, count, count as int) == Err(error),
    decreases count - rows,
{
    if rows < count {
        assert(directory_prefix(bytes, count, rows + 1) == Err(error)) by { reveal(directory_prefix); }
        first_failure(bytes, count, rows + 1, error);
    }
}

/// A successful prefix gives a random-access reader all four slice bounds.
proof fn accepted_row(bytes: Seq<u8>, count: usize, index: usize)
    requires directory_prefix(bytes, count, count as int) is Ok, index < count, bytes.len() <= usize::MAX,
    ensures
        16 + 16 * count <= bytes.len(),
        ({
            let at = 16 + 16 * index;
            let ends = wire_offsets(bytes.subrange(at, at + 16));
            &&& ends@[0] <= ends@[1]
            &&& ends@[1] + 7 <= usize::MAX
            &&& ends@[2] + 7 <= usize::MAX
            &&& ends@[3] + 7 <= usize::MAX
            &&& aligned_spec(ends@[1] as nat) <= ends@[2]
            &&& aligned_spec(ends@[2] as nat) <= ends@[3]
            &&& aligned_spec(ends@[3] as nat) + 8 <= bytes.len()
        }),
{
    reveal(directory_prefix);
    assert(16 + 16 * count <= bytes.len() && 16 + 16 * count <= u32::MAX);
    if let Err(error) = directory_prefix(bytes, count, index + 1) {
        first_failure(bytes, count, index + 1, error);
    }
    let at = 16 + 16 * index;
    let ends = wire_offsets(bytes.subrange(at, at + 16));
    assert(directory_prefix(bytes, count, index + 1) is Ok);
    match directory_prefix(bytes, count, index as int) {
        Err(_) => assert(false),
        Ok(cursor) => {
            assert(entry_result(bytes, cursor, ends) is Ok);
            assert(field_result(bytes, cursor, ends@[1]) is Ok);
            let value = (aligned_spec(ends@[1] as nat)) as usize;
            assert(field_result(bytes, value, ends@[2]) is Ok);
            let label = (aligned_spec(ends@[2] as nat)) as usize;
            assert(field_result(bytes, label, ends@[3]) is Ok);
        },
    }
}
}

#[allow(clippy::indexing_slicing, reason = "The remaining length covers all four bytes.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if at + 4 <= bytes@.len() { Ok(word_at(bytes@, at as int)) } else { Err(FrameError::Bounds) },
))]
pub(super) fn word(bytes: &[u8], at: usize) -> Result<usize, FrameError> {
    if at > bytes.len() || bytes.len() - at < 4 { return Err(FrameError::Bounds); }
    let field = [bytes[at], bytes[at + 1], bytes[at + 2], bytes[at + 3]];
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(field@ =~= seq![bytes@[at as int], bytes@[at + 1], bytes@[at + 2], bytes@[at + 3]]);
    }
    Ok(u32::from_le_bytes(field) as usize)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if entry@.len() >= 16 { Ok(wire_offsets(entry@)) } else { Err(FrameError::Bounds) },
))]
pub(super) fn offsets(entry: &[u8]) -> Result<[usize; 4], FrameError> {
    let out = [word(entry, 0)?, word(entry, 4)?, word(entry, 8)?, word(entry, 12)?];
    #[cfg(verus_keep_ghost)]
    proof! { assert(out =~= wire_offsets(entry@)); }
    Ok(out)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if alignment != 0 { Err(FrameError::Alignment) }
        else if bytes@.len() < 16 || bytes@.len() > u32::MAX { Err(FrameError::Bounds) }
        else if !magic { Err(FrameError::Magic) }
        else if word_at(bytes@, 8) != 1 { Err(FrameError::Version) }
        else { Ok(word_at(bytes@, 12)) },
))]
pub(super) fn header_count(bytes: &[u8], alignment: usize, magic: bool) -> Result<usize, FrameError> {
    if !aligned_step::aligned_base(alignment) { return Err(FrameError::Alignment); }
    if !aligned_step::frame_size(bytes.len(), HEADER) { return Err(FrameError::Bounds); }
    if !magic { return Err(FrameError::Magic); }
    if !aligned_step::supported(word(bytes, 8)?) { return Err(FrameError::Version); }
    word(bytes, 12)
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

/// No row is exposed before the last epoch exhausts the original frame.
#[allow(clippy::indexing_slicing, reason = "The checked directory length covers every complete entry.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match directory_prefix(bytes@, count, count as int) {
        Err(error) => Err(error),
        Ok(end) => if end == bytes@.len() { Ok(()) } else { Err(FrameError::Bounds) },
    },
))]
pub(super) fn check_directory(bytes: &[u8], count: usize) -> Result<(), FrameError> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert((16 + 16 * count > u32::MAX || 16 + 16 * count > bytes@.len()) ==>
            directory_prefix(bytes@, count, count as int) == Err(FrameError::Bounds)) by { reveal(directory_prefix); }
    }
    let mut cursor = match payload(count) {
        Some(start) if start <= bytes.len() => start,
        _ => return Err(FrameError::Bounds),
    };
    let mut index = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(directory_prefix(bytes@, count, 0) == Ok(cursor)) by { reveal(directory_prefix); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            index <= count,
            16 + 16 * count <= u32::MAX,
            16 + 16 * count <= bytes@.len(),
            directory_prefix(bytes@, count, index as int) == Ok(cursor),
        decreases count - index,
    ))]
    while index < count {
        let at = HEADER + index * ENTRY;
        let entry = &bytes[at..at + ENTRY];
        let fields = offsets(entry)?;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(entry@ =~= bytes@.subrange(at as int, at + 16));
            assert(directory_prefix(bytes@, count, index + 1) == entry_result(bytes@, cursor, fields)) by {
                reveal(directory_prefix);
            }
        }
        cursor = match read_entry(bytes, cursor, fields) {
            Ok(end) => end,
            Err(error) => {
                #[cfg(verus_keep_ghost)]
                proof! { first_failure(bytes@, count, index + 1, error); }
                return Err(error);
            }
        };
        index += 1;
    }
    if !aligned_step::consumed(cursor, bytes.len()) { return Err(FrameError::Bounds); }
    Ok(())
}

/// The ends on the wire exclude padding, even when a field itself ends in zero.
#[allow(clippy::indexing_slicing, reason = "The ordered field ends and complete epoch bound all four slices.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    directory_prefix(bytes@, count, count as int) is Ok ==> (out is Some <==> index < count),
    out matches Some(row) ==> {
        let at = 16 + 16 * index;
        let ends = wire_offsets(bytes@.subrange(at, at + 16));
        let value = aligned_spec(ends@[1] as nat) as int;
        let label = aligned_spec(ends@[2] as nat) as int;
        let epoch = aligned_spec(ends@[3] as nat) as int;
        &&& index < count
        &&& at + 16 <= bytes@.len()
        &&& row@[0]@ == bytes@.subrange(ends@[0] as int, ends@[1] as int)
        &&& row@[1]@ == bytes@.subrange(value, ends@[2] as int)
        &&& row@[2]@ == bytes@.subrange(label, ends@[3] as int)
        &&& row@[3]@ == bytes@.subrange(epoch, epoch + 8)
        &&& row@[3]@.len() == 8
    },
))]
pub(super) fn borrow_row(bytes: &[u8], count: usize, index: usize) -> Option<[&[u8]; 4]> {
    let _ = bytes.len();
    if !aligned_step::has_entry(index, count) { return None; }
    #[cfg(verus_keep_ghost)]
    proof! {
        if directory_prefix(bytes@, count, count as int) is Ok { accepted_row(bytes@, count, index); }
    }
    let (at, end) = aligned_step::entry_span(index, HEADER, ENTRY)?;
    if end > bytes.len() { return None; }
    let entry = &bytes[at..end];
    #[cfg(verus_keep_ghost)]
    proof! { assert(entry@ =~= bytes@.subrange(at as int, end as int)); }
    let ends = match offsets(entry) { Ok(ends) => ends, Err(_) => return None };
    let value = aligned(ends[1])?;
    let label = aligned(ends[2])?;
    let epoch = aligned(ends[3])?;
    let stop = epoch_end(epoch, bytes.len())?;
    if ends[0] > ends[1] || value > ends[2] || label > ends[3] { return None; }
    let key_bytes = &bytes[ends[0]..ends[1]];
    let value_bytes = &bytes[value..ends[2]];
    let label_bytes = &bytes[label..ends[3]];
    let epoch_bytes = &bytes[epoch..stop];
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(key_bytes@ =~= bytes@.subrange(ends@[0] as int, ends@[1] as int));
        assert(value_bytes@ =~= bytes@.subrange(value as int, ends@[2] as int));
        assert(label_bytes@ =~= bytes@.subrange(label as int, ends@[3] as int));
        assert(epoch_bytes@ =~= bytes@.subrange(epoch as int, epoch + 8));
    }
    Some([key_bytes, value_bytes, label_bytes, epoch_bytes])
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
