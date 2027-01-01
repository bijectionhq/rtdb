//! RTDB: what the counts that an Arrow message states may be.
//!
//! A message states its rows, its nulls and its further view buffers as signed numbers, and none of them is trusted yet. A
//! count that nothing can have is refused here, before it is used as a size. `verification/verus/decoder_counts` mounts
//! this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The rows of a batch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> 0 <= stated <= usize::MAX,
    out matches Some(rows) ==> rows == stated,
))]
pub(super) fn rows(stated: i64) -> Option<usize> {
    match usize::try_from(stated) {
        Ok(rows) => Some(rows),
        Err(_) => None,
    }
}

/// Whether a column can have `nulls` nulls among `length` rows. A negative number of nulls says that the writer did not count
/// them, and a decoder that went on would show their cells as values.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (0 <= nulls <= length && length <= usize::MAX)))]
pub(super) fn node(length: i64, nulls: i64) -> bool {
    rows(length).is_some() && 0 <= nulls && nulls <= length
}

/// The buffers of a column of views that states `further` ones: these, its validity and its views.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> 0 <= further && further + 2 <= usize::MAX,
    out matches Some(buffers) ==> buffers == further + 2,
))]
pub(super) fn view_buffers(further: i64) -> Option<usize> {
    match rows(further) {
        Some(further) => further.checked_add(2),
        None => None,
    }
}

/// Whether the columns of the schema took everything that the message states. What is left over belongs to a column that the
/// reader does not know of.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (nodes == 0 && buffers == 0 && views == 0)))]
pub(super) fn all_read(nodes: usize, buffers: usize, views: usize) -> bool {
    nodes == 0 && buffers == 0 && views == 0
}

/// The bytes of a body that its buffers take after one of `stated` bytes, where the ones before it took `taken`. `None` where
/// the buffers would take more than the body has: two of them would share bytes, and each reader of one would hold its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> 0 <= stated && already + stated <= body,
    out matches Some(all) ==> all == already + stated,
))]
pub(super) fn taken(already: usize, stated: i64, body: usize) -> Option<usize> {
    match rows(stated) {
        Some(stated) => if already <= body && stated <= body - already { Some(already + stated) } else { None },
        None => None,
    }
}

/// The bytes to make room for next, where `held` of the `stated` ones have been read. The length is the word of whoever sent
/// the message: no more than as much again is allocated before the bytes arrive, so a header alone takes no memory.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires held < stated,
    ensures 0 < out, held + out <= stated, out <= held || out <= 65_536,
))]
pub(super) fn next_room(held: usize, stated: usize) -> usize {
    let room = if held < 65_536 { 65_536 } else { held };
    if stated - held < room { stated - held } else { room }
}

/// Where a buffer of `length` bytes lies that the message places at `offset` of its body: its start and its bytes. `None`
/// where any of it lies outside the body.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> 0 <= offset && 0 <= length && offset + length <= body,
    out matches Some(place) ==> place.0 == offset && place.1 == length,
))]
pub(super) fn place(offset: i64, length: i64, body: usize) -> Option<(usize, usize)> {
    match (rows(offset), rows(length)) {
        (Some(start), Some(bytes)) => if start <= body && bytes <= body - start { Some((start, bytes)) } else { None },
        (None, _) | (_, None) => None,
    }
}

/// The bytes that a block of a file takes: its metadata, and the body behind it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> 0 <= metadata && 0 <= body && metadata + body <= usize::MAX,
    out matches Some(bytes) ==> bytes == metadata + body,
))]
pub(super) fn block_bytes(metadata: i32, body: i64) -> Option<usize> {
    match (rows(metadata as i64), rows(body)) {
        (Some(metadata), Some(body)) => metadata.checked_add(body),
        (None, _) | (_, None) => None,
    }
}

/// The bytes of a bitmap with one bit for each of `rows` rows: enough for the last row, and no whole byte more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures rows <= 8 * out < rows + 8))]
pub(super) fn bitmap_bytes(rows: usize) -> usize {
    if rows % 8 == 0 { rows / 8 } else { rows / 8 + 1 }
}

/// The bytes to take next from `arriving` ones for a part of a message with `whole` bytes, of which `held` are here. What is
/// left over belongs to the next part.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires held <= whole,
    ensures out == if arriving <= whole - held { arriving as int } else { whole - held },
))]
pub(super) fn part(held: usize, arriving: usize, whole: usize) -> usize {
    if arriving < whole - held { arriving } else { whole - held }
}

/// Where the body of a block begins, in the `held` bytes of the block. `None` where its metadata takes more than those.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> 0 <= metadata <= held,
    out matches Some(start) ==> start == metadata,
))]
pub(super) fn body_start(metadata: i32, held: usize) -> Option<usize> {
    match rows(metadata as i64) {
        Some(start) => if start <= held { Some(start) } else { None },
        None => None,
    }
}

/// The buffers of a union: its type ids, the validity that metadata before V5 puts in front of them, and the offsets of a
/// dense one behind them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == 1 + (if legacy { 1int } else { 0int }) + (if dense { 1int } else { 0int }),
))]
pub(super) fn union_buffers(legacy: bool, dense: bool) -> usize {
    let own = if legacy { 2 } else { 1 };
    if dense { own + 1 } else { own }
}

/// What the word before a message of a stream says.
#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
pub(super) enum Frame {
    /// The length is in the next word.
    Continuation,
    /// The stream ends here.
    End,
    /// The metadata of a message follows, with this many bytes.
    Metadata(usize),
    /// No message has this length.
    Refused,
}

/// Reads the word `stated`. The continuation marker is the word -1, and stands at most once before a length: `continued` says
/// that it was there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Continuation <==> stated == -1 && !continued,
    out is End <==> stated == 0,
    out is Metadata <==> 0 < stated,
    out matches Frame::Metadata(bytes) ==> bytes == stated,
))]
pub(super) fn frame(stated: i32, continued: bool) -> Frame {
    if stated == -1 && !continued { return Frame::Continuation; }
    if stated == 0 { return Frame::End; }
    match rows(stated as i64) {
        Some(bytes) => Frame::Metadata(bytes),
        None => Frame::Refused,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_count_that_nothing_can_have_is_refused() {
        assert_eq!((rows(0), rows(7), rows(-1)), (Some(0), Some(7), None));
        assert!(node(3, 0) && node(3, 3) && node(0, 0));
        assert!(!node(3, 4) && !node(3, -1) && !node(-1, 0) && !node(-1, -1));
        assert_eq!((view_buffers(0), view_buffers(1), view_buffers(-2)), (Some(2), Some(3), None));
        assert_eq!((next_room(0, 9), next_room(0, usize::MAX), next_room(1 << 20, usize::MAX)), (9, 65_536, 1 << 20));
        assert_eq!([taken(3, 5, 8), taken(3, 6, 8), taken(0, -1, 8), taken(9, 0, 8), taken(1, i64::MAX, 8)], [Some(8), None, None, None, None]);
        assert!(all_read(0, 0, 0) && !all_read(1, 0, 0) && !all_read(0, 1, 0) && !all_read(0, 0, 1));
    }

    #[test]
    fn a_buffer_lies_in_its_body_and_a_part_ends_with_it() {
        assert_eq!([place(3, 5, 8), place(8, 0, 8)], [Some((3, 5)), Some((8, 0))]);
        assert_eq!([place(3, 6, 8), place(9, 0, 8), place(-1, 2, 8), place(1, -1, 8), place(i64::MAX, i64::MAX, 8)], [None; 5]);
        assert_eq!([block_bytes(8, 16), block_bytes(-8, 16), block_bytes(8, -1)], [Some(24), None, None]);
        assert_eq!([0, 1, 8, 9, usize::MAX].map(bitmap_bytes), [0, 1, 1, 2, usize::MAX / 8 + 1]);
        assert_eq!([part(1, 2, 4), part(1, 9, 4), part(4, 9, 4), part(0, 0, 4)], [2, 3, 0, 0]);
        assert_eq!([(false, false), (true, false), (false, true), (true, true)].map(|(legacy, dense)| union_buffers(legacy, dense)), [1, 2, 2, 3]);
        assert_eq!([body_start(8, 8), body_start(9, 8), body_start(-1, 8)], [Some(8), None, None]);
    }

    #[test]
    fn a_length_follows_at_most_one_marker() {
        let marker = i32::from_le_bytes(crate::CONTINUATION_MARKER);
        assert_eq!([frame(marker, false), frame(marker, true)], [Frame::Continuation, Frame::Refused]);
        assert_eq!([frame(0, false), frame(0, true)], [Frame::End, Frame::End]);
        assert_eq!([frame(i32::MAX, false), frame(-2, false)], [Frame::Metadata(i32::MAX as usize), Frame::Refused]);
    }
}
