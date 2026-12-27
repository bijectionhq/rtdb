//! What a funded Arrow output reserves, and how the digest of a stream finds its frames.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the next bytes of a stream belong to.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Framing {
    /// The length in front of a message, which begins at `offset`.
    Prefix { offset: usize },
    Metadata { start: usize, end: usize },
    /// Nothing is kept of the body of the record batch. The whole stream has `stream_len` bytes.
    Body { stream_len: usize },
}

/// How far the bytes are held before the frame is read.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum FrameEnd {
    Overflow,
    At(usize),
    /// The rest goes into the digest as it comes.
    Unheld,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The room that an output asks for beyond what it must hold: half of what it has, and never less than 256 bytes.
pub(crate) open spec fn headroom(capacity: usize) -> int { if capacity / 2 < 256 { 256 } else { capacity as int / 2 } }

/// How many bytes are still missing in front of `end`.
pub(crate) open spec fn missing(end: usize, held: usize) -> int { if held < end { end - held } else { 0 } }

}

/// What is reserved for a buffer: its bytes, and 128 for the owner beside them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out { Some(n) => n as int == payload + 128, None => payload + 128 > usize::MAX },
))]
pub(crate) fn owned_bytes(payload: usize) -> Option<usize> { payload.checked_add(128) }

/// One shared reservation backs all the slots, including unused capacity.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> slots * width + shared <= usize::MAX,
    out matches Some(total) ==> total == slots * width + shared,
))]
pub(crate) fn frame_table(slots: usize, width: usize, shared: usize) -> Option<usize> {
    let bytes = slots.checked_mul(width)?;
    bytes.checked_add(shared)
}

/// Each message retains two independent byte owners, even for an empty body.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> held + header + body + 2 * owner <= usize::MAX,
    out matches Some(total) ==> total == held + header + body + 2 * owner,
))]
pub(crate) fn retained_frame(held: usize, header: usize, body: usize, owner: usize) -> Option<usize> {
    let buffers = header.checked_add(body)?;
    let retained = held.checked_add(buffers)?;
    retained.checked_add(owner.checked_mul(2)?)
}

/// Whether a reservation covers what it is charged with.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (needed <= reserved),
))]
pub(crate) fn covers(reserved: usize, needed: usize) -> bool { needed <= reserved }

/// The length once `more` bytes are written.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out { Some(n) => n as int == length + more, None => length + more > usize::MAX },
))]
pub(crate) fn extended(length: usize, more: usize) -> Option<usize> { length.checked_add(more) }

/// Whether an output has to grow for `required` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (required > capacity),
))]
pub(crate) fn outgrows(required: usize, capacity: usize) -> bool { required > capacity }

/// The capacity that a growing output asks for first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= required,
    required + headroom(capacity) <= usize::MAX ==> out as int == required + headroom(capacity),
    required + headroom(capacity) > usize::MAX ==> out == usize::MAX,
))]
pub(crate) fn preferred_capacity(capacity: usize, required: usize) -> usize {
    let half = capacity / 2;
    let room = if half < 256 { 256 } else { half };
    if required <= usize::MAX - room { required + room } else { usize::MAX }
}

/// Whether a refused growth is asked for again without its headroom.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (preferred > required),
))]
pub(crate) fn asks_exactly(preferred: usize, required: usize) -> bool { preferred > required }

/// Where the frame that is being read ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match framing {
        Framing::Prefix { offset } => if offset + 8 > usize::MAX { FrameEnd::Overflow } else { FrameEnd::At((offset + 8) as usize) },
        Framing::Metadata { end, .. } => FrameEnd::At(end),
        Framing::Body { .. } => FrameEnd::Unheld,
    },
))]
pub(crate) fn frame_end(framing: Framing) -> FrameEnd {
    match framing {
        Framing::Prefix { offset } => match offset.checked_add(8) {
            Some(end) => FrameEnd::At(end),
            None => FrameEnd::Overflow,
        },
        Framing::Metadata { end, .. } => FrameEnd::At(end),
        Framing::Body { .. } => FrameEnd::Unheld,
    }
}

/// How many of the `available` bytes the frame that ends at `end` still takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == if missing(end, held) < available { missing(end, held) } else { available as int },
))]
pub(crate) fn taken(end: usize, held: usize, available: usize) -> usize {
    let missing = end.saturating_sub(held);
    if missing < available { missing } else { available }
}

/// Whether a receipt may begin a message so.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (continuation && length > 0),
))]
pub(crate) fn prefix_is_valid(continuation: bool, length: i32) -> bool { continuation && length > 0 }

/// The metadata of `length` bytes behind a prefix that ends at `end`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(framing) => end + length <= usize::MAX && framing == (Framing::Metadata { start: end, end: (end + length) as usize }),
        None => end + length > usize::MAX,
    },
))]
pub(crate) fn after_prefix(end: usize, length: usize) -> Option<Framing> {
    match end.checked_add(length) {
        Some(metadata_end) => Some(Framing::Metadata { start: end, end: metadata_end }),
        None => None,
    }
}

/// What follows a message whose metadata ends at `end`. A record batch is the last one: its body and the `marker` end the stream.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(Framing::Body { stream_len }) => records && stream_len as int == end + body + marker,
        Some(Framing::Prefix { offset }) => !records && offset as int == end + body,
        Some(Framing::Metadata { .. }) => false,
        None => end + body > usize::MAX || (records && end + body + marker > usize::MAX),
    },
))]
pub(crate) fn after_message(end: usize, body: usize, records: bool, marker: usize) -> Option<Framing> {
    let Some(next) = end.checked_add(body) else { return None };
    if !records { return Some(Framing::Prefix { offset: next }); }
    match next.checked_add(marker) {
        Some(stream_len) => Some(Framing::Body { stream_len }),
        None => None,
    }
}

/// Whether a stream of `length` bytes is as long as its framing says.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (framing matches Framing::Body { stream_len } && stream_len == length),
))]
pub(crate) fn is_whole(framing: Framing, length: usize) -> bool {
    match framing {
        Framing::Body { stream_len } => stream_len == length,
        Framing::Prefix { .. } | Framing::Metadata { .. } => false,
    }
}

/// Whether a column has a null that its declaration leaves no room for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!nullable && null_count > 0),
))]
pub(crate) fn null_is_undeclared(nullable: bool, null_count: usize) -> bool { !nullable && null_count != 0 }
