//! Byte admission and progress of a streaming Parquet row group.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn room(limit: usize, buffered: usize) -> usize {
    if buffered < limit { (limit - buffered) as usize } else { 1 }
}

pub open spec fn chunk(space: usize, remaining: usize) -> usize {
    if space <= remaining { space } else { remaining }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> rows > 0,
))]
pub(crate) fn valid_group_size(rows: usize) -> bool {
    rows != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> position as int + bytes <= limit,
))]
pub(crate) fn fits_sink(position: u64, bytes: u64, limit: u64) -> bool {
    position <= limit && bytes <= limit - position
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if fields == 0 { 1 } else { fields },
))]
pub(crate) fn metadata_columns(fields: usize) -> usize {
    if fields == 0 { 1 } else { fields }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> rows > 0,
))]
pub(crate) fn has_rows(rows: usize) -> bool {
    rows > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == room(limit, buffered), out > 0,
))]
pub(crate) fn group_room(limit: usize, buffered: usize) -> usize {
    if buffered < limit { limit - buffered } else { 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires room_left > 0, remaining > 0,
    ensures out == chunk(room_left, remaining), 0 < out <= remaining,
))]
pub(crate) fn chunk_rows(room_left: usize, remaining: usize) -> usize {
    if remaining < room_left { remaining } else { room_left }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> take == rows,
))]
pub(crate) fn write_whole(take: usize, rows: usize) -> bool {
    take == rows
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires take > 0, offset as int + take <= _rows,
    ensures out == offset as int + take, offset < out <= _rows,
))]
pub(crate) fn next_offset(offset: usize, take: usize, _rows: usize) -> usize {
    offset + take
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> buffered >= limit,
))]
pub(crate) fn flush_due(buffered: usize, limit: usize) -> bool {
    buffered >= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires offset < rows,
    ensures out > 0, out as int + offset == rows,
))]
pub(crate) fn remaining_rows(rows: usize, offset: usize) -> usize {
    rows - offset
}
