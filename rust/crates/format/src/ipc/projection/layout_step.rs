//! Where the walk over the descriptors of a page stands, and which decoder a projection may take.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How many nodes, buffers and variadic counts the walk has passed.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Position {
    pub(crate) node: usize,
    pub(crate) buffer: usize,
    pub(crate) variadic: usize,
}

#[allow(clippy::derivable_impls, reason = "Verus needs the postcondition on the initial descriptor position.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for Position {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.node == 0, out.buffer == 0, out.variadic == 0))]
    fn default() -> Self { Self { node: 0, buffer: 0, variadic: 0 } }
}

#[cfg(verus_keep_ghost)]
verus! {

/// The number, or the greatest one there is.
pub(crate) open spec fn capped(number: int) -> int { if number > usize::MAX { usize::MAX as int } else { number } }

/// `held` descriptors and those between `start` and `end`.
pub(crate) open spec fn grown(held: usize, start: usize, end: usize) -> int {
    capped(held + if start < end { end - start } else { 0 })
}

}

/// Whether a null count is one that Arrow has no meaning for. It writes -1 for an unknown one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (null_count < -1),
))]
pub(crate) fn null_count_is_invalid(null_count: i64) -> bool { null_count < -1 }

/// Whether the writer left the null count open.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (null_count == -1),
))]
pub(crate) fn null_count_is_unknown(null_count: i64) -> bool { null_count == -1 }

/// Whether the page still has a descriptor at `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (at < count),
))]
pub(crate) fn has_descriptor(at: usize, count: usize) -> bool { at < count }

/// Where the own buffers of a column end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out { Some(n) => n as int == start + buffers, None => start + buffers > usize::MAX },
))]
pub(crate) fn buffer_end(start: usize, buffers: usize) -> Option<usize> { start.checked_add(buffers) }

/// Whether the page has the buffers in front of `end`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (count matches Some(count) && end <= count),
))]
pub(crate) fn has_buffers(end: usize, count: Option<usize>) -> bool {
    match count {
        Some(count) => end <= count,
        None => false,
    }
}

/// Whether a column begins where the last kept span ends, so that one span covers both.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (last == start),
))]
pub(crate) fn continues(last: Position, start: Position) -> bool {
    last.node == start.node && last.buffer == start.buffer && last.variadic == start.variadic
}

/// The kept descriptors once the own ones of a column, from `start` to `end`, are kept too.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.node as int == capped(held.node + 1),
    out.buffer as int == grown(held.buffer, start.buffer, end.buffer),
    out.variadic as int == grown(held.variadic, start.variadic, end.variadic),
))]
pub(crate) fn kept_with(held: Position, start: Position, end: Position) -> Position {
    Position {
        node: held.node.saturating_add(1),
        buffer: held.buffer.saturating_add(end.buffer.saturating_sub(start.buffer)),
        variadic: held.variadic.saturating_add(end.variadic.saturating_sub(start.variadic)),
    }
}

/// Whether descriptors of these capacities hold `size` without growing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (size.node <= room.node && size.buffer <= room.buffer && size.variadic <= room.variadic),
))]
pub(crate) fn fits(size: Position, room: Position) -> bool {
    size.node <= room.node && size.buffer <= room.buffer && size.variadic <= room.variadic
}

/// Whether a page is refused: unknown null counts are counted only under the metadata version of the footer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (unknown_null_counts && !native_version),
))]
pub(crate) fn versions_differ(unknown_null_counts: bool, native_version: bool) -> bool { unknown_null_counts && !native_version }

/// Whether Arrow's own projection gives the page: it knows neither a part of a column nor an unknown null count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (whole_columns && !nested && !unknown_null_counts && !incompatible),
))]
pub(crate) fn arrow_projects(whole_columns: bool, nested: bool, unknown_null_counts: bool, incompatible: bool) -> bool {
    whole_columns && !nested && !unknown_null_counts && !incompatible
}

/// Whether a projection to named columns leaves the schema as it is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (named && !nested),
))]
pub(crate) fn keeps_schema(named: bool, nested: bool) -> bool { named && !nested }

/// Whether a kept column loses one of its children.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (nested || (keep && !child_kept)),
))]
pub(crate) fn narrows(nested: bool, keep: bool, child_kept: bool) -> bool { nested || (keep && !child_kept) }

/// Whether the walk covered the page and nothing in it needs the full decoder.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (walked && reached == inventory && !(unknown_null_counts && invalid_null_count) && !full_decoder),
))]
pub(crate) fn projects(
    walked: bool, reached: Position, inventory: Position, unknown_null_counts: bool, invalid_null_count: bool, full_decoder: bool,
) -> bool {
    walked && continues(reached, inventory) && !(unknown_null_counts && invalid_null_count) && !full_decoder
}

/// Whether the body has to be copied, since a dense union reads its offsets in place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (measure && dense_union && !aligned),
))]
pub(crate) fn copies_body(measure: bool, dense_union: bool, aligned: bool) -> bool { measure && dense_union && !aligned }

/// The workspace of the codec, which a page without a compressed buffer does not need.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if decompresses { workspace } else { 0 },
))]
pub(crate) fn codec_room(decompresses: bool, workspace: usize) -> usize { if decompresses { workspace } else { 0 } }

/// Prepared files have already had their frames checked.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> compressed_lz4 && !prepared))]
pub(crate) fn tracks_lz4(prepared: bool, compressed_lz4: bool) -> bool {
    !prepared && compressed_lz4
}

/// The projection must fit the schema, the kept descriptors and any alignment copy together.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> base + retained + copy > usize::MAX,
        out matches Some(bytes) ==> bytes == base + retained + copy,
))]
pub(crate) fn projection_bound(base: usize, retained: usize, copy: usize) -> Option<usize> {
    match base.checked_add(retained) {
        Some(bytes) => bytes.checked_add(copy),
        None => None,
    }
}
